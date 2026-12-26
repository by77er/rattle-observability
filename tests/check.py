"""Exercise the actual HTTP/2 endpoint and the deterministic exposition fixture."""

import argparse
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
import socket
import subprocess
import time

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.events import DataReceived, ResponseReceived, StreamEnded, StreamReset, TrailersReceived
from h2.settings import SettingCodes


ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"
HISTOGRAM = "rattle_http_duration_seconds"
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


def free_port():
    with socket.socket() as reservation:
        reservation.bind((HOST, 0))
        return reservation.getsockname()[1]


@contextmanager
def running(command, *, stdout=None):
    process = subprocess.Popen(command, stdout=stdout)
    try:
        yield process
    finally:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


@contextmanager
def application(binary, *options, stdout=None):
    port = free_port()
    with running([binary, str(port), *options], stdout=stdout) as process:
        for _ in range(100):
            if process.poll() is not None:
                raise RuntimeError(f"server exited with {process.returncode}")
            try:
                with socket.create_connection((HOST, port), timeout=1):
                    break
            except ConnectionRefusedError:
                time.sleep(0.05)
        else:
            raise TimeoutError("server did not listen")
        yield port, process


@contextmanager
def server(*options):
    with application(ROOT / "bazel-bin/examples/server/server", *options) as (port, _):
        yield port


class Client:
    def __init__(self, connection, pause=False):
        self.connection = connection
        config = H2Configuration(client_side=True, header_encoding="ascii")
        self.h2 = H2Connection(config=config)
        self.h2.initiate_connection()
        if pause:
            self.h2.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 0})
        self.headers = {}
        self.data = {}
        self.trailers = {}
        self.ended = set()
        self.flush()

    def flush(self):
        self.connection.sendall(self.h2.data_to_send())

    def request(self, path, method="GET", *, flush=True, headers=()):
        stream = self.h2.get_next_available_stream_id()
        self.data[stream] = bytearray()
        self.h2.send_headers(stream, [
            (":method", method),
            (":scheme", "http"),
            (":authority", HOST),
            (":path", path),
            *headers,
        ], end_stream=True)
        if flush:
            self.flush()
        return stream

    def receive(self):
        data = self.connection.recv(65536)
        if not data:
            raise EOFError("unexpected connection close")
        for event in self.h2.receive_data(data):
            if isinstance(event, ResponseReceived):
                self.headers[event.stream_id] = dict(event.headers)
            elif isinstance(event, DataReceived):
                self.data[event.stream_id].extend(event.data)
                self.h2.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
            elif isinstance(event, TrailersReceived):
                self.trailers[event.stream_id] = dict(event.headers)
            elif isinstance(event, StreamEnded):
                self.ended.add(event.stream_id)
            elif isinstance(event, StreamReset):
                raise RuntimeError(f"unexpected stream reset {event}")
        self.flush()

    def wait(self, stream, status=200):
        while stream not in self.ended:
            self.receive()
        assert self.headers[stream][":status"] == str(status), self.headers[stream]
        return bytes(self.data[stream])

    def scrape(self):
        stream = self.request("/metrics")
        body = self.wait(stream)
        assert self.headers[stream]["content-type"] == CONTENT_TYPE
        return body


def samples(body):
    assert body.endswith(b"\n") and b"\r" not in body
    values = {}
    for line in body.decode("ascii").splitlines():
        if not line.startswith("#"):
            key, value = line.split()
            assert key not in values, key
            values[key] = Decimal(value)
    assert values[HISTOGRAM + '_bucket{le="+Inf"}'] == values[HISTOGRAM + "_count"]
    assert values[HISTOGRAM + "_count"] == values["rattle_http_responses_total"] + values["rattle_http_resets_total"]
    return values


def fixture(promtool):
    output = subprocess.check_output([ROOT / "bazel-bin/tests/fixture/fixture"], timeout=10)
    subprocess.run([promtool, "check", "metrics"], input=output, check=True, timeout=15)
    values = samples(output)
    assert values["rattle_http_responses_total"] == 4
    assert values["rattle_http_server_errors_total"] == 2
    assert values["rattle_http_resets_total"] == 1
    assert values["rattle_http_recorder_full"] == 0
    for count, bound in enumerate(["0.001", "0.01", "0.1", "1", "+Inf"], start=1):
        assert values[f'{HISTOGRAM}_bucket{{le="{bound}"}}'] == count
    assert values[HISTOGRAM + "_sum"] == Decimal("3.000007")
    print("Snapshot isolation, histogram, units and promtool passed")


def live(port, promtool, enabled=True):
    with socket.create_connection((HOST, port), timeout=4) as connection:
        client = Client(connection)
        assert samples(client.scrape())["rattle_http_responses_total"] == 0
        wrong_method = client.request("/metrics", "POST")
        client.wait(wrong_method, 405)
        assert client.headers[wrong_method]["allow"] == "GET"
        requests = [("/", 204), ("/fail", 503), ("/private?key=secret", 404)] * 16
        pending = [(client.request(path), status) for path, status in requests]
        replies = []
        for stream, status in pending:
            body = client.wait(stream, status)
            assert body == b""
            replies.append((client.headers[stream], body))
        body = client.scrape()
        assert body == client.scrape()
        assert b"secret" not in body
        values = samples(body)
        assert values["rattle_http_responses_total"] == (48 if enabled else 0)
        assert values["rattle_http_server_errors_total"] == (16 if enabled else 0)
        assert values["rattle_http_missed_total"] == 0
        subprocess.run([promtool, "check", "metrics"], input=body, check=True, timeout=15)
    return replies


def slow_reader(port):
    with socket.create_connection((HOST, port), timeout=3) as connection:
        client = Client(connection, pause=True)
        blocked = client.request("/metrics")
        client.wait(client.request("/fail"), 503)
        assert blocked not in client.ended
        client.h2.increment_flow_control_window(8192, stream_id=blocked)
        client.flush()
        assert samples(client.wait(blocked))["rattle_http_responses_total"] == 48
        canceled = client.request("/metrics")
        client.h2.reset_stream(canceled)
        client.flush()
        client.wait(client.request("/"), 204)
    with socket.create_connection((HOST, port), timeout=3) as connection:
        assert samples(Client(connection).scrape())["rattle_http_responses_total"] == 50
    print("Zero-window reader, canceled scrape and continued application progress passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--promtool", default="promtool")
    options = parser.parse_args()
    fixture(options.promtool)
    with server() as port:
        observed = live(port, options.promtool)
        slow_reader(port)
    with server("--disabled") as port:
        baseline = live(port, options.promtool, enabled=False)
    assert observed == baseline
    print("48 matching HTTP/2 replies, route privacy and repeated scrapes passed")
