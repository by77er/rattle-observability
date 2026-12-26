"""Detect an HTTP/2 client spinning while a scripted Collector withholds data on Linux."""

import argparse
from pathlib import Path
import socket
import time

from check import Client, HOST, ROOT, application
from compare import process_clock
from live import check_capture
from load import accounting
from peer import frame, respond, serve


def exercise(peer, clock):
    readings = {}

    def pause(label, h2):
        peer.sendall(h2.data_to_send())
        time.sleep(0.02)  # Allow already transmitted frames to be processed.
        start = time.monotonic_ns()
        cpu = time.clock_gettime_ns(clock)
        time.sleep(0.2)
        cpu = time.clock_gettime_ns(clock) - cpu
        elapsed = time.monotonic_ns() - start
        readings[label] = cpu / elapsed
        print(f"{label} cpu_ns={cpu} elapsed_ns={elapsed} fraction={cpu / elapsed:.2%}", flush=True)

    def before_headers(h2, stream):
        pause("before_headers", h2)
        respond(h2, stream, b"")

    def within_body(h2, stream):
        h2.send_headers(stream, [(":status", "200"), ("content-type", "application/grpc")])
        body = frame(b"")
        h2.send_data(stream, body[:2])
        pause("within_body", h2)
        h2.send_data(stream, body[2:])
        h2.send_headers(stream, [("grpc-status", "0")], end_stream=True)

    # The trace and logs RPCs each have an independent one-second deadline.
    peer.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    messages = serve(peer, [before_headers, within_body, b""])
    return messages, readings


def check(binary):
    with socket.socket() as sink:
        sink.bind((HOST, 0))
        sink.listen(1)
        sink.settimeout(5)
        with application(binary, "--collector", str(sink.getsockname()[1])) as (port, process):
            with socket.create_connection((HOST, port), timeout=5) as connection:
                client = Client(connection)
                started = time.time_ns()
                assert client.wait(client.request("/"), 204) == b""
                peer, _ = sink.accept()
                with peer:
                    messages, readings = exercise(peer, process_clock(process.pid))
                check_capture(messages, [("/", 204)], started, time.time_ns())
                counts = accounting(client, "collector", 1)
                assert counts["rattle_export_settled_total"] == 1
                for name in ("skipped", "failed", "deadlines"):
                    assert counts[f"rattle_export_{name}_total"] == 0, counts

    # Allow brief runtime wakeups. A runnable loop can consume an entire CPU.
    assert max(readings.values()) < 0.25, f"excessive server CPU while waiting {readings}"
    print("Idle HTTP/2 reads and delivery passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=ROOT / "bazel-bin/examples/server/server")
    if not __debug__:
        parser.error("assertions must be enabled")
    check(parser.parse_args().server.resolve())
