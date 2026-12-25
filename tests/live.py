"""Follow real HTTP/2 requests through the capture queue and OTLP to the Collector."""

import argparse
from pathlib import Path
import socket
import tempfile
import time

from check import Client, HOST, free_port, running, samples, server
from collector import SIGNALS, configuration, wait_for_receiver
from lifecycle import blocked, expect_counts
from wire import ExportLogsServiceRequest, ExportMetricsServiceRequest, ExportTraceServiceRequest


def records(path):
    # The Collector can still be appending the last message during a poll.
    if not path.exists():
        return
    data = path.read_bytes()
    assert b"do-not-export" not in data
    while len(data) >= 4:
        size = int.from_bytes(data[:4], "big")
        if len(data) < size + 4:
            return
        yield data[4:4 + size]
        data = data[4 + size:]


def wait_for_files(folder, count):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        sizes = [len(list(records(folder / f"{name}.pb"))) for name in SIGNALS]
        if sizes == [count] * 3:
            return
        time.sleep(0.05)
    raise TimeoutError(f"expected {count} records per signal, got {sizes}")


def attributes(fields):
    result = {}
    for field in fields:
        value = field.value
        result[field.key] = getattr(value, value.WhichOneof("value"))
    assert len(fields) == len(result)
    return result


def read(folder, name, message, resources, scopes, items):
    for data in records(folder / f"{name}.pb"):
        request = message.FromString(data)
        resource, = getattr(request, resources)
        assert attributes(resource.resource.attributes) == {"service.name": "rattle-observability"}
        scope, = getattr(resource, scopes)
        item, = getattr(scope, items)
        yield item


def check_capture(folder, started, ended):
    traces = read(folder, "traces", ExportTraceServiceRequest, "resource_spans", "scope_spans", "spans")
    logs = read(folder, "logs", ExportLogsServiceRequest, "resource_logs", "scope_logs", "log_records")
    metrics = read(folder, "metrics", ExportMetricsServiceRequest, "resource_metrics", "scope_metrics", "metrics")
    expected = [("/fail", 503), ("other", 404), ("/stream", 200)]
    identities = set()
    for span, log, metric, (route, status) in zip(traces, logs, metrics, expected, strict=True):
        point, = metric.gauge.data_points
        exemplar, = point.exemplars
        assert metric.name == "rattle.http.sampled.duration"
        assert metric.unit == "us"
        assert log.event_name == "http.response.completed"
        assert span.name == route
        assert span.status.code == (2 if status == 503 else 0)
        assert log.severity_number == (17 if status == 503 else 9)
        for item in (span, log, point):
            assert attributes(item.attributes) == {"http.route": route, "http.response.status_code": status}
        assert started <= span.start_time_unix_nano <= span.end_time_unix_nano <= ended
        assert span.end_time_unix_nano == log.time_unix_nano == point.time_unix_nano == exemplar.time_unix_nano
        assert span.end_time_unix_nano - span.start_time_unix_nano == point.as_int * 1000
        assert point.as_int == exemplar.as_int
        assert len(span.trace_id) == 16 and any(span.trace_id)
        assert len(span.span_id) == 8 and any(span.span_id)
        assert span.trace_id == log.trace_id == exemplar.trace_id
        assert span.span_id == log.span_id == exemplar.span_id
        identities.add(span.trace_id)
    assert len(identities) == len(expected)


def wait_for_failure(client):
    deadline = time.monotonic() + 5
    while samples(client.scrape())["rattle_export_failed_total"] == 0:
        if time.monotonic() > deadline:
            raise TimeoutError("export failure was not counted")
        time.sleep(0.05)


def live(binary, folder):
    port = free_port()
    config = configuration(folder, port)
    started = time.time_ns()
    with server("--collector", str(port)) as application:
        # Fail one batch before startup. Only subsequent completions should arrive.
        with socket.create_connection((HOST, application), timeout=5) as connection:
            client = Client(connection)
            client.wait(client.request("/"), 204)
            wait_for_failure(client)
        with running([binary, "--config", config]) as process:
            wait_for_receiver(process, port)
            with socket.create_connection((HOST, application), timeout=5) as connection:
                client = Client(connection)
                client.wait(client.request("/fail"), 503)
                client.wait(client.request("/private?token=do-not-export"), 404)
                assert client.wait(client.request("/stream")) == b"first\nlast\n"
                with socket.create_connection((HOST, application), timeout=5) as peer:
                    blocked(Client(peer, pause=True))
                expect_counts(client, 4, 1)
                wait_for_files(folder, 3)
                totals = samples(client.scrape())
                assert totals["rattle_export_skipped_total"] == 0
                assert totals["rattle_export_failed_total"] == 1
        ended = time.time_ns()
    check_capture(folder, started, ended)
    print("Live Collector received three correlated HTTP outcomes after recovery, no replay, raw URLs, scrape or reset details")


def stalled():
    # Occupy the only exporter with an unresponsive TCP peer. All 48 HTTP
    # completions must still be counted, including the 16 beyond queue capacity.
    with socket.socket() as sink:
        sink.bind((HOST, 0))
        sink.listen(4)
        sink.settimeout(3)
        with server("--collector", str(sink.getsockname()[1])) as application:
            with socket.create_connection((HOST, application), timeout=4) as connection:
                client = Client(connection)
                client.wait(client.request("/"), 204)
                peer, _ = sink.accept()
                with peer:
                    streams = [client.request("/fail") for _ in range(48)]
                    for stream in streams:
                        client.wait(stream, 503)
                    counts = samples(client.scrape())
                    assert counts["rattle_http_responses_total"] == 49
                    assert counts["rattle_http_server_errors_total"] == 48
                    assert counts["rattle_export_skipped_total"] == 16
                    assert counts["rattle_http_missed_total"] == 0
                    wait_for_failure(client)
    print("Stalled sink preserved all 49 replies, counted 16 skipped details and recorded delivery failure")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collector", default="otelcol")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        live(args.collector, Path(folder))
    stalled()
