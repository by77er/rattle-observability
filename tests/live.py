"""Follow real HTTP/2 requests through the capture queue and OTLP to the Collector."""

import argparse
from contextlib import contextmanager
from pathlib import Path
import select
import socket
import tempfile
import time

from check import Client, HOST, free_port, running, samples, server
from collector import configuration, read_signals, wait_for_files, wait_for_receiver
from lifecycle import blocked, expect_counts


# A repeated route must still produce two distinct completions.
BATCH = [("/fail", 503), ("other", 404), ("/fail", 503), ("/stream", 200)]
PRIVATE = "do-not-export"


def attributes(fields):
    result = {}
    for field in fields:
        value = field.value
        result[field.key] = getattr(value, value.WhichOneof("value"))
    assert len(fields) == len(result)
    return result


def scope(request, resources, scopes):
    assert PRIVATE.encode("ascii") not in request.SerializeToString()
    resource, = getattr(request, resources)
    assert attributes(resource.resource.attributes) == {"service.name": "rattle-observability"}
    item, = getattr(resource, scopes)
    return item


def check_capture(messages, expected, started, ended):
    traces, logs, metrics = messages
    spans = scope(traces, "resource_spans", "scope_spans").spans
    records = scope(logs, "resource_logs", "scope_logs").log_records
    metric, = scope(metrics, "resource_metrics", "scope_metrics").metrics
    assert metric.name == "rattle.http.sampled.duration"
    assert metric.unit == "us"
    assert metric.WhichOneof("data") == "gauge"

    identities = set()
    for span, log, point, (route, status) in zip(spans, records, metric.gauge.data_points, expected, strict=True):
        exemplar, = point.exemplars
        assert log.event_name == "http.response.completed"
        assert span.name == route
        assert span.status.code == (2 if status == 503 else 0)
        assert log.severity_number == (17 if status == 503 else 9)
        assert span.flags == log.flags == 1
        for item in (span, log, point):
            assert attributes(item.attributes) == {"http.route": route, "http.response.status_code": status}
        assert started <= span.start_time_unix_nano <= span.end_time_unix_nano <= ended
        assert span.end_time_unix_nano == log.time_unix_nano == point.time_unix_nano == exemplar.time_unix_nano
        assert span.end_time_unix_nano - span.start_time_unix_nano == point.as_int * 1000
        assert point.WhichOneof("value") == exemplar.WhichOneof("value") == "as_int"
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


@contextmanager
def pending_batch(events):
    # Keep the only exporter occupied with an earlier request while filling
    # the next batch. This avoids guessing when the worker will drain it.
    with socket.socket() as sink:
        sink.bind((HOST, 0))
        sink.listen(4)
        sink.settimeout(5)
        with server("--collector", str(sink.getsockname()[1])) as application:
            with socket.create_connection((HOST, application), timeout=5) as connection:
                client = Client(connection)
                client.wait(client.request("/"), 204)
                first, _ = sink.accept()
                with first:
                    started = time.time_ns()
                    pending = []
                    for route, status in events:
                        path = f"/private?token={PRIVATE}" if route == "other" else route
                        pending.append((client.request(path, flush=False), route, status))
                    client.flush()
                    for stream, route, status in pending:
                        body = client.wait(stream, status)
                        assert body == (b"first\nlast\n" if route == "/stream" else b"")
                    expect_counts(client, 1 + len(events), 0)
                    closing = time.monotonic()
                # Closing the first attempt must consume only its own observation.
                if len(events) == 32:
                    # Even a full queue waits 100 ms after a failed batch.
                    # Catch an immediate reconnect, allowing for timer granularity.
                    readable, _, _ = select.select([sink], [], [], 0.075)
                    if readable and time.monotonic() - closing < 0.075:
                        raise AssertionError("full queue bypassed the post-failure wait")
                wait_for_failure(client)
                yield client, sink, application, started


def forward_batch(sink, port):
    # Forward the next session unchanged to the real Collector. A batch
    # occupies one connection, which the worker closes after the third RPC.
    incoming, _ = sink.accept()
    with incoming, socket.create_connection((HOST, port), timeout=5) as collector:
        peers = {incoming: collector, collector: incoming}
        deadline = time.monotonic() + 5
        while True:
            ready, _, _ = select.select(list(peers), [], [], max(0, deadline - time.monotonic()))
            if not ready:
                raise TimeoutError("batch export session did not finish")
            for peer in ready:
                data = peer.recv(65536)
                if not data:
                    assert peer is incoming, "Collector closed the connection first"
                    return
                peers[peer].sendall(data)


def live(binary, folder):
    port = free_port()
    config = configuration(folder, port)
    with running([binary, "--config", config]) as process:
        wait_for_receiver(process, port)
        with pending_batch(BATCH) as (client, sink, application, started):
            forward_batch(sink, port)
            with socket.create_connection((HOST, application), timeout=5) as peer:
                blocked(Client(peer, pause=True))
            expect_counts(client, 1 + len(BATCH), 1)
            wait_for_files(folder)
            totals = samples(client.scrape())
            assert totals["rattle_export_skipped_total"] == 0
            assert totals["rattle_export_failed_total"] == 1
            assert not select.select([sink], [], [], 0.25)[0], "unexpected replay or reset details"
            ended = time.time_ns()
    check_capture(read_signals(folder), BATCH, started, ended)
    print("Collector received four correlated HTTP outcomes in one request per signal after recovery")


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
