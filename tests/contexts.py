"""Follow individual traces across HTTP/2 flow control and the three OTLP signals."""

import argparse
from contextlib import closing
from pathlib import Path
import socket

from check import Client, HOST, ROOT, application, samples
from lifecycle import expect_counts
from live import scope
from peer import serve


FIRST = "0123456789abcdef0123456789abcdef"
SECOND = "00000000000000000000000000000001"
PARENT = "1122334455667788"


def headers(identity, flags="01"):
    return [("traceparent", f"00-{identity}-{PARENT}-{flags}")]


def capture(sink, expected):
    records = []
    while len(records) < expected:
        connection, _ = sink.accept()
        with connection:
            trace, log, metrics = serve(connection, [b"", b"", b""])
        spans = scope(trace, "resource_spans", "scope_spans").spans
        logs = scope(log, "resource_logs", "scope_logs").log_records
        durations, = scope(metrics, "resource_metrics", "scope_metrics").metrics
        for span, record, point in zip(spans, logs, durations.gauge.data_points, strict=True):
            exemplar, = point.exemplars
            assert span.trace_id == record.trace_id == exemplar.trace_id
            assert span.span_id == record.span_id == exemplar.span_id
            assert len(span.trace_id) == 16 and any(span.trace_id)
            assert len(span.span_id) == 8 and any(span.span_id)
            assert span.span_id != span.parent_span_id
            assert span.flags & record.flags & 1 == 1
            records.append(span)
    assert len(records) == expected
    return records


def overlap(port, sink, control):
    with socket.create_connection((HOST, port), timeout=5) as connection:
        client = Client(connection, pause=True)
        first = client.request("/stream", headers=headers(FIRST))
        second = client.request("/stream", headers=headers(SECOND))
        cancelled = client.request("/stream", headers=headers(FIRST))
        for stream in (first, second, cancelled):
            while stream not in client.headers:
                client.receive()
            assert stream not in client.ended
        client.h2.reset_stream(cancelled, error_code=8)
        client.flush()
        expect_counts(control, 0, 1)

        # Force the exporter to refill its pool while both jobs are suspended.
        control.wait(control.request("/fail", headers=headers(FIRST)), 503)
        immediate, = capture(sink, 1)
        assert immediate.trace_id.hex() == FIRST and immediate.name == "/fail"
        assert immediate.parent_span_id.hex() == PARENT
        span_ids = {immediate.span_id}

        # Complete in reverse order, with a drain between the two completions.
        for stream, identity in [(second, SECOND), (first, FIRST)]:
            client.h2.increment_flow_control_window(64, stream_id=stream)
            client.flush()
            assert client.wait(stream) == b"first\nlast\n"
            span, = capture(sink, 1)
            assert span.name == "/stream" and span.trace_id.hex() == identity
            assert span.parent_span_id.hex() == PARENT
            assert span.span_id not in span_ids
            span_ids.add(span.span_id)
        expect_counts(control, 3, 1)


def invalid_and_unsampled(control, sink):
    valid = headers(FIRST)
    value = valid[0][1]
    cases = [
        [],
        valid + headers(SECOND),
        headers("0" * 32),
        [("traceparent", value.replace(PARENT, "0" * 16))],
        headers(FIRST.upper()),
        headers(FIRST, "xz"),
        [("traceparent", "ff" + value[2:])],
        [("traceparent", value[:-1])],
        [("traceparent", value + "-00")],
    ]
    control.wait(control.request("/fail", headers=headers(FIRST, "00")), 503)
    for fields in cases:
        control.wait(control.request("/", headers=fields), 204)
    control.wait(control.request("/fail", headers=headers(SECOND, "03")), 503)
    *roots, last = capture(sink, len(cases) + 1)
    assert last.trace_id.hex() == SECOND and last.parent_span_id.hex() == PARENT
    assert all(not root.parent_span_id and root.name == "/" for root in roots)
    assert len({root.trace_id for root in roots}) == len(cases)
    assert all(root.trace_id.hex() not in (FIRST, SECOND) for root in roots)
    expect_counts(control, 5 + len(cases), 1)
    counts = samples(control.scrape())
    assert counts["rattle_export_skipped_total"] == 0
    assert counts["rattle_export_failed_total"] == 0


def check(binary):
    with closing(socket.socket()) as sink:
        sink.bind((HOST, 0))
        sink.listen(4)
        sink.settimeout(5)
        with application(binary, "--collector", str(sink.getsockname()[1])) as (port, _):
            with socket.create_connection((HOST, port), timeout=5) as connection:
                control = Client(connection)
                overlap(port, sink, control)
                invalid_and_unsampled(control, sink)
    print("Trace inheritance, reverse completion, reset, invalid parents and sampling passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "bazel-bin/examples/server/server")
    check(parser.parse_args().binary)
