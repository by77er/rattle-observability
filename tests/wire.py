"""Read the Rattle fixture with the independent OpenTelemetry Python bindings."""

from pathlib import Path
import subprocess

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.metrics.v1.metrics_pb2 import AGGREGATION_TEMPORALITY_CUMULATIVE
from opentelemetry.proto.trace.v1.trace_pb2 import Span


BINARY = Path(__file__).resolve().parents[1] / "bazel-bin/tests/otlp/otlp_fixture"


def request(signal, message):
    data = subprocess.check_output([BINARY, signal], timeout=10)
    return message.FromString(data)


def main():
    traces = request("trace", ExportTraceServiceRequest)
    logs = request("logs", ExportLogsServiceRequest)
    metrics = request("metrics", ExportMetricsServiceRequest)

    check_signals(traces, logs, metrics)
    print("Python decoded the Rattle OTLP log, span and metric with a matching exemplar")


def check_signals(traces, logs, metrics):
    assert len(traces.resource_spans) == len(logs.resource_logs) == len(metrics.resource_metrics) == 1
    assert len(traces.resource_spans[0].scope_spans) == 1
    assert len(logs.resource_logs[0].scope_logs) == 1
    assert len(metrics.resource_metrics[0].scope_metrics) == 1
    span, = traces.resource_spans[0].scope_spans[0].spans
    record, = logs.resource_logs[0].scope_logs[0].log_records
    metric, = metrics.resource_metrics[0].scope_metrics[0].metrics
    point, = metric.sum.data_points
    exemplar, = point.exemplars

    assert span.kind == Span.SPAN_KIND_SERVER
    assert span.name == "GET /"
    assert span.end_time_unix_nano - span.start_time_unix_nano == 35_000_000
    assert record.event_name == "http.response.completed"
    assert record.time_unix_nano == span.end_time_unix_nano == exemplar.time_unix_nano
    assert record.flags == span.flags == 1
    assert metric.name == "rattle.http.responses"
    assert metric.sum.aggregation_temporality == AGGREGATION_TEMPORALITY_CUMULATIVE
    assert metric.sum.is_monotonic
    assert point.as_int == exemplar.as_int == 1
    assert point.start_time_unix_nano == span.start_time_unix_nano
    assert point.time_unix_nano == span.end_time_unix_nano
    assert not point.attributes
    assert span.trace_id == record.trace_id == exemplar.trace_id == b"0123456789abcdef"
    assert span.span_id == record.span_id == exemplar.span_id == b"abcdefgh"


if __name__ == "__main__":
    main()
