"""Drive the real exporter against a scripted, loopback-only HTTP/2 peer."""

from contextlib import closing
import socket
import subprocess
import time

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.events import DataReceived, RequestReceived, StreamEnded, StreamReset
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceResponse
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceResponse
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse

from collector import EXPORTER
from check import HOST, samples
from live import BATCH, check_capture, pending_batch
from wire import (
    ExportLogsServiceRequest,
    ExportMetricsServiceRequest,
    ExportTraceServiceRequest,
    check_signals,
)


PATHS = [
    "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
    "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
    "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
]
REPLIES = [
    (ExportTraceServiceResponse, "rejected_spans"),
    (ExportLogsServiceResponse, "rejected_log_records"),
    (ExportMetricsServiceResponse, "rejected_data_points"),
]
SECRET = "private-peer-message"


def partial(index, count, message=SECRET):
    response, field = REPLIES[index]
    reply = response()
    setattr(reply.partial_success, field, count)
    reply.partial_success.error_message = message
    return reply.SerializeToString()


def frame(payload):
    return b"\0" + len(payload).to_bytes(4, "big") + payload


def respond(h2, stream, action):
    if callable(action):
        return action(h2, stream)
    if action == "stall":
        return
    if action == "late":
        # The peer already has the request. Delay only its acknowledgment.
        time.sleep(0.65)
        action = b""
    h2.send_headers(stream, [(":status", "200"), ("content-type", "application/grpc")])
    if action == "oversize":
        # Advertising the length alone must be enough to refuse this reply.
        h2.send_data(stream, b"\0" + (65537).to_bytes(4, "big"))
        return
    if action == "no-trailers":
        h2.send_data(stream, frame(b""), end_stream=True)
        return
    if isinstance(action, int):
        trailers = [("grpc-status", str(action)), ("grpc-message", SECRET)]
    else:
        data = frame(action)
        h2.send_data(stream, data[:2])
        h2.send_data(stream, data[2:])
        trailers = [("grpc-status", "0")]
    h2.send_headers(stream, trailers, end_stream=True)


def serve(connection, actions):
    connection.settimeout(6)
    h2 = H2Connection(config=H2Configuration(client_side=False, header_encoding="ascii"))
    h2.initiate_connection()
    connection.sendall(h2.data_to_send())
    streams = {}
    bodies = {}
    received = []
    deadline = time.monotonic() + 10
    while True:
        if time.monotonic() > deadline:
            raise TimeoutError("exporter did not finish")
        data = connection.recv(65536)
        if not data:
            break
        for event in h2.receive_data(data):
            if isinstance(event, RequestReceived):
                index = len(streams)
                assert index < len(actions), "unexpected extra attempt"
                headers = dict(event.headers)
                assert headers[":method"] == "POST"
                assert headers[":path"] == PATHS[index]
                assert headers["content-type"].startswith("application/grpc")
                streams[event.stream_id] = index
                bodies[event.stream_id] = bytearray()
            elif isinstance(event, DataReceived):
                bodies[event.stream_id].extend(event.data)
                h2.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
            elif isinstance(event, StreamEnded):
                stream = event.stream_id
                body = bodies.pop(stream)
                assert len(body) >= 5 and body[0] == 0
                assert int.from_bytes(body[1:5], "big") == len(body) - 5
                received.append(bytes(body[5:]))
                respond(h2, stream, actions[streams[stream]])
            elif isinstance(event, StreamReset):
                assert event.stream_id in streams
        outbound = h2.data_to_send()
        if outbound:
            connection.sendall(outbound)
    assert len(streams) == len(received) == 3
    return (
        ExportTraceServiceRequest.FromString(received[0]),
        ExportLogsServiceRequest.FromString(received[1]),
        ExportMetricsServiceRequest.FromString(received[2]),
    )


def check(name, actions, expected, code):
    with closing(socket.socket()) as listener:
        listener.bind((HOST, 0))
        listener.listen(1)
        listener.settimeout(5)
        port = listener.getsockname()[1]
        command = [EXPORTER, str(port), "800"]
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
            try:
                connection, _ = listener.accept()
                with connection:
                    check_signals(*serve(connection, actions))
                output, errors = child.communicate(timeout=5)
            finally:
                if child.poll() is None:
                    child.kill()
        assert SECRET not in output + errors
        assert output.splitlines() == expected, (name, expected, output, errors)
        assert child.returncode == code, (name, child.returncode)
        print(f"{name} passed")


def check_batch(name, actions, failures, events=BATCH, *, deadlines=0):
    with pending_batch(events) as (client, sink, _application, started):
        connection, _ = sink.accept()
        with connection:
            messages = serve(connection, actions)
        check_capture(messages, events, started, time.time_ns())

        # The next successful export is a barrier for the previous batch's
        # failure accounting. Any replay changes the identities or cardinality.
        next_start = time.time_ns()
        client.wait(client.request("/"), 204)
        connection, _ = sink.accept()
        with connection:
            following = serve(connection, [b"", b"", b""])
        check_capture(following, [("/", 204)], next_start, time.time_ns())

        counts = samples(client.scrape())
        assert counts["rattle_http_responses_total"] == len(events) + 2
        assert counts["rattle_export_skipped_total"] == 0
        assert counts["rattle_export_deadlines_total"] == deadlines, (name, counts)
        assert counts["rattle_export_settled_total"] == len(events) + 2
        # The first connection was deliberately dropped to hold the drain.
        observed = counts["rattle_export_failed_total"] - 1
        assert observed == failures, (name, failures, observed)
        print(f"{name} passed, {observed} of {len(events)} counted as failed")


def main():
    check("warning and empty partial success",
          [partial(0, 0), partial(1, 0, ""), b""],
          ["trace warning", "logs ok", "metrics ok"], 0)
    check("partial success with no retry",
          [partial(i, 1) for i in range(3)],
          ["trace partial 1", "logs partial 1", "metrics partial 1"], 1)
    check("invalid counts and remote status",
          [partial(0, -1), partial(1, 2), 14],
          ["trace invalid", "logs invalid", "metrics grpc 14"], 1)
    check("oversize, missing trailers and deadline",
          ["oversize", "no-trailers", "stall"],
          ["trace grpc 8", "logs grpc 2", "metrics grpc 4"], 1)

    full = [("/", 204), ("/fail", 503)] * 16
    check_batch("full batch with warnings", [partial(i, 0) for i in range(3)], 0, full)

    delayed = [("/", 204)] * 28
    check_batch("late metrics acknowledgment", [b"", b"", "late"], 0, delayed)
    check_batch("missing metrics acknowledgment", [b"", b"", "stall"], 28, delayed, deadlines=1)

    # There is one metric with four points. Rejecting two of them is valid.
    check_batch("partial spans and points without retry",
                [partial(0, 1), partial(1, 0), partial(2, 2)], 3)
    check_batch("overlapping rejections capped at batch size",
                [partial(0, 3), partial(1, 3), b""], len(BATCH))
    check_batch("impossible rejection count",
                [b"", partial(1, len(BATCH) + 1), b""], len(BATCH))
    check_batch("one RPC unavailable, later signals still attempted",
                [14, b"", b""], len(BATCH))


if __name__ == "__main__":
    main()
