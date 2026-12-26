"""Drive the real exporter against a scripted, loopback-only HTTP/2 peer."""

from contextlib import closing
import select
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
from live import BATCH, check_capture, pending_batch, submit_batch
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
FULL = [("/", 204)] * 32
NEXT = [("/fail", 503)] * 32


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
    if action == "goaway":
        # Queue successful trailers and GOAWAY in one write. Leave the
        # socket open so a TCP close cannot trigger the reconnect instead.
        respond(h2, stream, b"")
        h2.close_connection(error_code=0, last_stream_id=stream)
        return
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
    assert len(actions) == 3
    batch, = serve_batches(connection, actions)
    return batch


def receive_requests(connection, actions, *, before_first_metrics_ack=None, expect_idle=False, end_after_ack=False):
    # Unless deliberately interrupted, read through EOF to detect extra RPCs or a leaked driver.
    connection.settimeout(6)
    h2 = H2Connection(config=H2Configuration(client_side=False, header_encoding="ascii"))
    h2.initiate_connection()
    connection.sendall(h2.data_to_send())
    streams = {}
    bodies = {}
    received = []
    final_reply = None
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
                assert headers[":path"] == PATHS[index % 3]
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
                assert streams[stream] == len(received)
                received.append(bytes(body[5:]))
                if len(received) == 3 and before_first_metrics_ack:
                    before_first_metrics_ack()
                action = actions[streams[stream]]
                if action == "disconnect":
                    assert len(streams) == len(received) == len(actions)
                    return received  # The caller closes the socket without acknowledging this RPC.
                respond(h2, stream, action)
                if len(received) == len(actions):
                    final_reply = time.monotonic()
            elif isinstance(event, StreamReset):
                assert event.stream_id in streams
        outbound = h2.data_to_send()
        if outbound:
            if end_after_ack and final_reply is not None:
                # Coalesce the last response and FIN before the next full batch.
                connection.sendall(outbound, socket.MSG_MORE)
                connection.shutdown(socket.SHUT_WR)
                end_after_ack = False
            else:
                connection.sendall(outbound)
    assert len(streams) == len(received) == len(actions), (len(received), len(actions))
    if expect_idle:
        # A successful session stays available until the next idle tick.
        assert time.monotonic() - final_reply >= 0.075, "closed before idle wait"
    return received


def decode_batch(trace, logs, metrics):
    return (ExportTraceServiceRequest.FromString(trace), ExportLogsServiceRequest.FromString(logs),
            ExportMetricsServiceRequest.FromString(metrics))


def serve_batches(connection, actions, **options):
    assert len(actions) in (3, 6)
    received = receive_requests(connection, actions, **options)
    return [decode_batch(*received[i:i + 3]) for i in range(0, len(received), 3)]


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


def check_session(name, *, events=FULL, following=NEXT, final_status=b"", failures=0, deadlines=0, peer_eof=False):
    with pending_batch(events) as (client, sink, _application, started):
        # Admit the next batch before releasing the metrics RPC. Reuse and
        # recovery tests should not rely on racing the idle timer.
        def enqueue():
            submit_batch(client, following)

        first_actions = [b"", b"", final_status]
        success = [b"", b"", b""]
        reconnect = (peer_eof or final_status == "goaway" or failures > 0
                     or len(events) != 32 or len(following) != 32)
        connection, _ = sink.accept()
        with connection:
            if reconnect:
                first, = serve_batches(connection, first_actions, before_first_metrics_ack=enqueue,
                                       end_after_ack=peer_eof)
            else:
                first, second = serve_batches(connection, first_actions + success,
                                              before_first_metrics_ack=enqueue, expect_idle=True)
        if reconnect:
            connection, _ = sink.accept()
            with connection:
                second, = serve_batches(connection, success, expect_idle=len(following) == 32)

        traces, spans = set(), set()
        for messages, expected in [(first, events), (second, following)]:
            check_capture(messages, expected, started, time.time_ns())
            for span in messages[0].resource_spans[0].scope_spans[0].spans:
                assert span.trace_id not in traces and span.span_id not in spans
                traces.add(span.trace_id)
                spans.add(span.span_id)
        assert not select.select([sink], [], [], 0.2)[0], "unexpected extra connection"
        counts = samples(client.scrape())
        # pending_batch deliberately failed one earlier single-event export.
        total = 1 + len(events) + len(following)
        assert counts["rattle_http_responses_total"] == counts["rattle_export_settled_total"] == total
        assert counts["rattle_export_failed_total"] == 1 + failures
        assert counts["rattle_export_skipped_total"] == 0
        assert counts["rattle_export_deadlines_total"] == deadlines
        print(f"{name} passed")


def check_idle_refill():
    with pending_batch(FULL) as (client, sink, _application, started):
        # The unsampled child uses an ID and leaves the next queue empty.
        def unsampled():
            parent = "00-0123456789abcdef0123456789abcdef-1122334455667788-00"
            stream = client.request("/", headers=[("traceparent", parent)])
            assert client.wait(stream, 204) == b""

        connection, _ = sink.accept()
        with connection:
            batch, = serve_batches(connection, [b"", b"", b""], before_first_metrics_ack=unsampled,
                                   expect_idle=True)
        check_capture(batch, FULL, started, time.time_ns())
        assert not select.select([sink], [], [], 0.2)[0], "unexpected export on refill"
        counts = samples(client.scrape())
        assert counts["rattle_http_responses_total"] == 2 + len(FULL)
        assert counts["rattle_export_settled_total"] == 1 + len(FULL)
        assert counts["rattle_export_failed_total"] == 1
        assert counts["rattle_export_skipped_total"] == counts["rattle_export_deadlines_total"] == 0
        print("Idle close after an ID refill passed")


def check_interrupted_reuse():
    with pending_batch(FULL) as (client, sink, _application, started):
        def enqueue():
            submit_batch(client, NEXT)

        connection, _ = sink.accept()
        with connection:
            raw = receive_requests(connection, [b"", b"", b"", "disconnect"], before_first_metrics_ack=enqueue)
        first = decode_batch(*raw[:3])
        check_capture(first, FULL, started, time.time_ns())
        interrupted = ExportTraceServiceRequest.FromString(raw[3])
        spans = interrupted.resource_spans[0].scope_spans[0].spans
        assert [span.name for span in spans] == ["/fail"] * len(NEXT)
        delivered_ids = {span.trace_id for span in first[0].resource_spans[0].scope_spans[0].spans}
        interrupted_ids = {span.trace_id for span in spans}
        assert len(interrupted_ids) == len(NEXT) and not interrupted_ids.intersection(delivered_ids)

        # A replay would change the next batch's route, size or accounting.
        following = time.time_ns()
        submit_batch(client, [("/", 204)])
        connection, _ = sink.accept()
        with connection:
            messages = serve(connection, [b"", b"", b""])
        check_capture(messages, [("/", 204)], following, time.time_ns())
        assert messages[0].resource_spans[0].scope_spans[0].spans[0].trace_id not in interrupted_ids | delivered_ids
        counts = samples(client.scrape())
        total = 1 + len(FULL) + len(NEXT) + 1
        assert counts["rattle_http_responses_total"] == counts["rattle_export_settled_total"] == total
        assert counts["rattle_export_failed_total"] == 1 + len(NEXT)
        assert counts["rattle_export_skipped_total"] == counts["rattle_export_deadlines_total"] == 0
        assert not select.select([sink], [], [], 0.2)[0], "unexpected replay"
        print("Interrupted session charged once without replay")


def main():
    check_session("Consecutive full batches share one connection until idle")
    check_session("Fresh connection for a partial batch", following=BATCH)
    check_session("Fresh connection after a partial batch", events=BATCH)
    check_session("Reconnect after peer EOF", peer_eof=True)
    check_session("Reconnect after graceful GOAWAY", final_status="goaway")
    check_session("Reconnect after metrics deadline", final_status="stall", failures=len(FULL), deadlines=1)
    check_session("Reconnect after failed RPC", final_status=14, failures=len(FULL))
    check_session("Reconnect after partial acceptance", final_status=partial(2, 1), failures=1)
    check_interrupted_reuse()
    check_idle_refill()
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
