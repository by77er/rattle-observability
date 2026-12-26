"""Hold one OTLP reply while the real HTTP server receives a known burst.

The third burst arrives before the chosen reply or, in the control, after
the next drain. Peer times include the work of issuing and checking bursts.
Each pair runs from observing END_STREAM to returning from sendall, in
nanoseconds relative to the first END_STREAM, in traces/logs/metrics order.
"""

import argparse
import json
from pathlib import Path
import select
import socket
import time

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.events import DataReceived, RequestReceived, StreamEnded, StreamReset

from check import Client, HOST, ROOT, application
from collector import SIGNALS
from contexts import headers
from live import check_capture
from load import MESSAGES, accounting
from peer import PATHS, respond


def session(peer, received, times, gate):
    """Read through EOF. A reused connection may carry several complete batches."""
    peer.settimeout(5)
    peer.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    h2 = H2Connection(config=H2Configuration(client_side=False, header_encoding="ascii"))
    h2.initiate_connection()
    peer.sendall(h2.data_to_send())
    active = None
    first = len(received)
    while data := peer.recv(65536):
        for event in h2.receive_data(data):
            index = len(received) % 3
            if isinstance(event, RequestReceived):
                assert active is None, "overlapping signal requests"
                active = event.stream_id
                body = bytearray()
                fields = dict(event.headers)
                assert fields[":method"] == "POST" and fields[":path"] == PATHS[index]
            elif isinstance(event, DataReceived):
                assert active == event.stream_id
                body.extend(event.data)
                h2.acknowledge_received_data(event.flow_controlled_length, active)
            elif isinstance(event, StreamEnded):
                end = time.monotonic_ns()
                assert active == event.stream_id
                assert len(body) >= 5 and body[0] == 0
                assert int.from_bytes(body[1:5], "big") == len(body) - 5
                gate(len(received) // 3, SIGNALS[index], end)
                respond(h2, active, b"")
                peer.sendall(h2.data_to_send())
                times.append((end, time.monotonic_ns()))
                received.append(MESSAGES[SIGNALS[index]].FromString(bytes(body[5:])))
                active = None
            elif isinstance(event, StreamReset):
                raise AssertionError("unexpected export reset")
        if outbound := h2.data_to_send():
            peer.sendall(outbound)
    assert active is None and len(received) > first and len(received) % 3 == 0


def exercise(client, sink, held, delay_ms):
    # Prime the worker with one event. Queue the first 32 while that request
    # is pending so a timer cannot split the first full batch.
    initial = time.time_ns()
    issued = 0
    checkpoints = []

    def burst(count):
        nonlocal issued
        ids = range(issued + 1, issued + count + 1)
        streams = [client.request("/", headers=headers(f"{i:032x}"), flush=False) for i in ids]
        client.flush()
        for stream in streams:
            assert client.wait(stream, 204) == b""
        issued += count

    def snapshot(settled, skipped):
        counts = accounting(client, "collector", issued)
        actual = [int(counts[f"rattle_export_{key}_total"])
                  for key in ("settled", "skipped", "failed", "deadlines")]
        assert actual == [settled, skipped, 0, 0], (held, issued, actual)
        checkpoints.append([issued, *actual[:2]])

    # Identify each request by its supplied trace ID. The third burst is
    # deliberately omitted only when it arrives before the first full ACK.
    expected = [[1], range(2, 34), range(34, 66)]
    if not held:
        expected.append(range(66, 98))
    expected.append([98])

    def gate(batch, signal, end):
        assert batch < len(expected), "unexpected extra export"
        if signal == "traces":
            if batch == 0:
                burst(32)
            elif batch == 1:
                burst(32)
                snapshot(1, 0)
            elif batch == 2 and not held:
                # The next RPC proves that the previous batch settled and
                # the next queue was drained. Avoid guessing a safe delay.
                burst(32)
                snapshot(33, 0)
            elif batch == len(expected) - 2:
                burst(1)  # Confirm recovery with a distinct partial batch.
        if batch == 1 and signal == held:
            burst(32)
            snapshot(1, 32)
            remaining = end + delay_ms * 1_000_000 - time.monotonic_ns()
            if remaining > 0:
                time.sleep(remaining / 1e9)

    burst(1)
    received, times = [], []
    connections = 0
    while len(received) < 3 * len(expected):
        with sink.accept()[0] as peer:
            session(peer, received, times, gate)
        connections += 1
    assert not select.select([sink], [], [], .12)[0], "unexpected reconnect"
    snapshot(sum(map(len, expected)), 32 if held else 0)
    for i, ids in enumerate(expected):
        messages = received[3 * i:3 * i + 3]
        check_capture(messages, [("/", 204)] * len(ids), initial, time.time_ns())
        spans = messages[0].resource_spans[0].scope_spans[0].spans
        assert {int.from_bytes(span.trace_id, "big") for span in spans} == set(ids)
    if held:
        end, sent = times[3 + SIGNALS.index(held)]
        assert sent - end >= delay_ms * 1_000_000
    origin = times[0][0]
    return dict(held=held, minimum_ms=delay_ms if held else 0, connections=connections,
                issued_settled_skipped=checkpoints,
                end_stream_reply_ns=[[end - origin, sent - origin] for end, sent in times])


def coalesced(client, sink):
    # The worker can hold one drained batch and one queued batch. Withhold all
    # replies until every application stream ends, then inspect actual delivery.
    client.scrape()
    assert client.h2.remote_settings.max_concurrent_streams >= 96
    initial = time.time_ns()
    streams = [client.request("/", headers=headers(f"{i:032x}"), flush=False) for i in range(1, 97)]
    client.flush()
    for stream in streams:
        assert client.wait(stream, 204) == b""
    counts = accounting(client, "collector", 96)
    assert counts["rattle_export_settled_total"] == 0
    admitted = 96 - int(counts["rattle_export_skipped_total"])
    assert 32 <= admitted <= 64
    received, times, observed = [], [], []
    connections = 0
    while len(observed) < admitted:
        offset = len(received)
        with sink.accept()[0] as peer:
            session(peer, received, times, lambda *_: None)
        connections += 1
        for i in range(offset, len(received), 3):
            spans = received[i].resource_spans[0].scope_spans[0].spans
            assert 1 <= len(spans) <= 32
            check_capture(received[i:i+3], [("/", 204)] * len(spans), initial, time.time_ns())
            observed.extend(int.from_bytes(span.trace_id, "big") for span in spans)
    assert not select.select([sink], [], [], .12)[0], "unexpected reconnect"
    assert len(set(observed)) == len(observed) == admitted
    assert set(observed) <= set(range(1, 97))
    counts = accounting(client, "collector", 96)
    assert counts["rattle_export_settled_total"] == admitted
    assert counts["rattle_export_skipped_total"] == 96 - admitted
    assert counts["rattle_export_failed_total"] == counts["rattle_export_deadlines_total"] == 0
    return dict(coalesced=96, settled=admitted, skipped=96 - admitted, connections=connections)


def check(binary, signal, delay_ms, burst=False):
    with socket.socket() as sink:
        sink.bind((HOST, 0))
        sink.listen(4)
        sink.settimeout(5)
        with application(binary, "--collector", str(sink.getsockname()[1])) as (port, _):
            with socket.create_connection((HOST, port), timeout=5) as conn:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                if burst:
                    return coalesced(Client(conn), sink)
                return exercise(Client(conn), sink, signal, delay_ms)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=ROOT / "bazel-bin/examples/server/server")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--signal", choices=SIGNALS)
    mode.add_argument("--burst", action="store_true", help="send 96 requests together before any ACK")
    parser.add_argument("--hold-ms", type=int, default=15,
                        help="minimum time to withhold the chosen reply, including burst traffic")
    args = parser.parse_args()
    if not __debug__ or not 0 <= args.hold_ms <= 500:
        parser.error("enable assertions and choose a minimum hold between 0 and 500 ms")
    if args.burst:
        print(json.dumps(check(args.server.resolve(), None, 0, True)), flush=True)
    else:
        for held in [None, *([args.signal] if args.signal else SIGNALS)]:
            print(json.dumps(check(args.server.resolve(), held, args.hold_ms)), flush=True)
