"""Compare HTTP/2 recording and OTLP delivery at a fixed offered rate on Linux."""

import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import socket
from statistics import median
import tempfile
import time

from check import Client, HOST, ROOT, application, free_port, running, samples
from collector import SIGNALS, configuration, wait_for_receiver
from wire import ExportLogsServiceRequest, ExportMetricsServiceRequest, ExportTraceServiceRequest


SERVER = ROOT / "bazel-bin/examples/server/server"
DEFAULT_WIDTH = 4
WIDTHS = (DEFAULT_WIDTH, 16)
GROUPS = 50
INTERVAL_NS = 25_000_000
MODES = ("disabled", "local", "collector", "stalled")
MESSAGES = {
    "traces": ExportTraceServiceRequest,
    "logs": ExportLogsServiceRequest,
    "metrics": ExportMetricsServiceRequest,
}


def orders(modes):
    # Rotate a balanced sequence. With an odd number of modes, include its reverse.
    count = len(modes)
    indexes = [0, 1, 3, 2] if count == 4 else [0, 1, 4, 2, 3]
    for offset in range(count):
        order = [modes[(index + offset) % count] for index in indexes]
        yield order
        if count % 2:
            yield order[::-1]


@contextmanager
def destination(mode, folder, collector):
    if mode == "disabled":
        yield ["--disabled"]
    elif mode == "local":
        yield []
    elif mode == "stalled":
        with socket.socket() as sink:
            sink.bind((HOST, 0))
            sink.listen(16)
            yield ["--collector", str(sink.getsockname()[1])]
    else:
        port = free_port()
        config = configuration(folder, port)
        with running([collector, "--config", config]) as process:
            wait_for_receiver(process, port)
            yield ["--collector", str(port)]


def contexts(signal, message):
    if signal == "traces":
        for resource in message.resource_spans:
            for scope in resource.scope_spans:
                yield from scope.spans
    elif signal == "logs":
        for resource in message.resource_logs:
            for scope in resource.scope_logs:
                yield from scope.log_records
    else:
        for resource in message.resource_metrics:
            for scope in resource.scope_metrics:
                for metric in scope.metrics:
                    for point in metric.gauge.data_points:
                        exemplar, = point.exemplars
                        yield exemplar


def received(folder, signal, *, final=False, spans=None):
    path = folder / f"{signal}.pb"
    data = path.read_bytes() if path.exists() else b""
    identities = []
    sizes = []
    offset = 0
    while offset + 4 <= len(data):
        size = int.from_bytes(data[offset:offset + 4], "big")
        end = offset + 4 + size
        if end > len(data):
            break
        message = MESSAGES[signal].FromString(data[offset + 4:end])
        batch = [(item.trace_id, item.span_id) for item in contexts(signal, message)]
        if spans is not None and signal == "traces":
            spans.extend((s.start_time_unix_nano, s.end_time_unix_nano)
                         for s in contexts(signal, message))
        assert 1 <= len(batch) <= 32
        sizes.append(len(batch))
        identities.extend(batch)
        offset = end
    if final and offset != len(data):
        raise ValueError(f"incomplete {signal} record")
    return identities, sizes


def check_delivery(folder, expected, *, spans=None):
    batches = {}
    events = []
    for name in SIGNALS:
        items, batches[name] = received(folder, name, final=True, spans=spans)
        assert len(items) == len(set(items)) == expected, (name, len(items), expected)
        events.append(set(items))
    assert events[0] == events[1] == events[2]
    return batches


def cpu_ticks(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])


def peak_kib(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return int(line.split()[1])
    raise RuntimeError("Linux process high water mark unavailable")


def release(index, due, last_flush, gap_ns, delay_every, delay_ns):
    # Keep the original schedule for lag. Only change when issuance is allowed.
    if delay_every and (index + 1) % delay_every == 0:
        due += delay_ns
    return max(due, last_flush + gap_ns) if index and gap_ns else due


def measure(client, width, *, groups=GROUPS, writes=None, interval_ns=INTERVAL_NS,
            packets=None, one_group=False, gap_ns=0, delay_every=0, delay_ns=0):
    # Use the original schedule while earlier replies are pending. If the peer's
    # stream limit is reached, wait for credit and retain the delay in lag_ns.
    origin = time.monotonic_ns()
    last_flush = origin
    issued = []
    pending = {}
    completed = {}
    while pending or len(issued) < groups:
        limit = client.h2.remote_settings.max_concurrent_streams
        if width > limit:
            raise ValueError("group exceeds stream credit")
        if len(issued) < groups and len(pending) + width <= limit and not (one_group and pending):
            due = origin + len(issued) * interval_ns
            eligible = release(len(issued), due, last_flush, gap_ns, delay_every, delay_ns)
            now = time.monotonic_ns()
            if now >= eligible:
                issued.append(now - due)
                if packets is not None:
                    packets.start_group()
                for _ in range(width):
                    stream = client.request("/", flush=False)
                    pending[stream] = now
                client.flush()
                if writes is not None or gap_ns:
                    last_flush = time.monotonic_ns()
                    if writes is not None:
                        writes.append(last_flush - now)
                if packets is not None:
                    packets.sent_group()
                continue
            timeout = (eligible - now) / 1e9
            if packets is not None:
                if not packets.readable(timeout):
                    continue
            elif not select.select([client.connection], [], [], timeout)[0]:
                continue

        client.receive()
        client.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_QUICKACK, 1)
        ended = time.monotonic_ns()
        for stream in client.ended.intersection(pending):
            sent = pending.pop(stream)
            if packets is not None:
                packets.received(stream)
            if client.wait(stream, 204):
                raise ValueError("unexpected application body")
            completed[stream] = ended - sent

    streams = sorted(completed)
    row = {"lag_ns": issued, "latency_ns": [completed[key] for key in streams]}
    if packets is not None:
        starts = [origin + i * interval_ns + lag for i, lag in enumerate(issued)]
        row.update(packets.finish(streams, starts, width))
    return row


def accounting(client, mode, requests):
    values = samples(client.scrape())
    expected = 0 if mode == "disabled" else requests
    assert values["rattle_http_responses_total"] == expected
    assert values["rattle_http_missed_total"] == values["rattle_http_resets_total"] == 0
    return values


def wait_for_delivery(client, mode, folder, requests, expected):
    # A file can contain a full batch before the exporter has received its
    # final gRPC trailers. Wait for both ends before stopping the process.
    deadline = time.monotonic() + 16
    while True:
        counts = accounting(client, mode, requests)
        settled = counts.get("rattle_export_settled_total")
        if mode == "collector":
            assert settled is not None
        sizes = [len(received(folder, name)[0]) for name in SIGNALS]
        if settled in (None, expected) and all(size >= expected for size in sizes):
            return counts
        if time.monotonic() > deadline:
            raise TimeoutError((mode, sizes, settled, expected, counts["rattle_export_failed_total"]))
        time.sleep(0.05)


def trial(mode, binary, collector, folder, width):
    requests = width * GROUPS
    with destination(mode, folder, collector) as options:
        with application(binary, *options) as (port, process):
            with socket.create_connection((HOST, port), timeout=5) as connection:
                connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                client = Client(connection)
                client.scrape()  # Establish the connection without recording an event.
                start = cpu_ticks(process.pid)
                row = measure(client, width)
                row["cpu_ticks"] = cpu_ticks(process.pid) - start
                row["peak_kib"] = peak_kib(process.pid)
                counts = accounting(client, mode, requests)
                skipped = int(counts["rattle_export_skipped_total"])
                if mode in ("collector", "reference"):
                    counts = wait_for_delivery(client, mode, folder, requests, requests - skipped)
                elif mode == "stalled":
                    deadline = time.monotonic() + 4
                    while not counts["rattle_export_failed_total"]:
                        if time.monotonic() > deadline:
                            raise TimeoutError("stalled delivery was not reported")
                        time.sleep(0.05)
                        counts = accounting(client, mode, requests)
                row["skipped"] = int(counts["rattle_export_skipped_total"])
                row["failed"] = int(counts["rattle_export_failed_total"])
                if "rattle_export_settled_total" in counts:
                    row["settled"] = int(counts["rattle_export_settled_total"])
                    row["deadlines"] = int(counts["rattle_export_deadlines_total"])
    if mode in ("collector", "reference"):
        row["batches"] = check_delivery(folder, requests - skipped)
    return row


def experiment(output, reference, collector, width):
    binaries = dict.fromkeys(MODES, SERVER)
    if reference:
        binaries["reference"] = reference.resolve()
    for number, order in enumerate(orders(tuple(binaries)), start=1):
        for mode in order:
            binary = binaries[mode]
            with tempfile.TemporaryDirectory() as folder:
                row = trial(mode, binary, collector, Path(folder), width)
            row.update(mode=mode, round=number, sha256=sha256(binary.read_bytes()).hexdigest(),
                       width=width, groups=GROUPS, interval_ns=INTERVAL_NS,
                       ticks_per_second=os.sysconf("SC_CLK_TCK"))
            print(json.dumps(row), file=output, flush=True)


def validate(rows, requested_width=None):
    modes = MODES + ("reference",) if any(row["mode"] == "reference" for row in rows) else MODES
    expected = [(index, mode) for index, order in enumerate(orders(modes), 1) for mode in order]
    if [(row["round"], row["mode"]) for row in rows] != expected:
        raise ValueError("incomplete or out-of-order trials")
    # Legacy files have no schedule fields and always used four requests per group.
    width = rows[0].get("width", DEFAULT_WIDTH)
    if type(width) is not int or width not in WIDTHS:
        raise ValueError("unsupported group width")
    if requested_width is not None and width != requested_width:
        raise ValueError("requested width does not match the experiment")
    requests = width * GROUPS
    plan = {"width": width, "groups": GROUPS, "interval_ns": INTERVAL_NS}
    legacy = not plan.keys() & rows[0].keys()
    for row in rows:
        if legacy:
            if plan.keys() & row.keys():
                raise ValueError("mixed legacy and current trials")
        elif any(type(row.get(key)) is not int or row[key] != value for key, value in plan.items()):
            raise ValueError("incomplete or inconsistent trial schedule")
        mode = row["mode"]
        assert len(row["latency_ns"]) == requests and min(row["latency_ns"]) > 0
        assert len(row["lag_ns"]) == GROUPS and min(row["lag_ns"]) >= 0
        assert 0 <= row["failed"] <= requests - row["skipped"] <= requests
        if mode in ("reference", "collector"):
            if "settled" in row:
                assert row["settled"] == requests - row["skipped"]
                assert row["deadlines"] == 0
            assert row["failed"] == 0
            batches = row["batches"]
            assert set(batches) == set(SIGNALS)
            for sizes in batches.values():
                assert sum(sizes) == requests - row["skipped"]
                assert all(1 <= size <= 32 for size in sizes)
        elif mode == "stalled":
            assert row["failed"] > 0 and row["skipped"] > 0
        else:
            assert row["skipped"] == row["failed"] == 0
    for group in (MODES, ("reference",)):
        if len({row["sha256"] for row in rows if row["mode"] in group}) > 1:
            raise ValueError("binary changed during experiment")
    return modes, width


def summarize(path, requested_width=None):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    modes, width = validate(rows, requested_width)
    requests = width * GROUPS
    print(f"Offered {width * 1e9 / INTERVAL_NS:g} requests/s, {GROUPS} groups of {width}"
          f" every {INTERVAL_NS / 1e6:g} ms ({requests} requests per trial).")
    print("Per-run medians except the last three columns, which are totals. Times in microseconds.")
    print("Mode       Runs    p50      p99   lag p99   peak KiB   skipped   failed bound  OTLP records")
    for mode in modes:
        trials = [row for row in rows if row["mode"] == mode]
        p50 = median(median(row["latency_ns"]) for row in trials)
        p99 = median(sorted(row["latency_ns"])[(requests * 99 + 99) // 100 - 1] for row in trials)
        lag = median(max(row["lag_ns"]) for row in trials)
        rss = median(row["peak_kib"] for row in trials)
        skipped = sum(row["skipped"] for row in trials)
        failed = sum(row["failed"] for row in trials)
        records = sum(len(sizes) for row in trials for sizes in row.get("batches", {}).values())
        print(f"{mode:10} {len(trials):4} {p50/1000:7.1f} {p99/1000:8.1f} {lag/1000:8.1f}"
              f" {rss:10.0f} {skipped:9} {failed:14} {records:13}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--read", action="store_true")
    parser.add_argument("--width", type=int, choices=WIDTHS,
                        help="requests per 25 ms group (default 4, inferred from the file with --read)")
    parser.add_argument("--reference", type=Path, help="previous server binary to run with a healthy Collector")
    parser.add_argument("--collector", default="otelcol")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions must be enabled")
    if not args.read:
        with args.path.open("x") as output:
            experiment(output, args.reference, args.collector, args.width or DEFAULT_WIDTH)
    summarize(args.path, args.width)
