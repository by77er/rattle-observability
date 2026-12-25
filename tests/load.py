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
WIDTH = 4
GROUPS = 50
INTERVAL_NS = 25_000_000
REQUESTS = WIDTH * GROUPS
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


def received(folder, signal, *, final=False):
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
        assert 1 <= len(batch) <= 32
        sizes.append(len(batch))
        identities.extend(batch)
        offset = end
    if final and offset != len(data):
        raise ValueError(f"incomplete {signal} record")
    return identities, sizes


def check_delivery(folder, expected):
    batches = {}
    events = []
    for name in SIGNALS:
        items, batches[name] = received(folder, name, final=True)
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


def measure(client):
    # Use the original schedule while earlier replies are pending. If the peer's
    # stream limit is reached, wait for credit and retain the delay in lag_ns.
    origin = time.monotonic_ns()
    issued = []
    pending = {}
    completed = {}
    while pending or len(issued) < GROUPS:
        limit = client.h2.remote_settings.max_concurrent_streams
        if len(issued) < GROUPS and len(pending) + WIDTH <= limit:
            due = origin + len(issued) * INTERVAL_NS
            now = time.monotonic_ns()
            if now >= due:
                issued.append(now - due)
                for _ in range(WIDTH):
                    stream = client.request("/", flush=False)
                    pending[stream] = now
                client.flush()
                continue
            if not select.select([client.connection], [], [], (due - now) / 1e9)[0]:
                continue

        client.receive()
        client.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_QUICKACK, 1)
        ended = time.monotonic_ns()
        for stream in client.ended.intersection(pending):
            sent = pending.pop(stream)
            if client.wait(stream, 204):
                raise ValueError("unexpected application body")
            completed[stream] = ended - sent

    durations = [completed[key] for key in sorted(completed)]
    return {"lag_ns": issued, "latency_ns": durations}


def accounting(client, mode):
    values = samples(client.scrape())
    expected = 0 if mode == "disabled" else REQUESTS
    assert values["rattle_http_responses_total"] == expected
    assert values["rattle_http_missed_total"] == values["rattle_http_resets_total"] == 0
    return values


def wait_for_delivery(client, mode, folder, expected):
    # A file can contain a full batch before the exporter has received its
    # final gRPC trailers. Wait for both ends before stopping the process.
    deadline = time.monotonic() + 16
    while True:
        counts = accounting(client, mode)
        settled = counts.get("rattle_export_settled_total")
        if mode == "collector":
            assert settled is not None
        sizes = [len(received(folder, name)[0]) for name in SIGNALS]
        if settled in (None, expected) and all(size >= expected for size in sizes):
            return counts
        if time.monotonic() > deadline:
            raise TimeoutError((mode, sizes, settled, expected, counts["rattle_export_failed_total"]))
        time.sleep(0.05)


def trial(mode, binary, collector, folder):
    with destination(mode, folder, collector) as options:
        with application(binary, *options) as (port, process):
            with socket.create_connection((HOST, port), timeout=5) as connection:
                connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                client = Client(connection)
                client.scrape()  # Establish the connection without recording an event.
                start = cpu_ticks(process.pid)
                row = measure(client)
                row["cpu_ticks"] = cpu_ticks(process.pid) - start
                row["peak_kib"] = peak_kib(process.pid)
                counts = accounting(client, mode)
                skipped = int(counts["rattle_export_skipped_total"])
                if mode in ("collector", "reference"):
                    counts = wait_for_delivery(client, mode, folder, REQUESTS - skipped)
                elif mode == "stalled":
                    deadline = time.monotonic() + 4
                    while not counts["rattle_export_failed_total"]:
                        if time.monotonic() > deadline:
                            raise TimeoutError("stalled delivery was not reported")
                        time.sleep(0.05)
                        counts = accounting(client, mode)
                row["skipped"] = int(counts["rattle_export_skipped_total"])
                row["failed"] = int(counts["rattle_export_failed_total"])
                if "rattle_export_settled_total" in counts:
                    row["settled"] = int(counts["rattle_export_settled_total"])
                    row["deadlines"] = int(counts["rattle_export_deadlines_total"])
    if mode in ("collector", "reference"):
        row["batches"] = check_delivery(folder, REQUESTS - skipped)
    return row


def experiment(output, reference, collector):
    binaries = dict.fromkeys(MODES, SERVER)
    if reference:
        binaries["reference"] = reference.resolve()
    for number, order in enumerate(orders(tuple(binaries)), start=1):
        for mode in order:
            binary = binaries[mode]
            with tempfile.TemporaryDirectory() as folder:
                row = trial(mode, binary, collector, Path(folder))
            row.update(mode=mode, round=number, sha256=sha256(binary.read_bytes()).hexdigest(),
                       ticks_per_second=os.sysconf("SC_CLK_TCK"))
            print(json.dumps(row), file=output, flush=True)


def validate(rows):
    modes = MODES + ("reference",) if any(row["mode"] == "reference" for row in rows) else MODES
    expected = [(index, mode) for index, order in enumerate(orders(modes), 1) for mode in order]
    if [(row["round"], row["mode"]) for row in rows] != expected:
        raise ValueError("incomplete or out-of-order trials")
    for row in rows:
        mode = row["mode"]
        assert len(row["latency_ns"]) == REQUESTS and min(row["latency_ns"]) > 0
        assert len(row["lag_ns"]) == GROUPS and min(row["lag_ns"]) >= 0
        assert 0 <= row["failed"] <= REQUESTS - row["skipped"] <= REQUESTS
        if mode in ("reference", "collector"):
            if "settled" in row:
                assert row["settled"] == REQUESTS - row["skipped"]
                assert row["deadlines"] == 0
            assert row["failed"] == 0
            batches = row["batches"]
            assert set(batches) == set(SIGNALS)
            for sizes in batches.values():
                assert sum(sizes) == REQUESTS - row["skipped"]
                assert all(1 <= size <= 32 for size in sizes)
        elif mode == "stalled":
            assert row["failed"] > 0 and row["skipped"] > 0
        else:
            assert row["skipped"] == row["failed"] == 0
    for group in (MODES, ("reference",)):
        if len({row["sha256"] for row in rows if row["mode"] in group}) > 1:
            raise ValueError("binary changed during experiment")
    return modes


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    modes = validate(rows)
    print("Per-run medians except the last three columns, which are totals. Times in microseconds.")
    print("Mode       Runs    p50      p99   lag p99   peak KiB   skipped   failed bound  OTLP records")
    for mode in modes:
        trials = [row for row in rows if row["mode"] == mode]
        p50 = median(median(row["latency_ns"]) for row in trials)
        p99 = median(sorted(row["latency_ns"])[(REQUESTS * 99 + 99) // 100 - 1] for row in trials)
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
    parser.add_argument("--reference", type=Path, help="previous server binary to run with a healthy Collector")
    parser.add_argument("--collector", default="otelcol")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions must be enabled")
    if not args.read:
        with args.path.open("x") as output:
            experiment(output, args.reference, args.collector)
    summarize(args.path)
