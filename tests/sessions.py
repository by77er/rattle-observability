"""Compare export workers on Linux with a real Collector and separate guest CPUs."""

import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
from math import ceil
import os
from pathlib import Path
import socket
from statistics import median
import tempfile
import time

from check import HOST, Client, application, free_port, running
from collector import SIGNALS, configuration, wait_for_receiver
from compare import orders, pinned, process_clock
from load import INTERVAL_NS, accounting, check_delivery, measure, peak_kib, wait_for_delivery


def counters(cpus):
    # All TCP counts are namespace-wide. Use a quiet network namespace.
    tcp = {}
    for name, proto in (("snmp", "Tcp:"), ("netstat", "TcpExt:")):
        lines = Path("/proc/self/net", name).read_text().splitlines()
        keys, values = [line.split()[1:] for line in lines if line.startswith(proto)]
        tcp.update(zip(keys, map(int, values), strict=True))
    result = {key: tcp[key] for key in ("ActiveOpens", "PassiveOpens", "DelayedACKs", "RetransSegs", "OutSegs")}
    fields = {line.split()[0]: line.split() for line in Path("/proc/stat").read_text().splitlines()}
    for role, cpu in zip(("server", "client", "collector"), cpus):
        result[role + "_steal"] = int(fields[f"cpu{cpu}"][8])
    return result


@contextmanager
def receiver(binary, folder, cpu, enabled):
    if not enabled:
        yield [], None
        return
    port = free_port()
    path = configuration(folder, port)
    with pinned(cpu), running([binary, "--config", path]) as process:
        wait_for_receiver(process, port)
        yield ["--collector", str(port)], process_clock(process.pid)


def trial(binary, collector, folder, width, groups, cpus, mode):
    enabled = mode == "export"
    count = width * groups
    with receiver(collector, folder, cpus[2], enabled) as (options, receiver_clock):
        with pinned(cpus[0]), application(binary, *options) as (port, process):
            with pinned(cpus[1]), socket.create_connection((HOST, port), timeout=5) as conn:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                client = Client(conn)
                client.scrape()
                server_clock = process_clock(process.pid)
                before = counters(cpus)
                writes = []
                sink = time.clock_gettime_ns(receiver_clock) if enabled else 0
                start = time.clock_gettime_ns(server_clock)
                row = measure(client, width, groups=groups, writes=writes)
                row["traffic_cpu_ns"] = time.clock_gettime_ns(server_clock) - start
                counts = accounting(client, "local", count)
                skipped = int(counts["rattle_export_skipped_total"])
                if enabled:
                    counts = wait_for_delivery(client, "collector", folder, count, count - skipped)
                row["cpu_ns"] = time.clock_gettime_ns(server_clock) - start
                row["collector_ns"] = time.clock_gettime_ns(receiver_clock) - sink if enabled else 0
                row["peak_kib"] = peak_kib(process.pid)
                row["counters"] = {k: v - before[k] for k, v in counters(cpus).items()}
                row["writes_ns"] = writes
                row["skipped"] = skipped
                row["settled"] = int(counts["rattle_export_settled_total"])
                for key in ("rattle_export_failed_total", "rattle_export_deadlines_total",
                            "rattle_http_recorder_full", "rattle_http_server_errors_total"):
                    if counts[key]:
                        raise ValueError((key, counts[key]))
    row["batches"] = check_delivery(folder, count - skipped) if enabled else {}
    return row


def schedule(plan):
    cpus = plan["cpus"]
    for cycle in range(plan["cycles"]):
        for block, order in enumerate(orders(plan["servers"])):
            shift = (cycle + block) % 3
            for mode in plan["modes"]:
                for width in plan["widths"]:
                    for name in order:
                        yield dict(cycle=cycle, block=block, mode=mode, width=width, name=name,
                                   cpus=cpus[shift:] + cpus[:shift])


def experiment(args):
    binaries = {}
    for entry in args.server:
        name, _, path = entry.partition("=")
        if not name or name in binaries or not Path(path).is_file():
            raise ValueError("use distinct NAME=PATH entries")
        binaries[name] = Path(path).resolve()
    hashes = {k: sha256(v.read_bytes()).hexdigest() for k, v in binaries.items()}
    plan = dict(servers=list(binaries), hashes=hashes, groups=args.groups,
                widths=args.widths, modes=args.modes, cycles=args.cycles, cpus=args.cpus,
                tick_hz=os.sysconf("SC_CLK_TCK"), interval_ns=INTERVAL_NS)
    os.environ["GOMAXPROCS"] = "1"
    with args.path.open("x") as output:
        for spec in schedule(plan):
            with tempfile.TemporaryDirectory() as d:
                row = trial(binaries[spec["name"]], args.collector, Path(d), spec["width"],
                            args.groups, spec["cpus"], spec["mode"])
            row.update(plan=plan, **spec)
            print(json.dumps(row), file=output, flush=True)


def percentile(values, q=0.99):
    return sorted(values)[ceil(len(values) * q) - 1]


def after_flush(row):
    return percentile([ns - row["writes_ns"][i // row["width"]]
                       for i, ns in enumerate(row["latency_ns"])])


def paired(runs, baseline, metric):
    changes = [metric(run) / metric(ref) - 1 for run, ref in zip(runs, baseline, strict=True)]
    return f"{median(changes):+.1%} ({sum(x < 0 for x in changes)}/{len(changes)})"


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    if not rows:
        raise ValueError("empty experiment")
    plan = rows[0]["plan"]
    groups = plan["groups"]
    for r, spec in zip(rows, schedule(plan), strict=True):
        if any(r[k] != v for k, v in spec.items()):
            raise ValueError("incorrect schedule or CPU assignment")
        count = r["width"] * groups
        if (r["plan"] != plan or len(r["latency_ns"]) != count or
                len(r["lag_ns"]) != groups or len(r["writes_ns"]) != groups):
            raise ValueError("inconsistent measurements")
        assert 0 < r["traffic_cpu_ns"] <= r["cpu_ns"]
        assert 0 <= r["skipped"] < count
        if r["mode"] == "export":
            assert r["settled"] == count - r["skipped"]
            assert set(r["batches"]) == set(SIGNALS)
            for sizes in r["batches"].values():
                assert sum(sizes) == r["settled"] and all(1 <= x <= 32 for x in sizes)
        else:
            assert not r["batches"] and r["skipped"] == r["settled"] == 0
    print("Mode  Width Server        Runs CPU us/req Sink us/req p99 ms Write99 ms Post99 ms Lag99 ms"
          " Opens Batches Skips  CPU change     p99 change")
    for mode in plan["modes"]:
        for w in plan["widths"]:
            baseline = None
            for name in plan["servers"]:
                runs = [r for r in rows if (r["mode"], r["width"], r["name"]) == (mode, w, name)]
                cpu, sink = [median(r[k] / (groups * w * 1000) for r in runs)
                             for k in ("cpu_ns", "collector_ns")]
                p99, write, lag = [median(percentile(r[k]) for r in runs) / 1e6
                                   for k in ("latency_ns", "writes_ns", "lag_ns")]
                post = median(map(after_flush, runs)) / 1e6
                opens = sum(r["counters"]["ActiveOpens"] for r in runs)
                batches = sum(len(r["batches"].get("traces", [])) for r in runs)
                skipped = sum(r["skipped"] for r in runs)
                comparison = ""
                if baseline is None:
                    baseline = runs
                else:
                    dcpu = paired(runs, baseline, lambda r: r["cpu_ns"])
                    dtail = paired(runs, baseline, lambda r: percentile(r["latency_ns"]))
                    comparison = f"  {dcpu:14} {dtail}"
                print(f"{mode:6} {w:4d} {name:13} {len(runs):3d} {cpu:10.2f} {sink:10.2f}"
                      f" {p99:8.2f} {write:9.2f} {post:9.2f} {lag:8.2f} {opens:5d}"
                      f" {batches:7d} {skipped:5d}{comparison}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("path", type=Path)
    p.add_argument("--server", action="append", default=[])
    p.add_argument("--collector", default="otelcol")
    p.add_argument("--cpus", type=int, nargs=3, default=[5, 3, 4])
    p.add_argument("--widths", type=int, nargs="+", choices=(4, 16), default=[4, 16])
    p.add_argument("--cycles", type=int, default=3)
    p.add_argument("--groups", type=int, default=100)
    p.add_argument("--modes", nargs="+", choices=("local", "export"), default=["export"])
    p.add_argument("--read", action="store_true")
    opts = p.parse_args()
    if not __debug__:
        p.error("assertions must be enabled")
    if not opts.read:
        if len(opts.server) < 2 or min(opts.cycles, opts.groups) < 1:
            p.error("use at least two servers and positive sizes")
        if len(set(opts.cpus)) != 3 or not set(opts.cpus) <= os.sched_getaffinity(0):
            p.error("choose three distinct available CPUs")
        if len(set(opts.modes)) != len(opts.modes) or len(set(opts.widths)) != len(opts.widths):
            p.error("choose each mode and width at most once")
        experiment(opts)
    summarize(opts.path)
