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
from packet_time import PacketTimes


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


def trial(binary, collector, folder, width, groups, cpus, mode, *, interval_ns=INTERVAL_NS,
          timestamps=False, one_group=False):
    enabled = mode == "export"
    count = width * groups
    with receiver(collector, folder, cpus[2], enabled) as (options, receiver_clock):
        with pinned(cpus[0]), application(binary, *options) as (port, process):
            with pinned(cpus[1]), socket.create_connection((HOST, port), timeout=5) as conn:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                client = Client(conn)
                client.scrape()
                packets = PacketTimes(conn) if timestamps else None
                if packets:
                    client.connection = packets
                server_clock = process_clock(process.pid)
                before = counters(cpus)
                writes = []
                sink = time.clock_gettime_ns(receiver_clock) if enabled else 0
                start = time.clock_gettime_ns(server_clock)
                wall = time.monotonic_ns()
                row = measure(client, width, groups=groups, writes=writes, interval_ns=interval_ns,
                              packets=packets, one_group=one_group)
                row["traffic_ns"] = time.monotonic_ns() - wall
                row["traffic_cpu_ns"] = time.clock_gettime_ns(server_clock) - start
                client.connection = conn
                counts = accounting(client, "local", count)
                skipped = int(counts["rattle_export_skipped_total"])
                if enabled:
                    counts = wait_for_delivery(client, "collector", folder, count, count - skipped)
                row["elapsed_ns"] = time.monotonic_ns() - wall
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
    spans = [] if timestamps and enabled else None
    row["batches"] = check_delivery(folder, count - skipped, spans=spans) if enabled else {}
    if spans is not None:
        row["span_ns"] = [end - start for start, end in spans]
        if one_group and not skipped:
            row["handler_windows_ns"] = packets.handler_windows(spans, width)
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
                tick_hz=os.sysconf("SC_CLK_TCK"), interval_ns=args.interval_us * 1000,
                timestamps=args.timestamps, one_group=args.one_group)
    os.environ["GOMAXPROCS"] = "1"
    with args.path.open("x") as output:
        for spec in schedule(plan):
            with tempfile.TemporaryDirectory() as d:
                row = trial(binaries[spec["name"]], args.collector, Path(d), spec["width"],
                            args.groups, spec["cpus"], spec["mode"], interval_ns=plan["interval_ns"],
                            timestamps=args.timestamps, one_group=args.one_group)
            row.update(plan=plan, **spec)
            print(json.dumps(row), file=output, flush=True)


def percentile(values, q=0.99):
    return sorted(values)[ceil(len(values) * q) - 1]


def after_flush(row):
    return percentile([ns - row["writes_ns"][i // row["width"]]
                       for i, ns in enumerate(row["latency_ns"])])


def stages(row):
    before = [row["to_tx_ns"][i // row["width"]] for i in range(len(row["latency_ns"]))]
    middle = row["wire_ns"]
    read = row["read_ns"]
    decode = [ns - tx - wire - wait for ns, tx, wire, wait in
              zip(row["latency_ns"], before, middle, read, strict=True)]
    return before, middle, read, decode


def packet_summary(rows, plan):
    print("Mode   Width Server        p99 ms by stage                       Largest stage in slowest 1%")
    print("                           ToTX    TX-RX    Read  Decode  Span    ToTX TX-RX  Read Decode")
    for mode in plan["modes"]:
        for width in plan["widths"]:
            for name in plan["servers"]:
                trials = [r for r in rows if (r["mode"], r["width"], r["name"]) == (mode, width, name)]
                ranks = []
                largest = [0, 0, 0, 0]
                for trial in trials:
                    parts = stages(trial)
                    ranks.append([percentile(part) for part in parts])
                    # Attribute each slow response on its own timeline. Marginal
                    # percentiles need not come from the same request.
                    latency = trial["latency_ns"]
                    slow = sorted(range(len(latency)), key=latency.__getitem__, reverse=True)
                    for i in slow[:ceil(len(latency) / 100)]:
                        largest[max(range(4), key=lambda j: parts[j][i])] += 1
                times = "".join(f" {median(column) / 1e6:7.3f}" for column in zip(*ranks))
                span = (f"{median(percentile(r['span_ns']) for r in trials) / 1e6:.3f}"
                        if mode == "export" else "-")
                print(f"{mode:6} {width:4d} {name:13}{times} {span:>6}"
                      f" {largest[0]:6d} {largest[1]:5d} {largest[2]:5d} {largest[3]:6d}")


def handler_summary(rows, plan):
    print("Width Server       Runs  Median group p99 ms        Largest stage in slowest 1%")
    print("                         ToStart  Active   ToRX      ToStart Active ToRX")
    for width in plan["widths"]:
        for name in plan["servers"]:
            ranks = []
            largest = [0, 0, 0]
            for row in rows:
                if (row["width"], row["name"]) != (width, name) or "handler_windows_ns" not in row:
                    continue
                groups = []
                for i, (start, end) in enumerate(row["handler_windows_ns"]):
                    last = max(row["wire_ns"][i * width:(i + 1) * width])
                    groups.append((start, end - start, last - end))
                if min(min(g) for g in groups) < -50_000:
                    raise ValueError("check the server clock anchor before interpreting span times")
                ranks.append([percentile(part) for part in zip(*groups)])
                for group in sorted(groups, key=sum, reverse=True)[:ceil(len(groups) / 100)]:
                    largest[group.index(max(group))] += 1
            if ranks:
                times = "".join(f" {median(part) / 1e6:7.3f}" for part in zip(*ranks))
                print(f"{width:5d} {name:12} {len(ranks):4d} {times}"
                      f" {largest[0]:11d} {largest[1]:6d} {largest[2]:4d}")


def paired(runs, baseline, metric):
    changes = [metric(run) / metric(ref) - 1 for run, ref in zip(runs, baseline, strict=True)]
    return f"{median(changes):+.1%} ({sum(x < 0 for x in changes)}/{len(changes)})"


def delivery_summary(rows, plan):
    # Time through drain includes the final scrape and reading the Collector files.
    print("Width Server       HTTP/s Traffic s Total s Matched/s CPU us/match Sink us/match"
          "  Matched   CPU/match change")
    for width in plan["widths"]:
        baseline = None
        for name in plan["servers"]:
            runs = [r for r in rows if (r["mode"], r["width"], r["name"]) == ("export", width, name)]
            traffic, total = [median(r[k] for r in runs) / 1e9 for k in ("traffic_ns", "elapsed_ns")]
            http = median(width * plan["groups"] * 1e9 / r["traffic_ns"] for r in runs)
            rate = median(r["settled"] * 1e9 / r["elapsed_ns"] for r in runs)
            cpu, sink = [median(r[k] / r["settled"] / 1000 for r in runs)
                         for k in ("cpu_ns", "collector_ns")]
            matched = sum(r["settled"] for r in runs)
            change = ""
            if baseline is None:
                baseline = runs
            else:
                change = paired(runs, baseline, lambda r: r["cpu_ns"] / r["settled"])
            print(f"{width:5d} {name:12} {http:7.1f} {traffic:9.3f} {total:7.3f} {rate:9.1f}"
                  f" {cpu:12.2f} {sink:13.2f} {matched:8d}   {change}")


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    if not rows:
        raise ValueError("empty experiment")
    plan = rows[0]["plan"]
    groups = plan["groups"]
    timed = "traffic_ns" in rows[0]  # Historical logs have only CPU times.
    if groups < 1 or plan["interval_ns"] <= 0:
        raise ValueError("invalid pacing")
    for r, spec in zip(rows, schedule(plan), strict=True):
        if any(r[k] != v for k, v in spec.items()):
            raise ValueError("incorrect schedule or CPU assignment")
        count = r["width"] * groups
        if (r["plan"] != plan or len(r["latency_ns"]) != count or
                len(r["lag_ns"]) != groups or len(r["writes_ns"]) != groups):
            raise ValueError("inconsistent measurements")
        assert 0 < r["traffic_cpu_ns"] <= r["cpu_ns"]
        if timed:
            assert 0 < r["traffic_ns"] <= r["elapsed_ns"]
            starts = [i * plan["interval_ns"] + lag for i, lag in enumerate(r["lag_ns"])]
            assert min(r["lag_ns"]) >= 0 and min(r["writes_ns"]) >= 0
            for i, duration in enumerate(r["latency_ns"]):
                group = i // r["width"]
                assert r["writes_ns"][group] <= duration <= r["traffic_ns"] - starts[group]
                if plan.get("one_group") and group + 1 < groups:
                    assert starts[group] + duration <= starts[group + 1]
        elif "traffic_ns" in r or "elapsed_ns" in r:
            raise ValueError("inconsistent wall times")
        assert 0 <= r["skipped"] < count
        if plan.get("timestamps"):
            assert len(r["to_tx_ns"]) == groups and len(r["wire_ns"]) == count
            if "construct_cpu_ns" in r:
                assert len(r["construct_cpu_ns"]) == groups and min(r["construct_cpu_ns"]) >= 0
            # Clock conversion can put sub-microsecond boundaries slightly out of order.
            pre, wire, read, decode = stages(r)
            assert min(wire) >= 0 and min(pre) >= -50_000 and min(read) >= -50_000 and min(decode) >= 0
            assert sorted(set(r["mixed_reads"])) == r["mixed_reads"]
            assert all(0 <= index < count for index in r["mixed_reads"])
            if plan.get("one_group"):
                assert not r["mixed_reads"]
            if r["mode"] == "export":
                assert len(r["span_ns"]) == r["settled"] and min(r["span_ns"]) >= 0
            elif "span_ns" in r:
                raise ValueError("span times require a Collector")
            if "handler_windows_ns" in r:
                assert r["mode"] == "export" and plan["one_group"] and not r["skipped"]
                assert len(r["handler_windows_ns"]) == groups
                assert all(first <= last for first, last in r["handler_windows_ns"])
        elif any(field in r for field in ("wire_ns", "to_tx_ns", "read_ns", "mixed_reads",
                                          "span_ns", "construct_cpu_ns", "handler_windows_ns")):
            raise ValueError("unexpected timestamp fields")
        if r["mode"] == "export":
            assert r["settled"] == count - r["skipped"]
            assert set(r["batches"]) == set(SIGNALS)
            for sizes in r["batches"].values():
                assert sum(sizes) == r["settled"] and all(1 <= x <= 32 for x in sizes)
        else:
            assert not r["batches"] and r["skipped"] == r["settled"] == 0
    print(f"{groups} groups per trial, interval {plan['interval_ns'] / 1e6:g} ms")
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
    if timed and "export" in plan["modes"]:
        delivery_summary(rows, plan)
    if plan.get("timestamps"):
        packet_summary(rows, plan)
    if any("handler_windows_ns" in r for r in rows):
        handler_summary(rows, plan)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("path", type=Path)
    p.add_argument("--server", action="append", default=[])
    p.add_argument("--collector", default="otelcol")
    p.add_argument("--cpus", type=int, nargs=3, default=[5, 3, 4])
    p.add_argument("--widths", type=int, nargs="+", choices=(4, 16, 32), default=[4, 16])
    p.add_argument("--interval-us", type=int, default=INTERVAL_NS // 1000,
                   help="microseconds between groups (default 25000)")
    p.add_argument("--cycles", type=int, default=3)
    p.add_argument("--groups", type=int, default=100)
    p.add_argument("--modes", nargs="+", choices=("local", "export"), default=["export"])
    p.add_argument("--read", action="store_true")
    p.add_argument("--timestamps", action="store_true", help="capture Linux TCP packet timestamps")
    p.add_argument("--one-group", action="store_true", help="finish each group before sending the next")
    opts = p.parse_args()
    if not __debug__:
        p.error("assertions must be enabled")
    if not opts.read:
        if len(opts.server) < 2 or min(opts.cycles, opts.groups, opts.interval_us) < 1:
            p.error("use at least two servers and positive sizes and interval")
        if len(set(opts.cpus)) != 3 or not set(opts.cpus) <= os.sched_getaffinity(0):
            p.error("choose three distinct available CPUs")
        if len(set(opts.modes)) != len(opts.modes) or len(set(opts.widths)) != len(opts.widths):
            p.error("choose each mode and width at most once")
        experiment(opts)
    summarize(opts.path)
