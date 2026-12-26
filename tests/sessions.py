"""Compare export workers on Linux with a real Collector and separate guest CPUs."""

import argparse
from contextlib import ExitStack, contextmanager
from hashlib import sha256
import json
from math import ceil
import os
from pathlib import Path
import socket
from statistics import median
import subprocess
import tempfile
import time

import rpc_times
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


def runnable(pid):
    # The second schedstat field counts runnable time waiting on the run queue.
    # Snapshot the same threads twice, so a changing worker set is detectable.
    return {path.parent.name: int(path.read_text().split()[1])
            for path in Path(f"/proc/{pid}/task").glob("*/schedstat")}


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


@contextmanager
def driver_process(driver, *arguments):
    with subprocess.Popen([driver, *map(str, arguments)], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as child:
        try:
            if child.stdout.readline() != b"READY\n":
                raise RuntimeError("load client did not complete warmup")
            yield child
        finally:
            if child.poll() is None:
                child.kill()


def connect(stack, port):
    conn = stack.enter_context(socket.create_connection((HOST, port), timeout=5))
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return Client(conn)


def trial(binary, collector, folder, width, groups, cpus, mode, *, interval_ns=INTERVAL_NS,
          timestamps=False, one_group=False, gap_ns=0, delay_every=0, delay_ns=0, driver=None,
          profile=False):
    enabled = mode == "export"
    count = width * groups
    with ExitStack() as files:
        options, receiver_clock = files.enter_context(receiver(collector, folder, cpus[2], enabled))
        marks = files.enter_context((folder / "marks").open("xb")) if profile else None
        with pinned(cpus[0]), application(binary, *options, stdout=marks) as (port, process):
            with pinned(cpus[1]), ExitStack() as stack:
                if driver:
                    native = stack.enter_context(driver_process(driver, port, groups, width, interval_ns,
                                                                gap_ns, delay_every, delay_ns))
                else:
                    client = connect(stack, port)
                    client.scrape()
                    conn = client.connection
                    packets = PacketTimes(conn) if timestamps else None
                    if packets:
                        client.connection = packets
                server_clock = process_clock(process.pid)
                actors = {"server": process.pid, "client": native.pid if driver else os.getpid()}
                waiting = {name: runnable(pid) for name, pid in actors.items()}
                before = counters(cpus)
                writes = []
                sink = time.clock_gettime_ns(receiver_clock) if enabled else 0
                start = time.clock_gettime_ns(server_clock)
                wall = time.monotonic_ns()
                if driver:
                    native.stdin.write(b"\n")
                    native.stdin.flush()
                    if native.stdout.readline() != b"DONE\n":
                        raise RuntimeError("load client did not complete traffic")
                    row = {}
                else:
                    row = measure(client, width, groups=groups, writes=writes, interval_ns=interval_ns,
                                  packets=packets, one_group=one_group, gap_ns=gap_ns,
                                  delay_every=delay_every, delay_ns=delay_ns)
                    row["writes_ns"] = writes
                row["traffic_ns"] = time.monotonic_ns() - wall
                row["traffic_cpu_ns"] = time.clock_gettime_ns(server_clock) - start
                for name, pid in actors.items():
                    first, last = waiting[name], runnable(pid)
                    if not first or first.keys() != last.keys():
                        raise ValueError(f"missing or changed {name} threads during traffic")
                    row[name + "_wait_ns"] = sum(last.values()) - sum(first.values())
                if driver:
                    # Scrape on a second connection. The first belongs to nghttp2.
                    client = connect(stack, port)
                else:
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
                if driver:
                    data, _ = native.communicate(input=b"\n", timeout=30)
                    if native.returncode:
                        raise RuntimeError(f"load client exited with {native.returncode}")
                    samples = json.loads(data)
                    assert set(samples) == {"latency_ns", "writes_ns", "lag_ns"}
                    row.update(samples)
                    row["control_opens"] = 1
                row["skipped"] = skipped
                row["settled"] = int(counts["rattle_export_settled_total"])
                for key in ("rattle_export_failed_total", "rattle_export_deadlines_total",
                            "rattle_http_recorder_full", "rattle_http_server_errors_total"):
                    if counts[key]:
                        raise ValueError((key, counts[key]))
    spans = [] if (timestamps or profile) and enabled else None
    row["batches"] = check_delivery(folder, count - skipped, spans=spans) if enabled else {}
    if profile:
        row["marks"] = rpc_times.collect(folder / "marks", row["batches"], spans)
    if timestamps and enabled:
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
                timestamps=args.timestamps, one_group=args.one_group, gap_ns=args.min_gap_us * 1000,
                delay_every=args.delay_every, delay_ns=args.delay_us * 1000)
    if args.driver:
        plan["driver_sha256"] = sha256(args.driver.read_bytes()).hexdigest()
    if args.rpc_times:
        plan["rpc_times"] = True
    os.environ["GOMAXPROCS"] = "1"
    with args.path.open("x") as output:
        for spec in schedule(plan):
            with tempfile.TemporaryDirectory() as d:
                row = trial(binaries[spec["name"]], args.collector, Path(d), spec["width"],
                            args.groups, spec["cpus"], spec["mode"], interval_ns=plan["interval_ns"],
                            timestamps=args.timestamps, one_group=args.one_group, gap_ns=plan["gap_ns"],
                            delay_every=plan["delay_every"], delay_ns=plan["delay_ns"], driver=args.driver,
                            profile=args.rpc_times)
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


def pacing_summary(rows, plan):
    print(f"Minimum gap {plan['gap_ns'] / 1e6:g} ms after flush,"
          f" delay {plan['delay_ns'] / 1e6:g} ms every {plan['delay_every']} groups")
    print("Mode   Width Server       Flush gaps <2ms  Due99 ms  Server wait ms  Client wait ms")
    for mode in plan["modes"]:
        for width in plan["widths"]:
            for name in plan["servers"]:
                runs = [r for r in rows if (r["mode"], r["width"], r["name"]) == (mode, width, name)]
                short, due = 0, []
                for r in runs:
                    flushes = [i * plan["interval_ns"] + lag + r["writes_ns"][i]
                               for i, lag in enumerate(r["lag_ns"])]
                    short += sum(b - a < 2_000_000 for a, b in zip(flushes, flushes[1:]))
                    due.append(percentile([ns + r["lag_ns"][i // width]
                                           for i, ns in enumerate(r["latency_ns"])]))
                server, client = [median(r[k + "_wait_ns"] for r in runs) / 1e6
                                  for k in ("server", "client")]
                print(f"{mode:6} {width:5d} {name:12} {short:15d} {median(due) / 1e6:9.2f}"
                      f" {server:15.2f} {client:15.2f}")


def validate_pacing(gap, every, delay):
    if min(gap, every, delay) < 0 or bool(every) != bool(delay):
        raise ValueError("use a nonnegative minimum gap and specify both delay options together")


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    if not rows:
        raise ValueError("empty experiment")
    plan = rows[0]["plan"]
    groups = plan["groups"]
    timed = "traffic_ns" in rows[0]  # Historical logs have only CPU times.
    if groups < 1 or plan["interval_ns"] <= 0:
        raise ValueError("invalid pacing")
    if "gap_ns" in plan:
        if not timed:
            raise ValueError("missing wall time")
        validate_pacing(plan["gap_ns"], plan["delay_every"], plan["delay_ns"])
    for r, spec in zip(rows, schedule(plan), strict=True):
        if any(r[k] != v for k, v in spec.items()):
            raise ValueError("incorrect schedule or CPU assignment")
        count = r["width"] * groups
        if "marks" in rows[0] or plan.get("rpc_times"):
            assert r["mode"] == "export" and "marks" in r
        else:
            assert "marks" not in r
        if "driver_sha256" in plan:
            assert not plan["timestamps"] and not plan["one_group"]
            assert r["control_opens"] == 1 and r["counters"]["ActiveOpens"] >= 1
        else:
            assert "control_opens" not in r
        if (r["plan"] != plan or len(r["latency_ns"]) != count or
                len(r["lag_ns"]) != groups or len(r["writes_ns"]) != groups):
            raise ValueError("inconsistent measurements")
        assert 0 < r["traffic_cpu_ns"] <= r["cpu_ns"]
        if timed:
            assert 0 < r["traffic_ns"] <= r["elapsed_ns"]
            starts = [i * plan["interval_ns"] + lag for i, lag in enumerate(r["lag_ns"])]
            assert min(r["lag_ns"]) >= 0 and min(r["writes_ns"]) >= 0
            if "gap_ns" in plan:
                assert min(r["server_wait_ns"], r["client_wait_ns"]) >= 0
                for i, start in enumerate(starts):
                    if i:
                        assert start >= starts[i - 1] + r["writes_ns"][i - 1] + plan["gap_ns"]
                    if plan["delay_every"] and (i + 1) % plan["delay_every"] == 0:
                        assert r["lag_ns"][i] >= plan["delay_ns"]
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
                opens = sum(r["counters"]["ActiveOpens"] - r.get("control_opens", 0) for r in runs)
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
    if "gap_ns" in plan:
        pacing_summary(rows, plan)
    if plan.get("timestamps"):
        packet_summary(rows, plan)
    if any("handler_windows_ns" in r for r in rows):
        handler_summary(rows, plan)
    if "marks" in rows[0]:
        for w in plan["widths"]:
            for name in plan["servers"]:
                rpc_times.summary([r for r in rows if (r["name"], r["width"]) == (name, w)])


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("path", type=Path)
    p.add_argument("--server", action="append", default=[])
    p.add_argument("--collector", default="otelcol")
    p.add_argument("--driver", type=Path, help="compiled nghttp2 pace client")
    p.add_argument("--rpc-times", action="store_true", help="require the diagnostic RPC timing patch")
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
    p.add_argument("--min-gap-us", type=int, default=0, help="wait at least this long after the prior flush")
    p.add_argument("--delay-every", type=int, default=0, help="delay issuance of every Nth group")
    p.add_argument("--delay-us", type=int, default=0, help="extra release delay on those groups")
    opts = p.parse_args()
    if not __debug__:
        p.error("assertions must be enabled")
    if not opts.read:
        if opts.driver:
            opts.driver = opts.driver.resolve()
            if opts.timestamps or opts.one_group:
                p.error("packet timestamps and single-group mode require the Python client")
        try:
            validate_pacing(opts.min_gap_us, opts.delay_every, opts.delay_us)
        except ValueError as exc:
            p.error(str(exc))
        if opts.rpc_times and opts.modes != ["export"]:
            p.error("RPC timing requires export mode alone")
        minimum = 1 if opts.rpc_times else 2
        if len(opts.server) < minimum or min(opts.cycles, opts.groups, opts.interval_us) < 1:
            p.error(f"use at least {minimum} server(s) and positive sizes and interval")
        if len(set(opts.cpus)) != 3 or not set(opts.cpus) <= os.sched_getaffinity(0):
            p.error("choose three distinct available CPUs")
        if len(set(opts.modes)) != len(opts.modes) or len(set(opts.widths)) != len(opts.widths):
            p.error("choose each mode and width at most once")
        experiment(opts)
    summarize(opts.path)
