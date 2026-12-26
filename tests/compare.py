"""Compare bodyless h2c responses with h2load on Linux. See tests/LOAD.md."""

import argparse
from contextlib import contextmanager
import ctypes
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import resource
import socket
from statistics import median
import subprocess
import tempfile
import time

from check import Client, HISTOGRAM, HOST, application, samples
from load import peak_kib


def orders(names):
    # Rotate a Williams design. For odd sizes include the reverse of each row.
    size = len(names)
    offsets = [(i + 1) // 2 if i % 2 else -i // 2 for i in range(size)]
    for shift in range(size):
        row = [names[(shift + i) % size] for i in offsets]
        yield row
        if size % 2:
            yield row[::-1]


@contextmanager
def pinned(cpu):
    original = os.sched_getaffinity(0)
    try:
        os.sched_setaffinity(0, {cpu})
        yield
    finally:
        os.sched_setaffinity(0, original)


def process_clock(pid):
    # Linux clockid_t is an int. /proc/<pid>/stat rounds short runs to ticks.
    clock = ctypes.c_int()
    error = ctypes.CDLL(None).clock_getcpuclockid(pid, ctypes.byref(clock))
    if error:
        raise OSError(error, os.strerror(error))
    return clock.value


def child_cpu():
    # Only h2load exits during the timed interval. The server is still running.
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def traffic(h2load, port, window, count, log):
    # h2load appends to an existing request log.
    log.unlink(missing_ok=True)
    command = [h2load, "-t1", "-c1", "-m", str(window), "-n", str(count),
               f"--log-file={log}", f"http://{HOST}:{port}/"]
    subprocess.run(command, stdout=subprocess.DEVNULL, check=True, timeout=90)
    rows = [tuple(map(int, line.split()[:3])) for line in log.read_text().splitlines()]
    if len(rows) != count or any(status != 204 or latency < 0 for _, status, latency in rows):
        raise ValueError(f"expected {count} completed HTTP 204 responses")
    elapsed = max(t + dt for t, _, dt in rows) - min(t for t, _, _ in rows)
    latency = sorted(dt for _, _, dt in rows)
    return {
        "elapsed_us": elapsed,
        "rps": round(count * 1_000_000 / elapsed, 2),
        "p50_us": latency[math.ceil(count * .50) - 1],
        "p99_us": latency[math.ceil(count * .99) - 1],
    }


def trial(args, binary, mode, window, directory):
    enabled = mode == "local"
    options = [] if enabled else ["--disabled"]
    # Pin before process creation so all server threads inherit the same CPU.
    with pinned(args.server_cpu), application(binary, *options) as (port, process):
        with pinned(args.client_cpu):
            traffic(args.h2load, port, window, args.warmup, directory / "warmup.tsv")
            clock = process_clock(process.pid)
            start = time.clock_gettime_ns(clock)
            client_start = child_cpu()
            row = traffic(args.h2load, port, window, args.requests, directory / "timed.tsv")
            cpu_ns = time.clock_gettime_ns(clock) - start
            row["cpu_us_per_request"] = round(cpu_ns / 1000 / args.requests, 3)
            row["client_cpu_us_per_request"] = round((child_cpu() - client_start) * 1e6 / args.requests, 3)
            row["peak_kib"] = peak_kib(process.pid)
            with socket.create_connection((HOST, port), timeout=5) as connection:
                values = samples(Client(connection).scrape())
    expected = args.warmup + args.requests if enabled else 0
    for key in ("rattle_http_responses_total", HISTOGRAM + "_count"):
        if values[key] != expected:
            raise ValueError((key, values[key], expected))
    for key in ("rattle_http_missed_total", "rattle_http_resets_total",
                "rattle_http_server_errors_total", "rattle_http_recorder_full"):
        if values[key]:
            raise ValueError((key, values[key]))
    return row


def measure(args):
    binaries = {}
    for entry in args.server:
        name, _, path = entry.partition("=")
        if not name or name in binaries or not Path(path).is_file():
            raise ValueError(f"expected unique NAME=PATH, got {entry}")
        binaries[name] = Path(path).resolve()
    hashes = {name: sha256(path.read_bytes()).hexdigest() for name, path in binaries.items()}
    version = subprocess.check_output([args.h2load, "--version"], text=True).strip()
    with args.path.open("x") as output, tempfile.TemporaryDirectory() as folder:
        for cycle in range(args.cycles):
            for block, order in enumerate(orders(list(binaries))):
                for window in args.windows:
                    for mode in (args.modes if block % 2 == 0 else args.modes[::-1]):
                        for name in order:
                            row = trial(args, binaries[name], mode, window, Path(folder))
                            row.update(name=name, sha256=hashes[name], cycle=cycle, block=block,
                                       cycles=args.cycles, servers=list(binaries),
                                       modes=args.modes, windows=args.windows,
                                       mode=mode, window=window, requests=args.requests,
                                       warmup=args.warmup, h2load=version, server_cpu=args.server_cpu,
                                       client_cpu=args.client_cpu)
                            print(json.dumps(row), file=output, flush=True)


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    if not rows:
        raise ValueError("empty run")
    plan = rows[0]
    names = plan["servers"]
    fixed = ("servers", "cycles", "windows", "modes", "requests", "warmup",
             "server_cpu", "client_cpu", "h2load")
    hashes = {}
    blocks = {(cycle, block) for cycle in range(plan["cycles"])
              for block, _ in enumerate(orders(names))}
    groups = {}
    for row in rows:
        if any(row[k] != plan[k] for k in fixed):
            raise ValueError("mixed experiment plans")
        if hashes.setdefault(row["name"], row["sha256"]) != row["sha256"]:
            raise ValueError("server binary changed")
        key = row["mode"], row["window"]
        runs = groups.setdefault(key, {}).setdefault(row["name"], {})
        block = row["cycle"], row["block"]
        if block in runs:
            raise ValueError("duplicate run")
        runs[block] = row
    if set(groups) != {(m, w) for m in plan["modes"] for w in plan["windows"]}:
        raise ValueError("missing or unexpected workload")
    print("Mode      Window  Server         Runs    req/s   p50 us   p99 us   CPU us/req  peak KiB   paired vs first")
    for (mode, window), data in sorted(groups.items()):
        if set(data) != set(names) or any(runs.keys() != blocks for runs in data.values()):
            raise ValueError("missing or unexpected trial")
        base = data[names[0]]
        for name in names:
            runs = data[name]
            stats = [median(r[field] for r in runs.values())
                     for field in ("rps", "p50_us", "p99_us", "cpu_us_per_request", "peak_kib")]
            delta = [runs[b]["rps"] / base[b]["rps"] - 1 for b in base]
            print(f"{mode:9} {window:6}  {name:14} {len(runs):4} {stats[0]:8.0f} {stats[1]:8.1f}"
                  f" {stats[2]:8.1f} {stats[3]:12.2f} {stats[4]:9.0f}   {median(delta):+7.1%}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--read", action="store_true")
    parser.add_argument("--server", action="append", default=[], metavar="NAME=PATH")
    parser.add_argument("--h2load", default="h2load")
    parser.add_argument("--cycles", type=int, default=1)
    parser.add_argument("--windows", type=int, nargs="+", default=[1, 16, 64])
    parser.add_argument("--modes", choices=["local", "disabled"], nargs="+", default=["local"])
    parser.add_argument("--requests", type=int, default=20000)
    parser.add_argument("--warmup", type=int, default=1024)
    parser.add_argument("--server-cpu", type=int, default=0)
    parser.add_argument("--client-cpu", type=int, default=1)
    options = parser.parse_args()
    if not __debug__:
        parser.error("assertions must be enabled")
    if not options.read:
        if len(set(options.modes)) != len(options.modes) or len(set(options.windows)) != len(options.windows):
            parser.error("modes and windows must be unique")
        if (len(options.server) < 2 or options.client_cpu == options.server_cpu or
                min(options.cycles, options.requests, options.warmup, *options.windows) < 1):
            parser.error("use two or more servers, distinct CPUs and positive sizes")
        measure(options)
    summarize(options.path)
