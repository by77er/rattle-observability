"""Paired loopback smoke benchmark for the example server, without OTLP export.

One sample spans a complete group of requests, including Python HTTP/2 work.
This measures the cost visible to this client at low load. Use a separate
load generator for saturation or a production overhead budget.
"""

import argparse
import json
import math
from pathlib import Path
import socket
from statistics import median
import time

from check import Client, HOST, samples, server


def group(client, size, group_write):
    start = time.monotonic_ns()
    pending = [client.request("/", flush=not group_write) for _ in range(size)]
    if group_write:
        client.flush()
    for stream in pending:
        if client.wait(stream, 204):
            raise ValueError("unexpected application response body")
    return time.monotonic_ns() - start


def trial(enabled, window, requests, group_write):
    options = [] if enabled else ["--disabled"]
    with server(*options) as port:
        with socket.create_connection((HOST, port), timeout=5) as connection:
            connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            client = Client(connection)
            for _ in range(128 // window):
                group(client, window, group_write)
            durations = [group(client, window, group_write) for _ in range(requests // window)]
            counts = samples(client.scrape())
            expected = requests + 128 if enabled else 0
            if counts["rattle_http_responses_total"] != expected or counts["rattle_http_missed_total"]:
                raise ValueError("response accounting mismatch")
    return durations


def summarize(path, rounds, requests):
    records = [json.loads(line) for line in path.read_text().splitlines()]
    if len(records) != 3 * rounds * 2:
        raise ValueError("incomplete experiment")
    modes = {row.get("group_write", False) for row in records}
    if len(modes) != 1:
        raise ValueError("inconsistent client write modes")
    print("Client writes once per group" if modes.pop() else "Client writes once per request")
    print("Group latency in microseconds. Each pair of columns shows disabled then enabled.")
    print("Window  Groups/run       p50             p99         requests/s     paired p50 change")
    for window in (1, 16, 64):
        runs = [row for row in records if row["window"] == window]
        if len(runs) != rounds * 2:
            raise ValueError(f"expected {rounds} pairs at window {window}")
        before = []
        after = []
        for i, row in enumerate(runs):
            number = i // 2
            enabled = (number + i) % 2 == 1
            times = row["group_ns"]
            if row["round"] != number + 1 or row["enabled"] != enabled:
                raise ValueError("wrong run order")
            if len(times) * window != requests or min(times) <= 0:
                raise ValueError("invalid sample counts or durations")
            p99 = sorted(times)[math.ceil(0.99 * len(times)) - 1]
            result = median(times) / 1000, p99 / 1000, requests * 1e9 / sum(times)
            (after if enabled else before).append(result)
        changes = [100 * (new[0] / old[0] - 1) for old, new in zip(before, after, strict=True)]
        fields = [median(run[index] for run in group) for index in range(3) for group in (before, after)]
        print(f"{window:6} {requests // window:10} " + " ".join(f"{value:8.1f}" for value in fields)
              + f"    {median(changes):+.1f}%")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--requests", type=int, default=1024)
    parser.add_argument("--group-write", action="store_true", help="send all requests in each group together")
    parser.add_argument("--read", action="store_true")
    options = parser.parse_args()
    if options.requests < 64 or options.requests % 64 or options.rounds < 2 or options.rounds % 2:
        parser.error("use a positive multiple of 64 requests and an even number of rounds")
    if not options.read:
        with options.path.open("x") as output:
            for window in (1, 16, 64):
                for number in range(options.rounds):
                    order = [False, True] if number % 2 == 0 else [True, False]
                    for enabled in order:
                        row = dict(window=window, round=number + 1, enabled=enabled)
                        row["group_write"] = options.group_write
                        row["group_ns"] = trial(enabled, window, options.requests, options.group_write)
                        print(json.dumps(row), file=output, flush=True)
    summarize(options.path, options.rounds, options.requests)
