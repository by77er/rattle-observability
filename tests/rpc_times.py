"""Diagnostic timings from tests/bench/rpc-times.patch and the Collector's spans."""

from math import ceil
from statistics import median


STAGES = ("projection", "connection setup", "traces", "logs", "metrics")


def collect(path, batches, spans):
    # Each successful connection carries the three signals in the same order.
    # The worker and all spans share the server's monotonic time anchor.
    lines = path.read_text().splitlines()
    if len(lines) != len(batches["traces"]):
        raise ValueError("expected one RPC timing line per batch, check the diagnostic build")
    position = 0
    marks = []
    for line, n in zip(lines, batches["traces"], strict=True):
        tag, total, *values = line.split()
        assert tag == "RPC" and int(total) == n and len(values) == 6
        stamps = list(map(int, values))
        ends = [end for _, end in spans[position:position + n]]
        assert len(ends) == n and 0 < min(ends) <= max(ends) <= stamps[0]
        marks.append([min(ends), max(ends), *stamps])
        position += n
    assert position == len(spans)
    # Keep only times relative to the first recorded local end.
    origin = marks[0][0]
    return [[stamp - origin for stamp in group] for group in marks]


def intervals(row):
    batches = row["batches"]
    assert batches["traces"] == batches["logs"] == batches["metrics"]
    previous = 0
    assert row["marks"][0][0] == 0
    for n, marks in zip(batches["traces"], row["marks"], strict=True):
        first, last, start, projected, ready, trace, logs, metrics = marks
        assert 0 <= first and marks == sorted(marks) and start >= previous
        overlap = max(previous - last, 0)
        stages = [projected - start, ready - projected, trace - ready, logs - trace, metrics - logs]
        yield n, [last - first, start - last, overlap, start - last - overlap, *stages, metrics - start]
        previous = metrics


def p99(values):
    return sorted(values)[ceil(len(values) * .99) - 1]


def summary(rows):
    samples, tails, ranked = [], [], []
    filled = long_wait = 0
    for row in rows:
        trial = []
        for size, parts in intervals(row):
            if size == 32 and parts[2] > 0:
                filled += 1
                long_wait += parts[2] > 10_000_000
            trial.append(parts)
        samples.extend(trial)
        ranked.append([p99(column) for column in zip(*trial)])
        tails.extend(sorted(trial, key=lambda s: s[-1], reverse=True)[:ceil(len(trial) / 100)])

    print(f"{rows[0]['name']} width {rows[0]['width']}, {len(samples)} batches,"
          f" {filled} full before the prior metrics return, {long_wait} by over 10 ms")
    print("Stage (ms)                    Pooled p50   Pooled p99   Median trial p99")
    labels = ["first to last local end", "last end to export start", "prior export overlap",
              "after both to export start", *STAGES, "total service"]
    for label, vals, ranks in zip(labels, zip(*samples), zip(*ranked), strict=True):
        print(f"{label:28} {median(vals) / 1e6:11.4f} {p99(vals) / 1e6:12.4f} {median(ranks) / 1e6:18.4f}")
    print("Over 10 ms after both available", sum(v[3] > 10_000_000 for v in samples))
    for name, subset in [("slowest 1% per trial", tails),
                         ("service over 10 ms", [v for v in samples if v[-1] > 10_000_000])]:
        counts = dict.fromkeys(STAGES, 0)
        for values in subset:
            parts = values[4:9]
            counts[STAGES[parts.index(max(parts))]] += 1
        print(name, len(subset), "dominant stages", counts)
