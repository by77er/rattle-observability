"""Check the delayed-issue rules, paced drivers and rejection of inconsistent trial data."""

import argparse
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import tempfile

from check import ROOT
from load import release
from rpc_times import intervals
from sessions import experiment, summarize, validate_pacing


def rejected(function, *args):
    try:
        function(*args)
    except (ValueError, AssertionError):
        return
    raise AssertionError(f"invalid input accepted by {function.__name__}")


def rules():
    # No gap before the first group. A delay does not rebase future releases.
    assert release(0, 0, 0, 4, 2, 25) == 0
    assert release(1, 10, 1, 4, 2, 25) == 35
    assert release(2, 20, 36, 4, 2, 25) == 40
    assert release(2, 20, 36, 0, 2, 25) == 20
    for bad in ((-1, 0, 0), (0, 1, 0), (0, 0, 1), (0, -1, 1)):
        rejected(validate_pacing, *bad)

    row = dict(batches={s: [32, 32] for s in ("traces", "logs", "metrics")},
               marks=[[0, 1, 2, 3, 4, 5, 6, 12], [7, 8, 14, 15, 16, 17, 18, 19]])
    first, second = list(intervals(row))
    assert first == (32, [1, 1, 0, 1, 1, 1, 1, 1, 6, 10])
    assert second == (32, [1, 6, 4, 2, 1, 1, 1, 1, 1, 5])
    row["marks"][1][2] = 11  # The preceding RPC is still in progress.
    rejected(lambda: list(intervals(row)))


def check(binary, driver):
    cpus = sorted(os.sched_getaffinity(0))[:3]
    if len(cpus) != 3:
        raise RuntimeError("need three available CPUs")
    with tempfile.TemporaryDirectory() as d, redirect_stdout(StringIO()):
        path = Path(d) / "control.jsonl"
        args = argparse.Namespace(server=[f"a={binary}", f"b={binary}"], groups=8, cycles=1,
                                  widths=[4], modes=["local"], cpus=cpus, interval_us=5000,
                                  min_gap_us=2500, delay_every=3, delay_us=12000,
                                  timestamps=False, one_group=False, driver=driver, rpc_times=False,
                                  collector="otelcol", path=path)
        experiment(args)
        summarize(path)
        lines = path.read_text().splitlines()
        for key, index, value in (("lag_ns", 2, 0), ("writes_ns", 1, 10**10),
                                  ("latency_ns", 0, -1), ("lag_ns", 3, 0)):
            row = json.loads(lines[0])
            row[key][index] = value
            path.write_text("\n".join([json.dumps(row), *lines[1:]]) + "\n")
            rejected(summarize, path)
    print(f"Checked pacing and invalid replays with {driver or 'Python'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=ROOT / "bazel-bin/examples/server/server")
    parser.add_argument("--driver", type=Path)
    options = parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    rules()
    check(options.server, None)
    if options.driver:
        check(options.server, options.driver.resolve())
