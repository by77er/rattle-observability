"""Check recorder, child context, OTLP projection or server contracts.

Run from a checkout with Python 3 and Bazel. Use a temporary copy so no edit
or interrupted trial can modify the development sources.
"""

import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


@dataclass(frozen=True)
class Mutation:
    name: str
    original: str
    replacement: str
    diagnostic: str
    goal: str = ""


FINISH = "self.record(stream, false, status, elapsed_us);"
RESET = "self.record(stream, true, 0, elapsed_us);"


def proof(method):
    return f"error: `{method}` has goals that its tactic doesn't prove"


CASES = [
    Mutation(
        "double completion",
        FINISH,
        FINISH + "\n        " + RESET,
        "error: this value may have been moved",
    ),
    Mutation(
        "lost completion",
        RESET,
        "",
        "error: a value that can't be dropped is lost here",
    ),
    Mutation(
        "different reply",
        FINISH + "\n        status",
        FINISH + "\n        503",
        proof("impl-Responses-finish"),
        "returns",
    ),
    Mutation(
        "missing 500",
        "status >= 500",
        "status > 500",
        proof("impl-Responses-record"),
        "returns",
    ),
    Mutation(
        "open upper bound",
        "if us <= limit",
        "if us < limit",
        proof("within"),
        "returns",
    ),
    Mutation(
        "lost reset",
        RESET,
        "self.record(stream, false, 0, elapsed_us);",
        proof("impl-Responses-reset"),
        "returns",
    ),
    Mutation(
        "hidden overflow",
        "self.full = true;",
        "self.full = false;",
        proof("impl-Responses-record"),
        "returns",
    ),
    Mutation(
        "allocation",
        FINISH,
        "let _buffer = Vec::<u8>::with_capacity(256);\n        " + FINISH,
        proof("impl-Responses-finish"),
        "with_capacity-_buffer-allowed",
    ),
]

CONTEXT_CASES = [
    Mutation(
        "resample a child",
        "sampled: self.sampled,",
        "sampled: true,",
        proof("impl-Context-child"),
        "returns-clause-valid",
    ),
    Mutation(
        "forget the parent",
        "parent_span_id: self.span_id,",
        "parent_span_id: 0,",
        proof("impl-Context-child"),
        "returns-clause-valid",
    ),
    Mutation(
        "lose part of the trace ID",
        "trace_low: self.trace_low,",
        "trace_low: 0,",
        proof("impl-Context-child"),
        "returns-clause-valid",
    ),
]


SERVER_CASES = [
    Mutation(
        "export a reset as a successful reply",
        "counts.reset(stream, elapsed_us);\n            None",
        "counts.reset(stream, elapsed_us);\n            Some(200)",
        proof("record_terminal"),
        "returns",
    ),
    Mutation(
        "charge a completion as a reset",
        "Some(counts.finish(stream, code, elapsed_us))",
        "{ counts.reset(stream, elapsed_us); Some(code) }",
        proof("record_terminal"),
        "returns",
    ),
]

WORKER_CASES = [
    Mutation(
        "wait on a full queue",
        "queued >= CAPACITY && failures == 0",
        "queued > CAPACITY && failures == 0",
        proof("publish-ready"),
        "returns",
    ),
    Mutation(
        "wake on sparse traffic",
        "queued >= CAPACITY && failures == 0",
        "queued >= 31 && failures == 0",
        proof("publish-ready"),
        "returns",
    ),
    Mutation(
        "accelerate after failed export",
        "queued >= CAPACITY && failures == 0",
        "queued >= CAPACITY",
        proof("publish-ready"),
        "returns",
    ),
    Mutation(
        "reuse a partial batch",
        "count == CAPACITY && failures == 0 && !closed",
        "count <= CAPACITY && failures == 0 && !closed",
        proof("publish-reusable"),
        "returns",
    ),
    Mutation(
        "reuse a failed session",
        "count == CAPACITY && failures == 0 && !closed",
        "count == CAPACITY && !closed",
        proof("publish-reusable"),
        "returns",
    ),
    Mutation(
        "reuse a closed session",
        "count == CAPACITY && failures == 0 && !closed",
        "count == CAPACITY && failures == 0",
        proof("publish-reusable"),
        "returns",
    ),
    Mutation(
        "discard a healthy full session",
        "count == CAPACITY && failures == 0 && !closed",
        "false",
        proof("publish-reusable"),
        "returns",
    ),
]

PROJECTION_CASES = [
    Mutation(
        "skip a valid 503 across all three signals",
        "if !context.sampled ||",
        "if event.status == 503 || !context.sampled ||",
        proof("capture-impl-Samples-append"),
        "returns",
    ),
    Mutation(
        "admit an invalid status",
        "start_time(event.status, event.elapsed_us, event.end_unix_nano)",
        "start_time(200, event.elapsed_us, event.end_unix_nano)",
        proof("capture-impl-Samples-append"),
        "returns",
    ),
    Mutation(
        "omit the log",
        "self.records.push(item.log());",
        "",
        proof("capture-impl-Samples-append"),
    ),
    Mutation(
        "emit the point twice",
        "self.points.push(item.point(duration));",
        "self.points.push(item.point(duration));\n        self.points.push(item.point(duration));",
        proof("capture-impl-Samples-append"),
    ),
]


def check(command, workspace, scratch, cases, filename):
    source = scratch / "src" / filename
    original = source.read_text()
    subprocess.run(command, cwd=workspace, check=True)

    for case in cases:
        if original.count(case.original) != 1:
            raise ValueError(f"{case.name} needs one unambiguous edit")
        source.write_text(original.replace(case.original, case.replacement))
        result = subprocess.run(
            command,
            cwd=workspace,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        output = result.stdout
        matched = case.diagnostic in output
        if case.goal:
            matched = matched and f"goal {case.goal}" in output
        if result.returncode == 0 or not matched:
            print(output)
            raise RuntimeError(f"Expected rejection for {case.name} at {case.diagnostic} {case.goal}")
        print(f"Rejected {case.name} at {case.goal or case.diagnostic}", flush=True)
    source.write_text(original)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cached-stdlib", action="store_true", help="Trust prechecked dependency artifacts")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--context", action="store_true", help="Check the queue's child context contract")
    group.add_argument("--server", action="store_true", help="Check HTTP outcomes, export pacing and session reuse")
    group.add_argument("--projection", action="store_true", help="Check the OTLP signal counts")
    options = parser.parse_args()
    workspace = Path(__file__).resolve().parents[2]
    filename = "lib.rt"
    if options.server:
        package, target, cases = workspace / "examples/server", "server", SERVER_CASES
        filename = "main.rt"
    elif options.projection:
        package, target, cases = workspace / "export", "rattle_export", PROJECTION_CASES
        filename = "capture.rt"
    elif options.context:
        package, target, cases = workspace / "queue", "rattle_queue", CONTEXT_CASES
    else:
        package, target, cases = workspace / "core", "rattle_observability", CASES
    with tempfile.TemporaryDirectory(dir=workspace, prefix="recorder_trial_") as folder:
        scratch = Path(folder)
        shutil.copyfile(package / "BUILD.bazel", scratch / "BUILD.bazel")
        for name in ("src", "specs", "proofs"):
            if (package / name).exists():
                shutil.copytree(package / name, scratch / name)
        if options.projection:
            # The reply library is private to //export and its tests. Preserve
            # that relationship in the copy without changing workspace visibility.
            shutil.copytree(package / "reply", scratch / "reply")
            for rule in (scratch / "BUILD.bazel", scratch / "reply/BUILD.bazel"):
                rule.write_text(rule.read_text().replace("//export", f"//{scratch.name}"))
        command = [os.environ.get("BAZEL", "bazel"), "run"]
        if options.cached_stdlib:
            command.extend(["--define", "checked=take"])
        command.append(f"//{scratch.name}:{target}.dev")
        check(command, workspace, scratch, cases, filename)
        if options.server:
            check(command, workspace, scratch, WORKER_CASES, "publish.rt")


if __name__ == "__main__":
    main()
