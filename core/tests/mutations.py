"""Check the recorder's contracts and the linearity of a stream token.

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


def check(command, workspace, scratch):
    source = scratch / "src/lib.rt"
    original = source.read_text()
    subprocess.run(command, cwd=workspace, check=True)

    for case in CASES:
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cached-stdlib", action="store_true", help="Trust prechecked dependency artifacts")
    options = parser.parse_args()
    core = Path(__file__).resolve().parents[1]
    workspace = core.parent
    with tempfile.TemporaryDirectory(dir=workspace, prefix="recorder_trial_") as folder:
        scratch = Path(folder)
        shutil.copyfile(core / "BUILD.bazel", scratch / "BUILD.bazel")
        for name in ("src", "specs", "proofs"):
            shutil.copytree(core / name, scratch / name)
        command = [os.environ.get("BAZEL", "bazel"), "run"]
        if options.cached_stdlib:
            command.extend(["--define", "checked=take"])
        command.append(f"//{scratch.name}:rattle_observability.dev")
        check(command, workspace, scratch)


if __name__ == "__main__":
    main()
