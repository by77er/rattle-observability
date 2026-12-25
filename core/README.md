# Recording HTTP responses

Keep a `Responses` with the owner of a connection or a group of connections. Create one `Stream` per accepted response stream and keep it in the driver's stream entry. When removing the entry, move the token into exactly one of the two terminal methods.

```rattle
use rattle_observability::{Responses, Stream};

let mut responses = Responses::new();
let first = Stream::begin();
let second = Stream::begin();

responses.reset(second, 10_000);
let status = responses.finish(first, 503, 500);
```

The example returns 503. It records one completed response, one server error and one reset. Both observations contribute to the duration histogram. The sum is 10,500 microseconds. The first two cumulative buckets contain one and two observations.

## Boundaries

- Call `finish` at the local end of the HTTP response. A service future may resolve while a response body is still streaming. A gRPC status in trailers also has a different meaning from the HTTP status.
- Call `reset` for a stream that ends by reset. A reset does not invent a status or count a normal completion. The driver supplies elapsed microseconds from its monotonic clock.
- Move `Stream` out of the stream table once. It is a linear token with a private unit field. The compiler rejects double use and ordinary scope exit with a live token. The owner must still create just one per stream, associate it with the right request and handle teardown. A token carries no request ID or timestamp. A late terminal event with no live entry should do nothing.
- Publish a read-only snapshot from the owner. Keep network work and formatting off the request path. This library provides local state only. Use the transition methods for updates. The fields are exposed for readers, and direct edits bypass the transition contracts.

## What the proofs cover

[The transition specification](specs/Lib.antt) defines the empty recorder and the entire new state after each observation. [The implementation](src/lib.rt) requires no precondition on status or elapsed microseconds. It counts 500 through 599 as server errors, returns the original status, and maintains these invariants.

- Server errors never exceed normal completions.
- The observation count equals completions plus resets.
- Each duration bucket includes its upper boundary. Counts are nondecreasing with the bound. The observation count serves as the infinite bucket.

If the new count or sum would exceed `u64::MAX`, the entire update is skipped and `full` is set. All subsequent updates leave the state frozen, including updates whose duration is zero. The flag means at least one observation could not be recorded. An exact fit remains valid.

The implementation uses `#![total]` and a `no_effects` limit on each routine. The limit still permits memory writes and atomics. It does not establish a latency budget or prove that a scheduler will run the owner. The proof uses the standard default tactic with no custom axioms.

## Verification

From the repository root, run the proof build, executable assertions and negative checks separately.

```sh
bazel build //core:rattle_observability
bazel run //core/tests
python3 core/tests/mutations.py
```

The [runtime suite](tests/src/main.rt) exercises status and bucket edges, overlapping tokens and both saturation paths. The [negative checks](tests/mutations.py) use a temporary copy of the library. A successful unchanged trial must precede the deliberate errors. Each modified trial must fail with the expected ownership error or proof diagnostic. A trial alone gives no build verdict.

On a checkout configured with matching prechecked dependency artifacts, add `--define checked=take` to the Bazel commands and `--cached-stdlib` to the Python command. This trusts those upstream artifacts while checking this library.

## Inspect the update path

After the runtime suite builds, inspect the two terminal methods with GNU binutils on x86-64 Linux.

```sh
binary=bazel-bin/core/tests/tests
nm -S "$binary" | grep 'rattle_observability::impl-Responses::'
for method in finish reset
do
    objdump -d -M intel --disassemble="rattle_observability::impl-Responses::$method" "$binary"
done
```

In the tested build both methods are leaf functions. The only data accesses use fixed offsets from the recorder pointer. Each of the four finite bounds uses a comparison and `setbe`. There are no allocator calls, system calls, locks or indirect branches. The token takes no argument register. Check the generated instructions again after changing the compiler or build settings. If either symbol was inlined, inspect its callers. A missing symbol alone says nothing about cost.
