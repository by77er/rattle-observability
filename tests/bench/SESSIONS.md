# Collector connection reuse experiment

The reference is [the merged server](https://github.com/by77er/rattle-observability/commit/251d3aa1bdd0665820da00d91a8e7dd24a8f533a). The candidate lets the single worker carry one HTTP/2 session into the next nonempty batch. An empty tick, a nonzero failure bound or a detected close retires the session. A failed call is never replayed. The queue size, 100 ms timer, full-queue wake, 500 ms connect timeout and one-second deadlines per RPC are unchanged.

## Measurement

The [paced comparison](../LOAD.md#paced-traffic-and-delivery-checks) ran against a real local OpenTelemetry Collector 0.167.0 on a shared Linux x86-64 VM. Each row includes ten healthy trials in balanced order. Delivery counts require matching trace, log and metric IDs at the receiver. HTTP p99 and maximum group scheduling delay are medians of trial values. Server CPU is summed over the ten request intervals, measured in 10 ms ticks, excluding any later drain. These are separate trials from the [earlier optimization study](RESULTS.md).

| Offered/s | Build | Matched / offered | Skipped | Failed | HTTP p99 ms | Max group lag ms | CPU seconds |
|---:|---|---:|---:|---:|---:|---:|---:|
| 160 | Merged | 2,000 / 2,000 | 0 | 0 | 7.03 | 3.38 | 0.51 |
| 160 | Reuse | 2,000 / 2,000 | 0 | 0 | 19.37 | 8.28 | 0.55 |
| 640 | Merged | 7,968 / 8,000 | 32 | 0 | 20.60 | 5.14 | 1.06 |
| 640 | Reuse | 7,968 / 8,000 | 32 | 0 | 23.53 | 9.74 | 1.12 |

At both offered rates the candidate matched the reference delivery count. Its median HTTP p99 and aggregate CPU time were higher in both comparisons. Client scheduling varied between runs, so this experiment does not isolate the effect of connection reuse. Keep the change experimental pending a repeat on an isolated host with longer sessions and measured connection counts.

## Correctness checks

The [scripted peer](../peer.py) observes two successful batches as six ordered RPCs on one socket. It tests idle cleanup and a new socket after closure, a rejected RPC or partial acceptance. It also closes a reused connection after the second batch’s trace reaches the peer. That batch must be charged once, and the third batch must contain only its own event. Rattle checks the local reuse predicate, including negative tests for using failed or closed sessions and refusing a healthy one. See [verification scope](../../VERIFICATION.md) for the limits on scheduling and delivery claims.

## Reproduction

Use the [pinned toolchain and proof cache](../../VERIFICATION.md#reproducing-the-checks). Build the merged commit in a sibling worktree and the candidate in this checkout. Compare each published binary to its verdict. Then supply the merged binary as the reference.

```sh
git worktree add --detach ../obs-merged 251d3aa1bdd0665820da00d91a8e7dd24a8f533a
(cd ../obs-merged && bazel build --jobs=1 --define checked=take //examples/server:server &&
  cmp bazel-bin/examples/server/server bazel-bin/examples/server/server.verdict)
bazel build --jobs=1 --define checked=take //examples/server:server //examples/export
cmp bazel-bin/examples/server/server bazel-bin/examples/server/server.verdict
python3 core/tests/mutations.py --server --cached-stdlib
python3 tests/peer.py
python3 tests/load.py pressure.jsonl --reference ../obs-merged/bazel-bin/examples/server/server --width 16
python3 tests/load.py normal.jsonl --reference ../obs-merged/bazel-bin/examples/server/server
```

| Binary | SHA-256 |
|---|---|
| Merged | `1746e868c6350e341f8c3b60962ff4b033ac26ae7dc696d8c4778165beb0663b` |
| Reuse | `2e53e0bdedd4a7e18ef68799e784a5857909783a88d3d43f98949e54c34bf605` |
