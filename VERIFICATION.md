# Verification scope

## Recorder and snapshot

The [recorder](core/src/lib.rt) has a totality mark. Each method has an explicit effect limit. The [reference transition](core/specs/Lib.antt) defines the entire next state in terms of the old counts and a single input. A reset and a completed response contribute to disjoint counts. The duration histogram covers both. The transition freezes on overflow instead of wrapping a counter or making a cumulative bucket disagree with the count.

The [snapshot](prometheus/src/lib.rt) has a clause for every field copied from the recorder. Snapshot capture borrows the recorder immutably and returns a fixed set of owned numbers. Encoding can allocate after the caller has released the borrow. The compiler does not establish that our choice of names, media type, text or units matches the Prometheus specification. The independent parser and live scrape tests check those decisions.

The [correlation example](examples/correlation/src/main.rt) gives the occupied and empty slot cases separate contracts. In both cases the returned application status stays unchanged and the local metric transition is identical. It proves preservation of the supplied IDs, without asserting how the runtime obtained them or whether the peer can be trusted.

The recorder methods have no clock or transport dependency. Rattle's effect restriction still permits memory writes and atomics. The [machine code check](core/README.md#inspect-the-update-path) is specific to one compiler and binary. It cannot guarantee constant time, a scheduling bound or a particular throughput.

## Negative tests

[Eight changes](core/tests/mutations.py) test the boundary. Reusing or losing a stream token should fail ownership checking. Altering a reply, omitting status 500, making a bucket upper bound exclusive, counting a reset as success, hiding overflow or allocating a temporary vector should fail the corresponding proof obligation. Infrastructure, parse and unrelated type errors do not count.

## Runtime boundaries

- The example HTTP server and wire fixtures use `proved = False`. Build the libraries separately to check their own proofs. Neither the example executable nor the network path has an end-to-end proof.
- A token is linear. A driver can still issue two tokens for the same stream. An application can edit the recorder's public fields. The integration must enforce a single owner and use the transition methods.
- The loopback server demonstrates synchronous, bodyless application replies and asynchronous scrapes. Its resource limits rely on the pinned runtime and HTTP/2 implementation. A try-lock failure increments a separate machine-word diagnostic counter, which can wrap. This is a diagnostic example, without multi-worker snapshot aggregation or durability.
- A successful local send cannot establish peer receipt. The tests do not cover streaming RPC trailers or a deadline racing a reset. The recording example must not be used to infer those outcomes.
- Prometheus text samples are decimal. Prometheus stores floating point samples and may round large integers. The recorder uses integer arithmetic with explicit overflow semantics.
- The OTLP fixture uses synthetic IDs and timestamps. Independent protobuf decoding checks the chosen fields on the wire. It does not establish delivery, retry safety or compatibility with compressed gRPC messages.

## Reproducing the checks

Follow the commands in the [README](README.md). The recorded runs used Bazel 9.3.1 with `--define checked=take`, matching [cached upstream artifacts](https://github.com/suryarajendhran/rattle-builds/releases/tag/rattle-3237c1496) and Rattle at `3237c1496bb7566637d2bacf51c67d8c984d4e56`. This trusts those upstream artifacts. The local library checks ran on the source. For an independent check, use the normal commands without the cache flag. The Rattle compiler used here had SHA-256 `f33002fbf311d44a0c1d4df229dbcbed5bdb06e401a992fb12f615fdc35747e0`.

Before broader use, test real streaming termination and cancellation, trusted context parsing, bounded export queues, Collector interoperability, compression and overload. Benchmark capture disabled, counters alone and sampled detail at the same offered load. Compare the application replies and measure allocations, wait time, CPU, memory, loss, throughput and tail latency under normal traffic and a stalled sink.
