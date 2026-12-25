# Verification scope

## Recorder and snapshot

The [recorder](core/src/lib.rt) has a totality mark. Each method has an explicit effect limit. The [reference transition](core/specs/Lib.antt) defines the entire next state in terms of the old counts and a single input. A reset and a completed response contribute to disjoint counts. The duration histogram covers both. The transition freezes on overflow instead of wrapping a counter or making a cumulative bucket disagree with the count.

The [snapshot](prometheus/src/lib.rt) has a clause for every field copied from the recorder. Snapshot capture borrows the recorder immutably and returns a fixed set of owned numbers. Encoding can allocate after the caller has released the borrow. The compiler does not establish that our choice of names, media type, text or units matches the Prometheus specification. The independent parser and live scrape tests check those decisions.

The [correlation example](examples/correlation/src/main.rt) gives the occupied and empty slot cases separate contracts. In both cases the returned application status stays unchanged and the local metric transition is identical. It proves preservation of the supplied IDs, without asserting how the runtime obtained them or whether the peer can be trusted.

The recorder methods have no clock or transport dependency. Rattle's effect restriction still permits memory writes and atomics. The [machine code check](core/README.md#inspect-the-update-path) is specific to one compiler and binary. It cannot guarantee constant time, a scheduling bound or a particular throughput.

## Capture and delivery

The [queue](queue/src/lib.rt) proves bounded insertion into 32 slots, preservation of the existing prefix, a saturating loss count on a full queue, and transfer of the whole pending batch on drain. The example assigns a prepared ID at admission. No completion slot is reserved across an await. If a completed response has no ID, the example increments `rattle_export_skipped_total` directly. The queue’s own drop counter is a separate library property.

The [classifier](export/reply/src/lib.rt) proves how a signed rejection count maps to acceptance, a warning, partial acceptance or an invalid result. It takes the number offered as an input. The network adapter computes the offered count. The policy also proves timestamp admission and the arithmetic for the failure counter. For each batch the increment is the smaller of the batch size and the sum of invalid inputs and the three rejection counts. A failed RPC, oversized request or invalid response charges every valid completion for that signal. A warning with no rejected records counts as success.

Two rejections in different signals might refer to the same completion. OTLP does not identify the rejected items. The bound is conservative, and assumes one span, log and metric point per valid input. The mapping between those inputs and the three requests is tested at runtime. The example adds each increment to a machine-word diagnostic counter that can wrap.

The queue and classifier have their own library checks. The [transport](export/src/lib.rt), [mapping](export/src/capture.rt), clock, generated protobuf code and network tests were exercised through unproved builds. The tests use a 256 KiB encoded request limit and 64 KiB reply limit. They cannot establish a whole-process memory bound. There is no automatic retry, persistence, deduplication or graceful flush on exit.

## Service and job context

The generic [job adapter](scope/src/lib.rt) requires exactly the inner service’s acceptance of the original request. Its answer relation is the inner service’s answer relation. The runtime keeps the snapshot stable across polls and relates each returned value to the inner future. These contracts do not establish the relationship between two thread-local accesses. Tests cover inheritance, isolation and restoration. Treat the explicit service context as authoritative for any safety property.

The [child constructor](queue/src/lib.rt) preserves both trace halves and the sampling bit. It records the immediate parent and refuses a zero or repeated span ID. It cannot establish global uniqueness. The [HTTP tests](tests/contexts.py) exercise propagation while streams overlap, including a refill between admission and completion. The tests decode the actual log, span and exemplar. The HTTP header codec is tested against wire values. Its contracts do not specify the W3C grammar.

## Negative tests

[Eight changes](core/tests/mutations.py) test the boundary. Reusing or losing a stream token should fail ownership checking. Altering a reply, omitting status 500, making a bucket upper bound exclusive, counting a reset as success, hiding overflow or allocating a temporary vector should fail the corresponding proof obligation. Infrastructure, parse and unrelated type errors do not count.

## Runtime boundaries

- The example HTTP server and wire fixtures use `proved = False`. Build the libraries separately to check their own proofs. Neither the example executable nor the network path has an end-to-end proof.
- A token is linear. A driver can still issue two tokens for the same stream. An application can edit the recorder's public fields. The integration must enforce a single owner and use the transition methods.
- The loopback server demonstrates bodyless application replies, streaming replies with trailers, peer cancellation, disconnects and asynchronous scrapes. The adapter holds a pending guard across suspension. It creates and consumes the linear recorder token inside the guard’s drop routine, so one guard per real stream remains a runtime obligation. Its resource limits rely on the pinned runtime and HTTP/2 implementation. A try-lock failure increments a separate machine-word diagnostic counter, which can wrap. This is a diagnostic example, without multi-worker snapshot aggregation or durability.
- A successful local send cannot establish peer receipt. The tests do not cover streaming RPC trailers or a deadline racing a reset. The recording example must not be used to infer those outcomes.
- Prometheus text samples are decimal. Prometheus stores floating point samples and may round large integers. The recorder uses integer arithmetic with explicit overflow semantics.
- The OTLP fixture uses synthetic IDs and timestamps. The live example accepts one version 00 parent from its loopback peer and uses nonblocking Linux random reads for local IDs. A startup Unix timestamp plus monotonic elapsed time supplies the end time, so subsequent wall-clock adjustments may cause drift. The live test verifies correlation after Collector ingestion, and uses a stalled TCP peer to exercise detail loss. These tests cannot establish downstream persistence or compatibility with compressed gRPC messages.

## Reproducing the checks

Follow the commands in the [README](README.md). The recorded runs used Bazel 9.3.1 with `--define checked=take`, matching [cached upstream artifacts](https://github.com/suryarajendhran/rattle-builds/releases/tag/rattle-3237c1496) and Rattle at `3237c1496bb7566637d2bacf51c67d8c984d4e56`. This trusts those upstream artifacts. The local library checks ran on the source. For an independent check, use the normal commands without the cache flag. The Rattle compiler used here had SHA-256 `f33002fbf311d44a0c1d4df229dbcbed5bdb06e401a992fb12f615fdc35747e0`.

Before broader use, test gRPC stream termination, trusted context parsing, compression, multi-worker aggregation and extended outages. Repeat the [paced comparison](tests/LOAD.md) across offered loads on an isolated host. Compare the application replies and measure allocations, wait time, CPU, memory, loss, throughput and tail latency under normal traffic and a stalled sink.
