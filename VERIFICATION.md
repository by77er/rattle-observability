# Verification scope

## Server proof build

The [server target](examples/server/BUILD.bazel) builds with `proved = True`. On December 26, 2026, `bazel build --jobs=1 --define checked=take //examples/server:server` completed the executable verdict. The verified baseline and the optimized build with `o3 = True` and `whole_program = True` each matched their own `server.verdict` byte for byte. The build checked the application, generated OTLP bindings and project dependencies locally, trusting the pinned cache for Rattle's logic and standard libraries. It added no application axioms.

Use `bazel build --define checked=off //examples/server:server` to recheck the upstream libraries as well. This run exceeded the available memory on a 10 GB machine while checking the upstream core theorem. For interactive diagnostics use `bazel run //examples/server:server.dev`. The development target alone cannot establish a verdict.

Once the clock read and recorder lock succeed, [record_terminal](examples/server/src/main.rt) must preserve the optional status and apply the recorder's reference transition. A reset returns no status for export. A completion returns the original status. The helper must terminate without panicking and respect the recorder's effect limit. The [worker](examples/server/src/publish.rt) must admit exactly the Unix timestamps that fit in a 64-bit unsigned integer. The [clock adapter](export/transport/src/lib.rt) makes no promise about wakeup time.

## Recorder and snapshot

The [recorder](core/src/lib.rt) has a totality mark. Each method has an explicit effect limit. The [reference transition](core/specs/Lib.antt) defines the entire next state in terms of the old counts and a single input. A reset and a completed response contribute to disjoint counts. The duration histogram covers both. The transition freezes on overflow instead of wrapping a counter or making a cumulative bucket disagree with the count.

The [snapshot](prometheus/src/lib.rt) has a clause for every field copied from the recorder. Snapshot capture borrows the recorder immutably and returns a fixed set of owned numbers. Encoding can allocate after the caller has released the borrow. The compiler does not establish that our choice of names, media type, text or units matches the Prometheus specification. The independent parser and live scrape tests check those decisions.

The [correlation example](examples/correlation/src/main.rt) gives the occupied and empty slot cases separate contracts. In both cases the returned application status stays unchanged and the local metric transition is identical. It proves preservation of the supplied IDs, without asserting how the runtime obtained them or whether the peer can be trusted.

The recorder methods have no clock or transport dependency. Rattle's effect restriction still permits memory writes and atomics. The [machine code check](core/README.md#inspect-the-update-path) is specific to one compiler and binary. It cannot guarantee constant time, a scheduling bound or a particular throughput.

## Capture and delivery

The [queue](queue/src/lib.rt) proves bounded insertion into 32 slots, preservation of the existing prefix, a saturating loss count on a full queue, and transfer of the whole pending batch on drain. The example assigns a prepared ID at admission. No completion slot is reserved across an await. If a completed response has no ID, the example increments `rattle_export_skipped_total` directly. The queue’s own drop counter is a separate library property.

The [export worker](examples/server/src/publish.rt) uses a total, nonpanicking predicate with an effect limit. It returns true exactly when the queue has at least 32 entries and the supplied failure count is zero. The worker passes the last batch’s failure bound for one wait. It registers at most one waker when the bound is zero and the producer wakes it after releasing the queue lock. A 100 ms timer covers partial batches and a missed registration. Rattle checks the predicate. Timely scheduling, the wiring of the wakeup and receiver delivery remain runtime concerns. The [load tests](tests/LOAD.md) check observed outcomes, including deliberate queue pressure.

The root [Bazel module](MODULE.bazel) applies a [reader patch](patches/h2-reader-wake.patch) to the pinned HTTP/2 dependency. The server verdict includes the patched code. The mailbox methods retain the `Heads` and `Reads` relations and their totality and nonpanic obligations. No new axioms are needed. A separate root building these examples must carry the override to get the same behavior.

A second [HTTP/2 patch](patches/h2-new-streams.patch) exposes whether the connection can still take new streams. A true result from the mailbox check implies an active client, no processed GOAWAY and no recorded connection failure. The check is a snapshot. It reserves no stream and does not promise immediate capacity. The [worker](examples/server/src/publish.rt) checks a total, nonpanicking, effect-limited predicate. It returns true exactly for a count of 32, zero charged failures and a peer that is still available. The worker uses the predicate when retaining a connection and again before the next batch.

The predicate proof does not establish the timing of the two calls, driver cancellation or what the peer has persisted. A peer may close after the check. In that case the worker charges any unacknowledged delivery and never replays the batch. The [scripted peer](tests/peer.py) tests full and partial batches, idle cleanup after an unsampled request, EOF, GOAWAY, partial acceptance, a deadline and interruption on the second batch.

The relations describe stream state. They do not establish scheduler liveness or a CPU bound. The [reader test](tests/wakers/src/main.rt) polls both paths with counting wakers, replaces the waiting task and drops the connection. The [scripted peer](tests/waiting.py) checks delivery after two idle periods. Suppression of a redundant wake depends on `will_wake` recognizing the same task. A different executor may conservatively report a mismatch.

The [classifier](export/reply/src/lib.rt) proves how a signed rejection count maps to acceptance, a warning, partial acceptance or an invalid result. It takes the number offered as an input. The network adapter computes the offered count. The policy also proves timestamp admission and the arithmetic for the failure counter. For each batch the increment is the smaller of the batch size and the sum of invalid inputs and the three rejection counts. A failed RPC, oversized request or invalid response charges every valid completion for that signal. A warning with no rejected records counts as success.

Two rejections in different signals might refer to the same completion. OTLP does not identify the rejected items. The bound is conservative, and assumes one span, log and metric point per valid input. The mapping between those inputs and the three requests is tested at runtime. The example adds each increment to a machine-word diagnostic counter that can wrap.

The [mapping](export/src/capture.rt) now requires the span, log and point counts to stay equal at each append boundary. A valid sampled completion must grow the batch by one. Unsampled inputs, invalid statuses and impossible time intervals must leave it unchanged. The [loop invariant](export/proofs/Invariants.antt) bounds the count by the number of slots visited, so the invalid count can use exact subtraction. Field correspondence, ordering and serialized requests remain integration checks.

The queue and classifier have their own library checks. The [OTLP generator](otlp/README.md#recursive-attributes) checks nonpanic and wire-format contracts for recursive attributes. Operations that can traverse those attributes have no general termination guarantee. The tests use a 256 KiB encoded request limit and 64 KiB reply limit. They cannot establish a whole-process memory bound. There is no automatic retry, persistence, deduplication or graceful flush on exit.

## Service and job context

The generic [job adapter](scope/src/lib.rt) requires exactly the inner service’s acceptance of the original request. Its answer relation is the inner service’s answer relation. The runtime keeps the snapshot stable across polls and relates each returned value to the inner future. These contracts do not establish the relationship between two thread-local accesses. Tests cover inheritance, isolation and restoration. Treat the explicit service context as authoritative for any safety property.

The [child constructor](queue/src/lib.rt) preserves both trace halves and the sampling bit. It records the immediate parent and refuses a zero or repeated span ID. It cannot establish global uniqueness. The [HTTP tests](tests/contexts.py) exercise propagation while streams overlap, including a refill between admission and completion. The tests decode the actual log, span and exemplar. The HTTP header codec is tested against wire values. Its contracts do not specify the W3C grammar.

## Negative tests

The [mutation tests](core/tests/mutations.py) first check the unchanged package in an isolated copy. The default suite checks stream ownership, reply preservation, status and bucket boundaries, reset handling, overflow and effects. Use `--context` for child trace propagation and `--projection` for skipping a valid 503, admitting an invalid status, omitting a log or duplicating a point. The `--server` suite tries to return a reset as a success, count a completion as a reset, ignore a full queue, wake below capacity and accelerate after a failure. It also tests reuse of a partial batch, a failed batch or a closed session and refusal of a healthy full batch. Infrastructure, parse and unrelated type errors do not count.

## Runtime boundaries

- The wire fixtures still use `proved = False`. The server's local contracts leave scheduling, cancellation, transport and peer behavior to integration tests.
- A token is linear. A driver can still issue two tokens for the same stream. An application can edit the recorder's public fields. The integration must enforce a single owner and use the transition methods.
- The loopback server demonstrates bodyless application replies, streaming replies with trailers, peer cancellation, disconnects and asynchronous scrapes. The adapter holds a pending guard across suspension. It creates and consumes the linear recorder token inside the guard’s drop routine, so one guard per real stream remains a runtime obligation. Its resource limits rely on the pinned runtime and HTTP/2 implementation. A try-lock failure increments a separate machine-word diagnostic counter, which can wrap. This is a diagnostic example, without multi-worker snapshot aggregation or durability.
- A successful local send cannot establish peer receipt. The tests do not cover streaming RPC trailers or a deadline racing a reset. The recording example must not be used to infer those outcomes.
- Prometheus text samples are decimal. Prometheus stores floating point samples and may round large integers. The recorder uses integer arithmetic with explicit overflow semantics.
- The OTLP fixture uses synthetic IDs and timestamps. The live example accepts one version 00 parent from its loopback peer and uses nonblocking Linux random reads for local IDs. A startup Unix timestamp plus monotonic elapsed time supplies the end time, so subsequent wall-clock adjustments may cause drift. The live test verifies correlation after Collector ingestion, and uses a stalled TCP peer to exercise detail loss. These tests cannot establish downstream persistence or compatibility with compressed gRPC messages.

## Reproducing the checks

Follow the commands in the [README](README.md). The recorded runs used Bazel 9.3.1 with `--define checked=take`, matching [cached upstream artifacts](https://github.com/suryarajendhran/rattle-builds/releases/tag/rattle-3237c1496) and Rattle at `3237c1496bb7566637d2bacf51c67d8c984d4e56`. The upstream `checked.tar.gz` archive had SHA-256 `5e7eba556b6e8ea40790132df99c77328b25a58ea0beb02f2bbf1f9613d0f785`. The cache option trusts those artifacts in Rattle’s `build/checked`. The local library checks ran on the source. For an independent check, use the normal commands without the cache flag. The Rattle compiler used here had SHA-256 `f33002fbf311d44a0c1d4df229dbcbed5bdb06e401a992fb12f615fdc35747e0`.

Before broader use, test gRPC stream termination, trusted context parsing, compression, multi-worker aggregation and extended outages. Repeat the [paced comparison](tests/LOAD.md) across offered loads on an isolated host. Compare the application replies and measure allocations, wait time, CPU, memory, loss, throughput and tail latency under normal traffic and a stalled sink.
