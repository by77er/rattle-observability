# rattle-observability

Record HTTP streams in Rattle, serve Prometheus metrics over HTTP/2 and optionally export correlated logs, spans and sampled durations to an OpenTelemetry Collector. The application decides its response. Its stream owner records the outcome. A scraper formats a copy of the counts without holding up the recorder.

**This is an independent research project for Linux x86-64.** It has no affiliation with Anthropic. Rattle is a research preview. The [verification notes](VERIFICATION.md) describe which contracts have been checked and where testing takes over. The server is for local experiments. It has no authentication or built-in TLS.

## Record a completion

```rattle
use rattle_observability::{Responses, Stream};
use rattle_prometheus::Snapshot;

let mut counts = Responses::new();
let stream = Stream::begin();
let status = counts.finish(stream, 503, 35_000);
let snapshot = Snapshot::capture(&counts);
let bytes = snapshot.encode();
```

The status stays 503. The histogram counts a 35 ms observation. For a reset, consume the token with `counts.reset(stream, elapsed_us)` instead. In a driver with a linear stream owner, keep the token with the stream until termination. The example server uses a drop guard and creates the token when that guard settles. The [recorder guide](core/README.md) describes the ownership and overflow rules.

The [correlation example](examples/correlation/README.md) uses one slot to hold a sampled completion. It derives a log and span from the same typed context. If the slot is busy, both details are skipped and a loss counter advances. The completion still reaches the recorder. That example uses synthetic IDs. The [HTTP/2 server](examples/server/src/main.rt) can export real outcomes through the [OTLP adapter](export/README.md).

## Carry context through a call

The [job context guide](trace/README.md) shows how to bind a typed request context to a service call. A writer started with ordinary `spawn` inherits the request's active span. A nested operation can explicitly start a child span. The HTTP/2 example bypasses context creation for scrapes, disabled collection and local-only metrics.

## Build and try it

Use Bazel 9.3.1 and a built [Rattle checkout](https://github.com/anthropics/rattle/tree/3237c1496bb7566637d2bacf51c67d8c984d4e56) at `../ext/rattle/rattle`, with its compiler at `build/rattle`. For a different location, put `common --override_module=rattle=/absolute/path/to/rattle/rattle` in `user.bazelrc`. The [module](MODULE.bazel) pins the 0.2.0 releases of [rattle-async](https://github.com/by77er/rattle-async/releases/tag/v0.2.0) and [rattle-service](https://github.com/by77er/rattle-service/releases/tag/v0.2.0) for job propagation. Applications that only import the recorder do not need them.

```sh
bazel build //core:rattle_observability //prometheus:rattle_prometheus
bazel build //queue:rattle_queue //export/reply:otlp_reply
bazel run //core/tests
bazel run //examples/correlation
bazel build --define checked=off //examples/server:server
bazel run //examples/server -- 9464
```

The server builds with `proved = True`. The explicit `checked=off` rechecks Rattle's libraries from source. The [verification notes](VERIFICATION.md#server-proof-build) describe the successful build with the pinned upstream library cache and the scope of the verdict.

Use an HTTP/2 client with prior knowledge of cleartext HTTP/2. In another terminal, issue two requests and a scrape.

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:9464/
curl --http2-prior-knowledge -i http://127.0.0.1:9464/fail
curl --http2-prior-knowledge http://127.0.0.1:9464/metrics
```

The first request returns 204 and the second returns 503. The scrape should show two responses and one server error. Repeat the scrape to see the same totals. Pass `9464 --disabled` to the server to run the same routes without collecting observations.

## Follow a request into the Collector

The server exports only when you name a loopback OTLP/gRPC receiver. With a Collector listening on port 4317 and pipelines for all three signals, run the following in place of the server above.

```sh
bazel run //examples/server -- 9464 --collector 4317
```

Then use a separate terminal.

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:9464/stream
curl --http2-prior-knowledge -i http://127.0.0.1:9464/fail
curl --http2-prior-knowledge http://127.0.0.1:9464/metrics
```

For each admitted HTTP completion, look for a server span, an `http.response.completed` log and an exemplar on the `rattle.http.sampled.duration` gauge. All three share the same trace and span IDs. The gauge uses microseconds. The local histogram remains in seconds. A scrape does not count or export itself. Resets contribute to local counts and duration only.

The [worker](examples/server/src/publish.rt) prepares random IDs outside request handling. Each admitted stream takes one at entry. The loopback example continues a valid version 00 `traceparent` with a new local span ID or starts a root. It honors the sampling bit. The server accepts a fixed set of route names and groups unmatched paths under `other`. Only numeric IDs and a sampling decision cross the trace boundary. Raw header text, user input and URLs stay out of the records.

When enabled, the server attempts to capture every sampled completion. The exporter checks its [32-entry queue](queue/README.md) on a 100 ms timer. Filling the queue can wake it early. After a batch reports a failure, it waits for the next timer even if the queue is full. It holds at most one additional drained batch. Consecutive full batches can share a successful loopback connection. Partial batches use a fresh connection. The worker releases a retained session on the next empty timer tick, after a charged failure, or when the connection stops accepting requests. A new connection has a 500 ms timeout. The worker sends up to 32 completions in three unary RPCs, one per signal, with a one-second deadline per call. It asks TCP to send small frames promptly on both application and export sockets. It never waits for a network reply inside the application handler. It neither retries nor persists records. A stalled peer can occupy the worker through several deadlines. Terminating the process can discard pending records.

## What the numbers mean

| Series | Meaning |
|---|---|
| `rattle_http_responses_total` | Locally completed HTTP responses of any status. |
| `rattle_http_server_errors_total` | Completed responses with status 500 through 599. |
| `rattle_http_resets_total` | Observations ending in a reset before local completion. |
| `rattle_http_duration_seconds` | Time to completion or reset. Cumulative upper bounds are 1 ms, 10 ms, 100 ms, 1 s and infinity. The sum is printed to six decimal places. |
| `rattle_http_recorder_full` | Set to one when adding a duration or count would overflow. All counts then freeze together. |
| `rattle_http_missed_total` | Observations skipped on clock failure or recorder contention. |
| `rattle_export_skipped_total` | Completed responses lost before export, including when no detail slot or ID is available. Intentional sampling exclusions are separate. |
| `rattle_export_settled_total` | Captured completions whose export attempts finished, including failures. |
| `rattle_export_deadlines_total` | Signal RPCs that returned gRPC `DEADLINE_EXCEEDED`. |
| `rattle_export_failed_total` | Upper bound on captured completions missing an acknowledgment for at least one signal. OTLP reports rejection counts without item identities. |

A deadline can expire after the Collector stores the payload. A single late acknowledgment for a batch of 28 increments the deadline counter by one and the failure bound by 28. The failure bound alone cannot tell how many records were lost. See [delivery checks](tests/LOAD.md).

The endpoint serves Prometheus text 0.0.4. There are no request-derived label values. The example listens on loopback, limits concurrent connections to 16 and uses a single runtime worker. A failed attempt to borrow the recorder skips the observation or returns 503 on a scrape. The HTTP/2 driver keeps accepting while a separate task writes the immutable response. The driver has idle and stalled-writer deadlines.

The example starts timing at routing. Bodyless replies end at the final headers. The `/stream` route writes two chunks followed by trailers. A pending guard moves into the writer task and records a reset if the writer fails or the task is dropped. Completion means the local library accepted the final frame. It cannot establish peer receipt or gRPC success.

## Check the integration

Use Python 3.11 or later and a virtual environment. Put OpenSSL, Prometheus and promtool on PATH. The integration suite uses Prometheus 3.5.0 and the core OpenTelemetry Collector 0.167.0 (`otelcol`). Test processes bind only to loopback and stop on completion.

```sh
python3 -m pip install -r tests/requirements.txt
bazel build //tests/fixture //examples/server //examples/export //tests/otlp:otlp_fixture
bazel run //queue/tests
bazel build //scope:job_scope //trace:rattle_trace
bazel run //trace/tests
bazel run //export/tests
bazel run //tests/wakers:wakers
python3 tests/check.py
python3 tests/lifecycle.py
python3 tests/contexts.py
python3 tests/prometheus.py
python3 tests/wire.py
python3 tests/peer.py
python3 tests/waiting.py
python3 tests/collector.py
python3 tests/live.py
python3 core/tests/mutations.py
python3 core/tests/mutations.py --context
python3 core/tests/mutations.py --server
python3 core/tests/mutations.py --projection
```

- [HTTP/2 tests](tests/check.py) compare exact application replies with collection enabled and disabled. They also check snapshot isolation, histogram boundaries, an HTTP/2 stream with no receive credit, a canceled scrape and a fresh connection. The fixture is parsed by promtool.
- [Prometheus integration](tests/prometheus.py) starts disposable loopback processes. A temporary TLS relay negotiates only `h2` and passes the bytes unchanged to Rattle. The test checks actual samples through the Prometheus query API. No permanent certificates, configuration or data directory are needed.
- [Streaming checks](tests/lifecycle.py) hold streams open, finish them out of order, reset one and disconnect another.
- [Scripted peer tests](tests/peer.py) exercise partial success, warnings, malformed counts, remote errors, an oversized reply, missing status and a stalled RPC on a shared HTTP/2 connection. They check connection selection for full and partial batches, graceful shutdown, idle release, and accounting without replay when a reused connection fails.
- The [reader test](tests/wakers/src/main.rt) counts notifications when a task polls twice, changes or loses its connection. The [idle CPU test](tests/waiting.py) pauses an export before response headers and partway through a body, then checks all three signals.
- [Collector checks](tests/collector.py) decode a known fixture after ingestion. The [live test](tests/live.py) checks recovery after a dropped connection, correlation across a four-event batch, privacy, timestamps and queue pressure against an unresponsive sink.
- [Mutation tests](core/tests/mutations.py) require each deliberate defect to fail with its expected diagnostic.

The optional [OTLP wire fixture](otlp/README.md) generates bindings for all three services and checks the encoded messages with an independent Python decoder. It runs separately from the HTTP/2 example.

For a local timing check run `python3 tests/overhead.py results.jsonl` with a new output filename. Add `--read` to regenerate the summary. The test alternates collection on and off with 1, 16 and 64 outstanding requests per group. By default, the client writes each request separately. Use `--group-write` with a second filename to measure a single client write per group. The timing includes Python client time and does not enable export. Keep the raw results and use a quiet host.

For a head-to-head HTTP/2 comparison, [run the benchmark](tests/LOAD.md#http2-comparison) against the verified baseline and Go with Prometheus. The [results](tests/bench/RESULTS.md) include throughput, client latency, CPU and delivery under queue pressure.

For a paced experiment run `python3 tests/load.py load.jsonl` on Linux with `otelcol` on PATH. This compares disabled recording, local recording, live export and a stalled receiver. Add `--reference /path/to/earlier/server` to include a second exporter and `--width 16` to increase offered traffic from 160 to 640 requests per second. See the [measurement notes](tests/LOAD.md) before interpreting results.

The [transport measurements](tests/bench/TRANSPORT.md) examine why waiting for a Collector could occupy an entire CPU and whether keeping a connection across batches helps. The [follow-up experiments](tests/bench/LATENCY.md) split slow responses into client and transport stages and test reuse between full batches under sustained load. The optional [kernel timing check](tests/timestamps.py) exercises all four stages independently.

## Versioning

Releases follow [semantic versioning](https://semver.org/). The version in [MODULE.bazel](MODULE.bazel) matches the Git tag and GitHub release, starting with `v0.1.0`. While the major version is zero, a minor release can break compatibility. Patch releases are for compatible fixes.

The public API covers the following Bazel labels, their public Rattle items and the contracts on those items.

| Label | Purpose |
|---|---|
| `@rattle_observability//core:rattle_observability` | Record completions and resets. |
| `@rattle_observability//prometheus:rattle_prometheus` | Capture and encode a Prometheus snapshot. |
| `@rattle_observability//queue:rattle_queue` | Buffer a bounded batch of sampled completions. |

Requiring more of a caller or promising less in a contract breaks compatibility. Version 0.2.0 adds parent and sampling fields to `rattle_queue::Context`. Use `Context::new` for a local root and `Context::remote` for a validated incoming parent. See the [queue guide](queue/README.md) for child spans. The experimental job adapter, HTTP trace support, OTLP adapter, generated bindings, example server, tests and tools may change in any release.

## License and sources

Rattle Observability is licensed under the [Apache License, Version 2.0](LICENSE).

See [verification boundaries](VERIFICATION.md) for the distinction between local proofs and integration tests. The [clock](examples/server/src/socket.rt) and [socket](export/transport/src/lib.rt) adapters are adapted from [rattle-h2](https://github.com/by77er/rattle-h2/blob/561d71ad7a6db7a5c953bd5c53648fc65e52a685/examples/hello/src/main.rt) under its [Apache 2.0 license](examples/server/licenses/rattle-h2.txt).
