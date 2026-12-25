# rattle-observability

A local recorder for HTTP response streams, a Prometheus text encoder and a loopback HTTP/2 example. The application decides its response. Its stream owner records the outcome. A scraper formats a copy of the counts without holding up the recorder.

This is a research prototype for Rattle on Linux x86-64. The server is for local experiments. It has no authentication or built-in TLS.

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

The status stays 503. The histogram counts a 35 ms observation. For a reset, consume the token with `counts.reset(stream, elapsed_us)` instead. A real driver creates a token when accepting a stream and keeps it with that stream until termination. The [recorder guide](core/README.md) describes the ownership and overflow rules.

The [correlation example](examples/correlation/README.md) uses one slot to hold a sampled completion. It derives a log and span from the same typed context. If the slot is busy, both details are skipped and a loss counter advances. The completion still reaches the recorder. The example uses synthetic IDs. It does not yet propagate W3C headers or export OTLP.

## Build and try it

Use Bazel 9.3.1 and a built [Rattle checkout](https://github.com/anthropics/rattle/tree/3237c1496bb7566637d2bacf51c67d8c984d4e56) at `../ext/rattle/rattle`, with its compiler at `build/rattle`. For a different location, put `common --override_module=rattle=/absolute/path/to/rattle/rattle` in `user.bazelrc`. The [module](MODULE.bazel) pins the example's transport dependencies. Applications that only import the recorder do not need them.

```sh
bazel build //core:rattle_observability //prometheus:rattle_prometheus
bazel run //core/tests
bazel run //examples/correlation
bazel run //examples/server -- 9464
```

Use an HTTP/2 client with prior knowledge of cleartext HTTP/2. In another terminal, issue two requests and a scrape.

```sh
curl --http2-prior-knowledge -i http://127.0.0.1:9464/
curl --http2-prior-knowledge -i http://127.0.0.1:9464/fail
curl --http2-prior-knowledge http://127.0.0.1:9464/metrics
```

The first request returns 204 and the second returns 503. The scrape should show two responses and one server error. Repeat the scrape to see the same totals. Pass `9464 --disabled` to the server to run the same routes without collecting observations.

## What the numbers mean

| Series | Meaning |
|---|---|
| `rattle_http_responses_total` | Locally completed HTTP responses of any status. |
| `rattle_http_server_errors_total` | Completed responses with status 500 through 599. |
| `rattle_http_resets_total` | Observations ending in a reset before local completion. |
| `rattle_http_duration_seconds` | Time to completion or reset. Cumulative upper bounds are 1 ms, 10 ms, 100 ms, 1 s and infinity. The sum is printed to six decimal places. |
| `rattle_http_recorder_full` | Set to one when adding a duration or count would overflow. All counts then freeze together. |
| `rattle_http_missed_total` | Example only. Observations skipped when the recorder was already in use. |

The endpoint serves Prometheus text 0.0.4. There are no request-derived label values. The example listens on loopback, limits concurrent connections to 16 and uses a single runtime worker. A failed attempt to borrow the recorder skips the observation or returns 503 on a scrape. The HTTP/2 driver keeps accepting while a separate task writes the immutable response. The driver has idle and stalled-writer deadlines.

Application responses in this example have no body. Measurement starts at routing and ends when the HTTP/2 library accepts or rejects the final headers. The driver creates and consumes the token together for that synchronous operation. It cannot infer receipt by the client. A streaming adapter must retain the token through the body, trailers, cancellation and connection teardown. In particular HTTP 200 alone cannot establish gRPC success.

## Check the integration

Use Python 3.11 or later and a virtual environment. Put OpenSSL, Prometheus and promtool on PATH. The tests were developed against Prometheus 3.5.0.

```sh
python3 -m pip install -r tests/requirements.txt
bazel build //tests/fixture //examples/server
python3 tests/check.py
python3 tests/prometheus.py
python3 core/tests/mutations.py
```

- [HTTP/2 tests](tests/check.py) compare exact application replies with collection enabled and disabled. They also check snapshot isolation, histogram boundaries, an HTTP/2 stream with no receive credit, a canceled scrape and a fresh connection. The fixture is parsed by promtool.
- [Prometheus integration](tests/prometheus.py) starts disposable loopback processes. A temporary TLS relay negotiates only `h2` and passes the bytes unchanged to Rattle. The test checks actual samples through the Prometheus query API. No permanent certificates, configuration or data directory are needed.
- [Mutation tests](core/tests/mutations.py) require each deliberate defect to fail with its expected diagnostic.

The optional [OTLP wire fixture](otlp/README.md) generates bindings for all three services and checks the encoded messages with an independent Python decoder. It runs separately from the HTTP/2 example.

See [verification boundaries](VERIFICATION.md) for the distinction between local proofs and integration tests. The [TCP and clock adapters](examples/server/src/socket.rt) are adapted from [rattle-h2](https://github.com/by77er/rattle-h2/blob/561d71ad7a6db7a5c953bd5c53648fc65e52a685/examples/hello/src/main.rt) under its [Apache 2.0 license](examples/server/licenses/rattle-h2.txt).
