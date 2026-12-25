# OTLP export over HTTP/2

Use the [adapter](src/lib.rt) from a background worker with a configured gRPC channel. The caller owns the connection task, authentication, clock, pending batches and retry policy. A clone of the channel shares the connection. The adapter adds no workers and holds no global registry.

## Export a sampled response

After taking a [batch](../queue/README.md) from the owner, pass one `Completion` to [the builder](src/capture.rt). It returns three generated OTLP requests. Allocate and encode them outside the stream owner's critical section.

```rattle
let exporter = Exporter::new(channel, Duration::from_millis(500));
if let Some(requests) = Requests::from_completion(&event) {
    let trace = exporter.trace(&requests.trace).await;
    let logs = exporter.logs(&requests.logs).await;
    let metrics = exporter.metrics(&requests.metrics).await;
}
```

The example above names each result to show where the worker decides what to do. The [server worker](../examples/server/src/publish.rt) demonstrates one policy. Failure of an individual RPC does not prevent an attempt to send the other signals.

- The builder rejects zero trace or span IDs, statuses outside 100 through 599 and durations that would overflow the nanosecond conversion or yield a start at or before the Unix epoch. The end time is supplied by the caller. The span start uses the elapsed time measured on a monotonic clock.
- The resource carries `service.name = rattle-observability`. The server span, completion log and gauge share `http.route` and `http.response.status_code`. The route can only be `/`, `/fail`, `/stream` or `other`. The event contains no request body, raw URL, header or error text.
- A 5xx sets span status to ERROR and log severity to ERROR. Other statuses leave span status unset and use INFO. The span, log and exemplar reference the same big-endian IDs.
- `rattle.http.sampled.duration` is a gauge in microseconds. Each sample has one equal-valued exemplar. The local Prometheus histogram measures the full eligible population, including completions for which the detail queue was full. A sampled gauge cannot reconstruct that distribution.

## Limits and outcomes

A unary call sends one uncompressed protobuf message. Before starting the call the adapter checks its encoded length against 256 KiB. Each response message is limited to 64 KiB by `Channel::with_most`. These are protobuf limits. The gRPC prefix, HTTP/2 frames and headers, connection buffers, request construction and deadlines for opening a socket are separate. In particular, a length check cannot bound memory already used to construct a request.

`Client::with_time` supplies a deadline for each RPC. The clock must actually wake the task. Three sequential RPCs have three separate deadlines. The adapter neither retries nor reconnects. A lost acknowledgment leaves delivery uncertain.

| Outcome | Interpretation |
|---|---|
| `Answer(Reply::Accepted)` | Full success or an empty partial-success field. |
| `Answer(Reply::Warning)` | No rejection, with diagnostic text. The adapter omits the text. |
| `Answer(Reply::Partial(n))` | The peer rejected exactly n items. Do not retry the request. |
| `Answer(Reply::Invalid)` | The peer reported a negative count or more items than offered. |
| `Grpc(code)` | The gRPC layer returned a failure. The code alone does not resolve ambiguous delivery. |
| `TooLarge` | The local request budget was exceeded. No RPC was started. |

The count is in spans, log records or data points, including every resource and scope. A histogram with several buckets is still a single point. The [reply classifier](reply/src/lib.rt) checks the signed peer count before converting it to an unsigned number.

## Exercise one session

Start a local Collector with an unencrypted OTLP/gRPC receiver. From the repository root run

```sh
bazel build //export/reply:otlp_reply //examples/export //export/tests
bazel-bin/export/tests/tests
bazel-bin/examples/export/export 4317 3000
```

The [CLI](../examples/export/src/main.rt) accepts a loopback port and an optional timeout of 1 through 60,000 milliseconds, default 3,000. It applies the same budget separately to connect and to each call. It sends the three [wire fixtures](../otlp/README.md) on one connection. A successful run prints

```text
trace ok
logs ok
metrics ok
```

The other possible statuses are `warning`, `partial N`, `invalid`, `grpc N` and `too_large`. A connection failure reports gRPC 14 for each unsent signal, or 4 on timeout. Exit status is 0 for success including warnings, 1 for any failed or partially accepted signal and 2 for invalid arguments. The CLI prints no remote diagnostic text.

## Verification scope

The total [reply classifier](reply/src/lib.rt) has its own verified library target. Its contracts cover signed bounds, zero counts, warnings and exact partial counts. The [executable checks](tests/src/main.rt) also exercise extreme counts, impossible intervals, field mapping and local oversize refusal for all three signals. The [fault peer](../tests/peer.py) and [Collector test](../tests/collector.py) exercise the real protocol.

The generated bindings, request mapping, channel, runtime and example binaries here were exercised through unproved builds. The classifier proof does not cover the transport or the complete process. The experimental transport targets are marked `manual` so they can be selected explicitly. This workspace pins the development dependencies in [MODULE.bazel](../MODULE.bazel). A different Bazel root using the adapter must also supply the gRPC, service, transport and schema dependencies. The loopback examples provide no TLS, authentication, durable storage or remote delivery guarantee.
