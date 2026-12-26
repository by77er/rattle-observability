# OTLP export over HTTP/2

Use the [adapter](src/lib.rt) from a background worker with a configured gRPC channel. The caller owns the connection task, authentication, clock, pending batches and retry policy. A clone of the channel shares the connection. The adapter adds no workers and holds no global registry.

## Export a drained batch

Move a [batch](../queue/README.md) out of the recorder before building the requests. The [builder](src/capture.rt) visits at most 32 slots in capture order. A valid completion appends one server span, one log record and one duration point to their respective signals. Each request contains one resource and one scope. All points belong to one gauge. Invalid entries contribute to none of the signals.

```rattle
let total = batch.len();
let projection = Requests::from_batch(&batch);
let Some(requests) = projection.requests else {
    return total;
};
let exporter = Exporter::new(channel, Duration::from_millis(500));
let report = exporter.send(&requests).await;
report.failure_bound(total, projection.invalid)
```

This example returns an upper bound on completions missing an acknowledgment. The [server worker](../examples/server/src/publish.rt) builds the projection before opening a socket. Empty and entirely invalid batches make no calls. Each remaining batch uses one connection, one trace request, one logs request and one metrics request. A failed RPC does not suppress later attempts. The worker keeps a successful connection available until an empty tick. A nonzero failure bound retires it, including after partial acceptance. Before sending the next batch the worker checks whether the HTTP/2 driver has observed a close. It can connect afresh at that point. A close racing a call can still cost a batch, since even a failed call may have reached the receiver. No batch is replayed.

For an individual response, `Requests::from_completion` runs the same validation and builds the same three requests. Call `Exporter::send` to get a `Report` with independent `trace`, `logs` and `metrics` outcomes. The individual RPC methods remain available.

- The builder rejects unsampled input, a span that names itself as parent, zero trace or span IDs, statuses outside 100 through 599 and durations that would overflow the nanosecond conversion or yield a start at or before the Unix epoch. The end time is supplied by the caller. The span start uses the elapsed time measured on a monotonic clock.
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

### What failed means

OTLP reports counts without identifying the rejected records. Three rejections across different signals could describe one missing completion or three. The worker accumulates a conservative upper bound per batch in `rattle_export_failed_total`.

- Count each locally invalid entry once. Charge a warning or full success zero.
- For a partial success, charge that signal's rejected count. A malformed reply, oversized request or failed RPC leaves the whole valid portion of that signal unconfirmed.
- Sum the charges, including local invalid entries, and cap at the original batch size. A connection failure charges the original batch size. No item is replayed.

For example, if one of five entries is invalid, the worker sends four spans, four records and four points. If the peer rejects one span and two points, the upper bound is four. Some rejected items could refer to the same completion. The counter cannot measure unique losses. Samples skipped before admission are counted separately.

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

The [policy library](reply/src/lib.rt) has a separate total, effect-limited proof build. Its contracts cover signed count bounds, warnings, exact partial counts, timestamp validity and the capped sum of charges without arithmetic overflow. They take the counts as inputs. The application must provide the correct totals and the transport must extract the correct fields.

The [executable checks](tests/src/main.rt) cover empty, invalid, mixed and full batches, extreme counts, impossible intervals, ordering, field mapping and refusal of oversized requests. The [fault peer](../tests/peer.py) checks partial success, invalid counts and continuation after a failed RPC. The [live test](../tests/live.py) forwards a multi-record batch to a real Collector and independently decodes each signal. The [CLI test](../tests/collector.py) checks the synthetic one-call fixture.

The [server proof build](../VERIFICATION.md#server-proof-build) checks the exporter, its count and admission contracts and the generated bindings. See [recursive attributes](../otlp/README.md#recursive-attributes) for the termination boundary. Run `bazel build //export:rattle_export //export/transport:export_transport` to check the two experimental targets separately. They are marked `manual`.

This workspace pins the development dependencies in [MODULE.bazel](../MODULE.bazel). A different Bazel root using the adapter must also supply the gRPC, service, transport and schema dependencies. The loopback examples provide no TLS, authentication, durable storage or remote delivery guarantee.
