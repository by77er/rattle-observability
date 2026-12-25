# Job context in a service stack

A stream can suspend while another stream on the same connection completes. Give each call its own context before invoking the handler. Use the task's active value to correlate events while it runs.

```rattle
let service = Stack {
    outer: ContextLayer { provider: Incoming },
    inner: JobLayer,
}.layer(Dispatch { handle: handle.clone() });

let _ = service.call(exchange).await;
```

This is the [HTTP/2 example](../examples/server/src/main.rt). Its [provider](../examples/server/src/trace.rt) prepares a `Trace` from the request and a locally supplied ID. The generic [JobLayer](../scope/src/lib.rt) gives the original request to the handler. It installs the value while the handler makes its future and at every poll of that future. Work started synchronously by `call` inherits it too.

## Which layer to use

| Need | API |
|---|---|
| The context is part of the handler's precondition | Use `rattle_service::WithContext<Request, C>`. A provider's `provides` relation connects the request to the supplied value. |
| A typed layer needs context, the leaf handler doesn't | Place `WithoutContextLayer` inside the typed layer. It keeps the context alive with the call. |
| Existing code and its tasks should see a scoped value | Use `JobLayer` inside `ContextLayer`. The value must implement `Any + Copy + Send + Sync`. |
| A log needs correlation at capture time | Read `Trace::current()`. It returns an optional `rattle_queue::Context`. Capture the IDs before handing off a log to another worker. |
| A child is a continuation | Use ordinary `handle.spawn(future)`. The child inherits the same span even when its parent finishes first. |
| A child is a distinct operation | Use `parent.child(fresh_span_id)` and scope the new value. Closing a child span remains the responsibility of its owner. |
| Work should be independent | Run the spawn inside `context::detached(async { ... })`. Wrapping only the child future masks the value during polling but still lets the task capture a reference at spawn. |

There is one active typed value. A nested scope hides the outer value, even when the types differ. Restore happens on return from each poll. A destructor can run outside the scope. A cancellation guard that needs an ID in its destructor must own that ID. Keep authorization and correctness decisions in the explicit, typed service contract.

## HTTP propagation

The loopback example trusts its peer's sampling decision. It accepts one lowercase version 00 `traceparent` with a nonzero trace ID and a nonzero parent span ID. It creates a local span in that trace. Absent, duplicate, malformed and unsupported headers start a fresh local root. An ID equal to the parent's is refused. Unsampled requests retain a propagatable context and contribute to aggregate metrics. They produce no response log, span or exemplar.

For an outbound call to a trusted peer, run the client operation in its own span if applicable, then use `rattle_trace::outgoing(fields)` before `Requests::send` or `send_empty`. The helper takes lower-case HTTP/2 fields, removes earlier `traceparent`, `tracestate` and `baggage` fields and inserts one canonical parent if the job has one. It forwards only the IDs and sampling bit. Do not propagate blindly across trust boundaries. Export calls use a separate, detached worker.

The ID pool and completion queue each have 32 positions. Admission consumes an ID without reserving a queue slot across a suspension. Completion offers a single event to the current batch. A worker refills IDs independently of the number of completions, so a canceled request cannot permanently exhaust the pool. If IDs run out, a request can proceed without correlation. An unavailable ID or a full queue costs a detail record. A reset contributes only to the local histogram and reset counter.

## Verification

The [queue](../queue/src/lib.rt) proves nonzero IDs and the parent, trace and sampling relationships for a child. The [adapter](../scope/src/lib.rt) preserves the inner service's request requirements and result guarantee. The runtime checks that polling retains the snapshot and gives the wrapped future's result. TLS lookup, actual spawn inheritance, random ID uniqueness, socket delivery and correct header encoding need separate evidence. The [adapter test](tests/src/main.rt) checks eager spawn, suspension, detachment, header replacement and re-extraction. The [network test](../tests/contexts.py) exercises live multiplexing, reset, invalid headers, sampling and correlation after export.
