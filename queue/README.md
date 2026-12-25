# A batch of sampled HTTP completions

Use one `Queue` per stream owner. Record the HTTP outcome in the [response recorder](../core/README.md) independently of sampling. For a sampled response, push one `Completion` from which a consumer can construct both a log record and a span. The queue accepts a fixed route, a status, two time measurements and a context. No field accepts a URL, header, payload or arbitrary label text.

```rattle
use rattle_queue::{Completion, Context, Queue, Route};

let mut queue = Queue::new();
if let Some(context) = Context::new(12, 34, 56) {
    queue.push(Completion {
        context,
        route: Route::Root,
        status: 503,
        elapsed_us: 35_000,
        end_unix_nano: 1_700_000_000_035_000_000,
    });
}
let batch = queue.drain();
```

The caller supplies a duration from a monotonic clock in microseconds and an end time from a Unix clock in nanoseconds. The two trace halves are the high and low 64 bits of the trace ID. `Context::new` rejects a zero trace ID or zero span ID. A local root has no parent and starts sampled. `Context::remote` accepts a sampling decision. `parent.child(id)` requires a fresh local span ID and returns `None` if it is zero or equals the parent’s. The resulting context has the same trace ID and sampling decision, with the original span as its parent. The caller is responsible for global uniqueness and associating the context with the correct request.

## Pressure and ownership

- The queue holds 32 inline slots. `push` returns true on admission. When full, it returns false, preserves every pending record and increments `dropped` up to `u64::MAX`. Treat this field as a cumulative count of lost pairs. Direct assignment bypasses that accounting.
- `drain` transfers all pending entries to an owned `Batch`, empties the queue and leaves `dropped` unchanged. Read the batch in capture order with `batch.get(index)` for indices starting at zero and below `batch.len()`. Outside that range the result is `None`.
- Drain only when a consumer has room for another batch. Bound the number of outstanding batches separately. A stalled consumer can then leave the owner's queue full while subsequent samples are counted as lost. Drain implies no delivery guarantee.
- Each `push` updates one slot or just the loss counter. A drain replaces the entire fixed array. Neither operation waits for the exporter. The queue performs no I/O or serialization.

## Verification

The [library](src/lib.rt) uses `#![total]` and a `no_effects` limit on every method. The contract for a successful push equates the new occupied prefix to the old prefix followed by exactly one event. The [proof](proofs/Lib.antt) uses Rattle's `written_next` lemma. Starting from an empty queue, the append, refusal and drain contracts describe the order of all admitted records. The effect limit permits writes and atomics. It gives no timing guarantee.

From the repository root run

```sh
bazel build //queue:rattle_queue
bazel run //queue/tests
```

The [executable assertions](tests/src/main.rt) exercise both nonzero trace halves, invalid IDs, full and partial drains, out-of-range reads, reuse while a consumer holds a prior batch, and saturation of the loss counter. The executable uses Rattle's Rust dialect for checked assertions. The library uses plain Rattle.
