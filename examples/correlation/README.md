# Correlating a sampled response

Run `bazel run //examples/correlation` from the repository root. The example exits silently if every assertion passes.

The stream owner counts a 503 and a 204 while the consumer is busy. A single slot holds the first completion. The second detail pair is lost, but both responses reach the metrics recorder. On drain, one completion yields a response log and a server span. The last checks reuse the slot and exercise a saturated loss counter.

`Slot::finish` promises the original HTTP status and the same recorder transition as `Responses::finish`. Its contract covers both empty and occupied slots. `correlate` preserves the supplied context and status in both records and the duration in the span. Both functions are total and use the core's effect limit. The assertions in `main` run at execution time.

Only nonzero trace and span IDs, HTTP status and elapsed microseconds cross the capture boundary. No request body, URL or header is accepted. The fixture supplies synthetic IDs. The caller owns sampling and association of a validated context with the right stream. The example does no header parsing, ID generation, encoding or export.
