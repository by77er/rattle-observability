# Measuring the example server

Use Linux, the [integration prerequisites](../README.md#check-the-integration) and a built server. Run from the repository root on a quiet machine. Use a new output path for each experiment.

```sh
python3 tests/load.py run.jsonl
python3 tests/load.py run.jsonl --read
```

The experiment starts a fresh server for each trial. It runs with collection disabled, local metrics only, a real loopback Collector and a loopback listener that accepts no application data. To compare export implementations, pass `--reference /absolute/path/to/server` during collection. This adds the supplied executable as a fifth mode using a real Collector. Use the same toolchain, routes, queue size and socket settings for both builds.

The four modes run in four balanced orders. With five modes there are ten orders, including reversals. Each mode appears equally often at each position. Each ordered pair of distinct modes is adjacent equally often. The JSON lines preserve the order and the hash of each executable.

## Paced traffic and delivery checks

Each trial establishes one HTTP/2 connection with a scrape. The client then offers four requests every 25 ms for 50 groups, or 160 requests per second. Add `--width 16` to offer 640 requests per second for the same 50 groups. Each new log records its schedule. Older files default to groups of four. It writes each group together and requests a quick TCP acknowledgment after each read. When stream credit runs out, it waits and keeps the original schedule. Every application reply must be an empty 204. The final scrape must agree with the expected count and show no resets or missed observations.

For a healthy Collector, the test waits for the three output files and for the exporter to settle every captured completion. An older reference binary without a settlement counter can only be checked at the receiver. After shutdown the test decodes all three output files. It checks that every admitted event has a distinct trace and span pair and that the sets of pairs agree across signals. It counts length-prefixed protobuf records, one per signal request in this Collector configuration. A stalled listener must cause both skipped detail and a reported failure. Unfinished batches can still be pending when the trial ends.

## Reading the measurements

- `latency_ns` measures each response from the start of group construction through client decoding. It includes client and network costs. Requests are in issue order.
- `lag_ns` measures each group's delay from its scheduled release. To include waiting, add the corresponding group delay to each request. The reported lag p99 is the largest of 50 delays. The response p99 uses the nearest rank, the 198th of 200 sorted samples or the 792nd of 800.
- `cpu_ticks` covers user and system time of the server during the request interval, excluding any later drain. Divide by `ticks_per_second`. Short runs can round to zero. `peak_kib` is the process high water mark at the end of traffic.
- `settled` counts captured completions whose export attempts finished. `deadlines` counts signal RPCs with gRPC status 4. These fields are available from 0.2.0 onward.
- `skipped` counts details omitted before export. `failed` is the upper bound reported so far. A stalled export may incur further failures. `batches` gives the number of items in each Collector record for healthy receivers.

Use the raw groups to assess scheduling noise. Two offered rates, loopback networking and short trials cannot establish saturation throughput, production overhead or a tail-latency guarantee.

## Late acknowledgments

The Collector can write an OTLP message before the gRPC client reads the final status. To exercise this boundary, run `python3 tests/peer.py`. The peer reads a batch of 28 completions for each signal, then delays the metrics response by 650 ms or withholds it. The first case must succeed under the example server's one-second deadline. The second must record one expired RPC and a failure bound of 28. A following batch checks recovery and detects replay. The full-queue case also checks that the worker does not reconnect immediately after an earlier attempt fails.

The connection timeout remains 500 ms. Increasing the per-call deadline allows more time for the last status, but an unresponsive peer can occupy the only exporter for three sequential one-second waits. The queue stays bounded during this time and can skip detail. No application handler awaits an export.

## Export transport comparison

[sessions.py](sessions.py) compares two or more built servers with settlement counters. Use three distinct available guest CPUs. For an initial comparison with the server before the [reader change](bench/TRANSPORT.md), build a copy in a sibling worktree. As with the HTTP/2 comparison below, these commands use the pinned upstream cache.

```sh
out=$(mktemp -d)
git worktree add --detach ../obs-before-reader 251d3aa1bdd0665820da00d91a8e7dd24a8f533a
(cd ../obs-before-reader && bazel build --jobs=1 --define checked=take //examples/server:server &&
  cp bazel-bin/examples/server/server.verdict "$out/before")
bazel build --jobs=1 --define checked=take //examples/server:server
cp bazel-bin/examples/server/server.verdict "$out/after"
bazel run --define checked=take //tests/wakers:wakers
python3 tests/waiting.py --server "$out/after"
python3 tests/sessions.py "$out/export.jsonl" --cpus 5 3 4 --widths 16 4 --cycles 3 --groups 120 \
  --server main="$out/before" --server fixed="$out/after"
python3 tests/sessions.py "$out/export.jsonl" --read
```

Each cycle balances server order. Each block holds CPU assignments fixed across variants, then rotates the server, client and Collector roles. The Collector uses `GOMAXPROCS=1`. Add `--modes local export` to check local recording separately. To measure noise, give the same executable two distinct names. Raw rows record each binary's SHA-256. Keep all runs, including those with high scheduling delays.

- CPU and sink columns show median process CPU per offered request. They include the final scrapes and drain through observed settlement and file delivery. `traffic_cpu_ns` stops when the last HTTP response arrives. Sink CPU is zero in local mode.
- The p99 columns show medians of trial percentiles. Write includes request construction and flush. Post measures from that group's flush through response decoding, subtracting the corresponding write duration from each sample before computing the percentile. It includes client scheduling. Lag measures the delay in starting each group.
- Opens, trace batches and skipped details are totals. TCP counters cover the entire network namespace. Use a quiet namespace and compare opens with batch counts and local controls. CPU steal ticks from `/proc/stat` apply to each guest CPU, including unrelated tasks.
- Changes are medians of within-block percentage differences from the first named binary. Parentheses count pairs with a lower value. Replaying the log checks the schedule, CPU assignments, lengths and batch totals. The live run also checks HTTP responses, recorder diagnostics and the three sets of received identities.

## HTTP/2 comparison

[compare.py](compare.py) runs a closed-loop comparison of successful bodyless requests with [h2load](https://nghttp2.org/documentation/h2load.1.html). It uses the same Python environment as the integration tests. The optional [Go fixture](bench/go/main.go) uses unencrypted HTTP/2 in `net/http` with the official Prometheus client. Install nghttp2's h2load and the Go toolchain in [go.mod](bench/go/go.mod). Choose two distinct CPUs allowed by `os.sched_getaffinity(0)`.

Use a sibling worktree for the verified baseline. Run the commands below from the new checkout with the [pinned Rattle installation](../README.md#build-and-try-it). These commands require the [pinned upstream proof cache](../VERIFICATION.md#reproducing-the-checks) installed in Rattle’s `build/checked`. Each build trusts that cache and obtains a verdict for the server. To compare only Rattle builds, omit the Go build and the final `--server go=...` argument. Use a fresh output directory.

```sh
git worktree add --detach ../obs-baseline 75c73458b283e261292238794c15fae66151504e
out=$(mktemp -d)
(cd ../obs-baseline && bazel build --jobs=1 --define checked=take //examples/server:server &&
  cp bazel-bin/examples/server/server.verdict "$out/baseline")
bazel build --jobs=1 --define checked=take //examples/server:server
cmp bazel-bin/examples/server/server bazel-bin/examples/server/server.verdict
cp bazel-bin/examples/server/server.verdict "$out/optimized"
(cd tests/bench/go && CGO_ENABLED=0 go build -trimpath -buildvcs=false -o "$out/go" .)
python3 tests/compare.py "$out/comparison.jsonl" --server-cpu 2 --client-cpu 6 \
  --server baseline="$out/baseline" --server optimized="$out/optimized" --server go="$out/go" \
  --modes local disabled --requests 30000
python3 tests/compare.py "$out/comparison.jsonl" --read
python3 tests/load.py "$out/normal.jsonl" --reference "$out/baseline"
python3 tests/load.py "$out/pressure.jsonl" --reference "$out/baseline" --width 16
```

Each trial launches a fresh process pinned to one CPU. The client on another CPU warms it with 1,024 requests, then opens a new cleartext HTTP/2 connection and sends `GET /` on one thread. The stream limit is 1, 16 or 64 by default. Server order rotates across blocks, including reversals for odd server counts. Recording modes alternate order between blocks. Use `--cycles 2` to repeat a balanced set. A scrape after timing checks both total responses and histogram count, including warmup, or zero in disabled mode. Every logged response must be 204. A reset, missed observation, server error or frozen recorder fails a Rattle trial.

Throughput spans the first request start through the last completion in the h2load log. The latency columns use nearest ranks. The summary takes medians of trial statistics, with the last column showing the median within-block throughput change versus the first server. This can differ from dividing the two medians. The server CPU clock covers the timed client invocation and log processing before the scrape. Peak resident memory is the Linux high water mark before the scrape. Client CPU time includes startup and writing the per-request log. A single client thread can limit throughput.

The Go fixture sets `GOMAXPROCS(1)`, suppresses the extra Date header, increments the response counter and observes the same four histogram boundaries with whole microseconds. Go records at `WriteHeader` and Rattle on acceptance by its HTTP/2 writer. Go exposes zero placeholders for unsupported diagnostics. It has no reset accounting or OTLP pipeline. The two recording modes expose transport costs alongside the application work. The measurements describe these servers and one client under loopback load. They cannot isolate the language, prove a latency bound or compare telemetry delivery between Go and Rattle.
