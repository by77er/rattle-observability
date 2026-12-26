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

- CPU and sink columns show median process CPU per offered request. They include the final scrapes and drain through observed settlement and file delivery. `traffic_cpu_ns` stops after the client assembles timing samples for the completed responses. Sink CPU is zero in local mode.
- The p99 columns show medians of trial percentiles. Write includes request construction and flush. Post measures from that group's flush through response decoding, subtracting the corresponding write duration from each sample before computing the percentile. It includes client scheduling. Lag measures the delay in starting each group.
- Opens, trace batches and skipped details are totals. TCP counters cover the entire network namespace. Use a quiet namespace and compare opens with batch counts and local controls. CPU steal ticks from `/proc/stat` apply to each guest CPU, including unrelated tasks.
- Changes are medians of within-block percentage differences from the first named binary. Parentheses count pairs with a lower value. Replaying the log checks the schedule, CPU assignments, lengths and batch totals. The live run also checks HTTP responses, recorder diagnostics and the three sets of received identities.

## Locating slow responses

The [follow-up trials](bench/LATENCY.md) use the same paced client and delivery checks. On x86-64 Linux with `SO_TIMESTAMPING` and `SOF_TIMESTAMPING_OPT_ID_TCP`, add `--timestamps` to a separate run. This enables software timestamps on the **HTTP application connection** after the warmup scrape. No server changes are needed. Keep an uninstrumented comparison because the extra socket calls can affect client timing.

```sh
python3 tests/timestamps.py
python3 tests/sessions.py "$out/timed.jsonl" --timestamps --cpus 5 3 4 --widths 4 \
  --cycles 3 --groups 120 --server before="$out/before" --server current="$out/after"
python3 tests/sessions.py "$out/timed.jsonl" --read
```

The timed stages partition the original latency sample. Each starts where the previous stage ends.

| Column | Interval |
|---|---|
| ToTX | Group construction to the kernel timestamp for transmitting the last byte of the group |
| TX-RX | Transmission to kernel receipt of the packet timestamped on the read completing the response |
| Read | Kernel receipt to the client's return from `recvmsg` |
| Decode | Return from `recvmsg` through HTTP/2 processing, any control writes and the quick ACK request |

TX-RX includes loopback, scheduling, server work and output. Read can include the client issuing overdue groups. All completions in one read share a timestamp. An earlier response in that read may have arrived sooner. `mixed_reads` identifies zero-based request indices in reads that completed replies from multiple groups. The client samples the realtime-to-monotonic offset before and after traffic and rejects drift over 50 µs. A missing transmission timestamp fails the trial.

Span is a separate median trial p99 of the admitted spans decoded from the Collector. It measures the server's local interval at microsecond resolution, starting at routing and ending at local settlement. It excludes earlier trace setup, terminal accounting after the end timestamp, later network writes and skipped spans. Span order need not match client order.

The stage columns show medians of independent trial p99s. Do not sum them. The final counts select the slowest 1% of responses in each trial, rounding up, then count which stage was longest for each of those responses. Use the recorded samples to calculate shares of elapsed time.

Use `--one-group` to wait for the previous group's last reply before sending the next group. The original release schedule stays in force, with any delay charged to `lag_ns`. This control removes ambiguity between groups at the cost of a different concurrency pattern. It can still combine multiple responses within the same group. `construct_cpu_ns` records the client thread's CPU time from group construction to entering the socket write. That interval ends before the kernel transmit timestamp.

With both options enabled, export trials with no skips also record `handler_windows_ns`. With just one group outstanding, sorting the delivered spans by start time divides them into groups without assuming a stream order inside each group. ToStart runs from group transmission to the first span start. Active spans the first start to the last end, including any gaps between handlers. ToRX runs from that end to the last kernel arrival. Only trials with these measurements enter the group summary. Its slowest 1% is ranked by group round trip, from TX to final RX.

The server anchors a monotonic clock to Unix time and reconstructs span starts from whole microseconds. The reader rejects group intervals below −50 µs as a clock sanity check. Treat differences of a few microseconds cautiously. Older logs without windows can still be replayed.

## Sustained export

Set `--widths 32` to offer one queue's worth of requests together. `--interval-us` sets the time between groups. The following run offers 3,200 requests/s for about five seconds per trial.

```sh
python3 tests/sessions.py "$out/full.jsonl" --widths 32 --interval-us 10000 \
  --groups 500 --cycles 3 --server current="$out/after" --server candidate="$out/candidate"
```

Supply a verified candidate at the indicated path. With the Python driver, HTTP/s includes all groups through the last client completion and the time to assemble the timing arrays, including packet timestamp processing when enabled. Matched/s uses the longer time through the final scrape and observation of all three output files. This includes file parsing and up to one polling interval of 50 ms. The benchmark separately verifies unique matching identities after shutdown. CPU per match divides all measured server or Collector CPU by the number of matched completions. Consider this alongside skipped detail, CPU per offered request, actual HTTP rate, and issue lag. High lag can make a paced client submit several groups together.

## Separating export pressure from scheduling

The [pressure study](bench/PRESSURE.md) uses three complementary measurements.

1. [ack_probe.py](ack_probe.py) holds a selected gRPC response while checking the application on another connection. It requires matching trace IDs, logs and metric exemplars, the exact skip count, successful recovery and no replay. The control releases the previous batch before the third burst. The treatment sends the third burst while that response is still pending. `--hold-ms` is a minimum including the application checks. This test establishes the effect of the ordering. The minimum hold does not establish a time threshold.
2. [sessions.py](sessions.py) can delay every Nth group and impose a minimum gap after each flush. A delayed group becomes eligible at its **original** release plus the delay. A gap applies from the prior flush to the next group's construction. When both apply, the later time wins. This prevents catch-up bursts without rewriting the original schedule. Lag and Due99 include the added wait. A large gap can reduce the achieved rate.
3. A separate diagnostic build records the elapsed time of each export stage and the local span times for the same batch.

### Running a controlled burst

```sh
python3 tests/ack_probe.py
python3 tests/ack_probe.py --signal metrics --hold-ms 15
python3 tests/ack_probe.py --burst
```

Pass `--server PATH` to test another binary. The burst option issues 96 requests in one flush, withholding all Collector replies until the application finishes. It verifies that at most 64 events can be admitted with a 32-entry queue and one drained batch. The actual count depends on how soon the worker runs.

### Pacing a longer trial

Both clients support the pacing controls. The optional [C client](bench/pace.c) uses Linux and the libnghttp2 development package with the version 2 submit and memory APIs (tested with 1.64.0). It checks stream credit, response status, body length and resets. Omit `--driver` for the Python client. `--one-group` and `--timestamps` require Python.

```sh
cc -O2 -Wall -Wextra -Werror tests/bench/pace.c -lnghttp2 -o "$out/pace"
python3 tests/pacing.py --driver "$out/pace"
python3 tests/sessions.py "$out/steady.jsonl" --driver "$out/pace" --cpus 5 3 4 \
  --widths 32 --interval-us 10000 --min-gap-us 4000 --groups 6000 --cycles 2 \
  --server reader="$out/after" --server guarded="$out/candidate"
python3 tests/sessions.py "$out/steady.jsonl" --read
```

To inject a 25 ms delay every twentieth group add `--delay-every 20 --delay-us 25000`. For unrestricted catch-up omit `--min-gap-us`. Always compare actual rates. Interpret the following measures together.

- HTTP p99 covers request construction through decoded completion. Due99 first adds each request's own release lag, then takes p99. Both columns are medians of trial p99s.
- Short gaps count flush completions less than 2 ms apart. These are userspace measurements and do not imply packet arrival times.
- Server and client waits are median summed runnable time on the Linux run queue across the same process threads before and after traffic, using `/proc/PID/task/TID/schedstat`. A kernel with disabled accounting may report zero. This differs from guest CPU steal time and time waiting for I/O.
- The native client completes a warmup scrape before the parent starts its clocks. It reports completion before serializing the arrays and remains alive for the scheduler snapshot. Its traffic clock includes the two parent notifications. The parent opens a separate connection for accounting. The summary subtracts this one TCP open. The server CPU measurement includes this scrape. Python reuses its application connection. Compare server builds within each driver.

### Timing export stages

Apply the [diagnostic patch](bench/rpc-times.patch) only in a disposable worktree of the fresh-connection server. Keep the production checkout unchanged. Use the [same pinned compiler and dependencies](../VERIFICATION.md#reproducing-the-checks) as the main build.

```sh
git worktree add --detach ../obs-timed HEAD
(cd ../obs-timed && git apply tests/bench/rpc-times.patch &&
  bazel build --define checked=take //examples/server:server &&
  cmp bazel-bin/examples/server/server bazel-bin/examples/server/server.verdict &&
  cp bazel-bin/examples/server/server.verdict "$out/timed")
python3 tests/sessions.py "$out/rpc.jsonl" --server reader="$out/timed" --rpc-times \
  --driver "$out/pace" --cpus 5 3 4 --widths 32 --interval-us 10000 --groups 400 --cycles 3
```

The patch expands the same three sequential calls as `Exporter::send` and records one line after each batch's final return. Time reads and logging perturb the program. Use a separate unmodified build for performance decisions. With one server label a cycle runs the same server twice. Each trial is a fresh process.

[The reader](rpc_times.py) requires the three signal batches to agree in size and order, with exactly one line per batch. Each `marks` row gives the earliest and latest local span ends, projection start, projection end, connection setup end, and trace, log and metrics return times. These are nanoseconds from the first local end on the server's clock. RPC times include encoding, HTTP/2 work, transport, Collector processing and scheduling. The first RPC can include connection startup work after the socket was established.

Prior export overlap is the positive part of the preceding metrics return minus the current batch's latest local end. The residual interval begins when both are available and ends at projection start. It includes scheduling, queue draining and ID refill. Span ends precede the actual enqueue operation, so overlap is an estimate. A batch whose last event overlaps a previous call need not have lost any detail. Skip totals include failures to acquire a prepared ID. Percentiles of separate stages are not additive.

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
