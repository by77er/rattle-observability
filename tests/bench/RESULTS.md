# Observability server benchmarks

These measurements compare the [verified baseline](https://github.com/by77er/rattle-observability/commit/75c73458b283e261292238794c15fae66151504e) with the [optimized server](https://github.com/by77er/rattle-observability/commit/45a93df299532d0c3f2679a5444ac645094cc2c1) before connection reuse. Both have `proved = True`. The optimized version enables whole-program O3 and lets a full export queue wake its single worker. See the [commands and workload](https://github.com/by77er/rattle-observability/blob/45a93df299532d0c3f2679a5444ac645094cc2c1/tests/LOAD.md#http2-comparison) and [verification scope](../../VERIFICATION.md).

At 640 offered requests/s, the healthy Collector received matching signals for 99.8% of optimized requests and 50.2% of baseline requests. This used 251 batches versus 127. In the longer HTTP/2 comparison, the optimized server used about 15% less CPU per request at both tested levels of concurrency. The direction of the p99 change varied across experiments.

## Bodyless GET over HTTP/2

Each cell shows a median of six trials. Each trial starts a new server and uses a single h2load thread, one timed loopback connection, 1,024 warmup requests on a separate connection and 30,000 timed requests. In total, 108 trials checked 3,240,000 timed responses plus warmup. The client checked status 204 throughout. Scrapes checked both total and histogram counts. Local recording includes the response counter and histogram. Neither mode exports OTLP.

| Recording | Max streams | Server | Requests/s | p50 µs | p99 µs | Server µs CPU/request | Peak KiB |
|---|---:|---|---:|---:|---:|---:|---:|
| Local | 1 | Baseline | 17,471 | 32.0 | 314.0 | 24.05 | 1,272 |
| Local | 1 | Optimized | 18,178 | 32.0 | 302.5 | 22.44 | 980 |
| Local | 1 | Go | 9,253 | 60.0 | 690.0 | 60.65 | 13,768 |
| Local | 16 | Baseline | 128,467 | 64.0 | 1,013.5 | 6.46 | 1,272 |
| Local | 16 | Optimized | 181,024 | 49.5 | 403.0 | 4.49 | 980 |
| Local | 16 | Go | 33,945 | 351.5 | 2,179.5 | 28.04 | 13,666 |
| Local | 64 | Baseline | 191,193 | 268.5 | 1,066.0 | 4.81 | 1,272 |
| Local | 64 | Optimized | 206,561 | 220.0 | 1,334.5 | 4.13 | 978 |
| Local | 64 | Go | 36,387 | 1,504.5 | 5,628.0 | 26.30 | 14,156 |
| Disabled | 1 | Baseline | 16,258 | 32.0 | 376.0 | 26.73 | 1,272 |
| Disabled | 1 | Optimized | 17,362 | 31.0 | 318.5 | 22.56 | 978 |
| Disabled | 1 | Go | 9,678 | 58.5 | 723.5 | 57.45 | 13,638 |
| Disabled | 16 | Baseline | 133,154 | 62.0 | 872.5 | 5.73 | 1,272 |
| Disabled | 16 | Optimized | 159,376 | 48.5 | 525.0 | 4.58 | 978 |
| Disabled | 16 | Go | 30,830 | 346.5 | 2,453.5 | 28.62 | 13,792 |
| Disabled | 64 | Baseline | 185,235 | 263.0 | 938.5 | 4.81 | 1,272 |
| Disabled | 64 | Optimized | 236,789 | 207.0 | 747.0 | 3.71 | 978 |
| Disabled | 64 | Go | 37,262 | 1,435.5 | 5,983.5 | 25.80 | 14,138 |

The table below compares optimized Rattle with the baseline for local recording. Each pair comes from the same block. The range shows the variation between runs on this shared VM.

| Max streams | Change in median requests/s | Median paired change | Paired range | Faster blocks |
|---:|---:|---:|---:|---:|
| 1 | +4.0% | +5.1% | -30.5% to +12.2% | 5/6 |
| 16 | +40.9% | +41.6% | -30.4% to +98.5% | 5/6 |
| 64 | +8.0% | +7.2% | -3.5% to +36.7% | 5/6 |

Go uses [net/http and the Prometheus client](go/main.go). Its transport, scheduling and point of local completion differ from Rattle’s. Go does no reset accounting or export. The disabled rows help show how much of the difference is already present with recording off. These rates include client and transport effects and apply only to this workload.

## Longer repeat with local metrics

The initial 64-stream median p99 rose from 1,066 to 1,334.5 µs even as throughput improved. To check this, a separate run used two Rattle binaries, 12 paired trials per window and 100,000 requests per trial. It added 4,800,000 timed requests. To reproduce it, use the [comparison command](https://github.com/by77er/rattle-observability/blob/45a93df299532d0c3f2679a5444ac645094cc2c1/tests/LOAD.md#http2-comparison) with a fresh path, omit the Go server, and replace the final options with `--windows 16 64 --cycles 6 --requests 100000`.

| Max streams | Server | Median requests/s | Median p99 µs | Server µs CPU/request | Peak KiB |
|---:|---|---:|---:|---:|---:|
| 16 | Baseline | 101,915 | 1,363.0 | 6.56 | 1,272 |
| 16 | Optimized | 106,558 | 1,481.5 | 5.57 | 980 |
| 64 | Baseline | 131,582 | 2,688.0 | 5.41 | 1,272 |
| 64 | Optimized | 144,668 | 2,622.5 | 4.60 | 976 |

At 16 and 64 streams the changes in median throughput were +4.6% and +9.9%. The optimized binary was faster in nine of twelve blocks at each window. The median p99 changes were +8.7% and −2.4%. Both signs reverse relative to the shorter three-server comparison. The optimized binary used less CPU per request in 23 of the 24 pairs. The spread across runs makes small differences and tail latency difficult to interpret.

## Paced export to the OpenTelemetry Collector

Each row combines ten trials at the specified offered rate. Each trial sent 50 groups on a 25 ms schedule. The receiver check decodes the three signals, requires distinct IDs within each and requires all three sets to agree. A completion counts once when it appears in all three files. The traffic interval excludes the final drain. Batches count trace requests, one per drained batch. The load script’s OTLP record count includes all three signals.

| Offered/s | Server | Offered events | Matched completions | Skipped before export | Matched share | Batches | HTTP p99 µs | Median of max group lag µs |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 160 | Baseline | 2,000 | 2,000 | 0 | 100.00% | 128 | 5,032.3 | 6,827.7 |
| 160 | Optimized | 2,000 | 2,000 | 0 | 100.00% | 127 | 9,901.0 | 14,083.1 |
| 640 | Baseline | 8,000 | 4,016 | 3,984 | 50.20% | 127 | 31,582.2 | 18,829.3 |
| 640 | Optimized | 8,000 | 7,984 | 16 | 99.80% | 251 | 9,678.7 | 8,955.5 |

The two latency columns show medians of per-trial statistics. HTTP p99 runs from group construction through client decoding. Group lag measures delay before issue against the original schedule. Both include scheduling noise. All healthy trials settled every admitted event with zero reported failures and zero expired RPCs. The stalled trials required visible skips and failures. A stalled receiver can leave batches pending at shutdown. These tests establish neither durability nor a service-level guarantee.

At 160/s the optimized median p99 rose from 5.0 to 9.9 ms while scheduling lag also roughly doubled. At 640/s the optimized median p99 fell from 31.6 to 9.7 ms. These runs cannot separate server latency from client scheduling effects. Under sustained pressure with a stalled receiver, the optimized server reported 7,360 skipped events out of 8,000, a failure bound of 320 at the sample times and 320 pending. All application responses still completed.

## How the changes were selected

- A separate set of 12 trials per build and window used 60,000 timed requests per trial. At 16 streams the baseline, O3 and whole-program O3 reached 138,626, 147,218 and 163,039 median requests/s. At 64 they reached 147,551, 207,843 and 199,020. Whole-program O3 had the lowest median p99 in both cases.
- Reusing response headers and combining path classification passed verification. In a separate 12-trial comparison at 64 streams, whole-program O3 alone reached 205,763 requests/s at p99 1,272 µs. Caching headers reached 200,374 at 1,745.5 µs. Adding shared route classification reached 168,781 at 1,832 µs. Both source changes were discarded.
- At 640 offered requests/s a variable 25–100 ms wait skipped 880 of 8,000 events. The fixed 100 ms wait under the same optimizer skipped 4,256. Both reacted to queue pressure only after the timer.
- Four paired trials at 640/s compared waking at 16 and 32 events. Waking at 16 matched 3,184 of 3,200 completions in 191 batches. Waking at 32 matched 3,056 in 97 batches. Against a stalled sink, the first policy skipped 752 of 800 in every trial and the second skipped 736. The full-queue policy keeps the original batch capacity available, avoids extra partial batches and preserves the 100 ms pause after a failure. The final measurements above use fresh trials.

## Environment

Linux x86-64 VM on December 26, 2026, reporting Intel Xeon Platinum 8573C. The HTTP/2 comparison pinned the server to guest CPU 2 and the client to CPU 6. Rattle used one worker and Go used `GOMAXPROCS(1)`. The paced test uses its own Python client, unpinned, with Collector 0.167.0. Builds used Bazel 9.3.1, Rattle `3237c1496bb7566637d2bacf51c67d8c984d4e56` with `checked=take`, Go 1.27.5 and client_golang 1.25.0. The load generator was nghttp2 h2load 1.64.0.

| Compared binary | SHA-256 |
|---|---|
| Baseline | `315aba1b8684c701cb85c1faa145dca6bb320a66bbc108f2d522a27697274603` |
| Optimized | `1746e868c6350e341f8c3b60962ff4b033ac26ae7dc696d8c4778165beb0663b` |
| Go | `0860d911487a976d4dcf3aa2c31be164af7191f6d9ac32c926b54a19febb2035` |
