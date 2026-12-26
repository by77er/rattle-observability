# Export backpressure and scheduling under sustained traffic

When the exporter fell behind, most of the delay was in the three signal calls. Delayed client groups could also arrive back to back. Over eight one-minute trials the [guarded reuse candidate](https://github.com/by77er/rattle-observability/tree/c3430ccbe9b71f39dae444fcec8b63de9010ffb5) used less CPU and delivered more events overall, but HTTP p99 increased in three of four pairs. Keep the fresh-connection policy.

## What can fill the queue?

The example has room for one batch of 32 in the worker and 32 completions waiting in the queue. It also has 32 prepared IDs per refill. A [controlled peer](../ack_probe.py) verified the boundary by holding each signal response in turn. The script primed the connection with a single event, filled the first batch and sent a second while the first was outstanding. It also sent a third burst of 32 and a final recovery event.

| Ordering of the third burst | HTTP 204s | Matched | Skipped | Failed | Deadlines |
|---|---:|---:|---:|---:|---:|
| After the next drain | 98 | 98 | 0 | 0 | 0 |
| Before the trace response | 98 | 66 | 32 | 0 | 0 |
| Before the log response | 98 | 66 | 32 | 0 | 0 |
| Before the metrics response | 98 | 66 | 32 | 0 | 0 |

The fresh and guarded builds gave the same result. The missing trace IDs were exactly those of the third burst. The peer verified the admitted IDs across all signals and observed the recovery event once. This experiment varies ordering. The minimum hold of 15 ms includes time spent checking HTTP responses and is not a measured overload threshold.

### Which step takes time with a live Collector?

The [diagnostic build](../LOAD.md#timing-export-stages) used the fresh policy and the same three sequential calls. Six trials each sent 400 groups of 32 at 10 ms intervals. All 72,864 admitted events matched, with 3,936 skips out of 76,800 requests. A batch here was always 32 events. The percentiles below pool 2,277 batches. Percentiles from different rows are independent.

| Stage | Median ms | p99 ms | Longest step in batches taking over 10 ms |
|---|---:|---:|---:|
| Projection | 0.016 | 1.657 | 2 |
| Connect and create exporter | 0.050 | 1.994 | 3 |
| Traces | 1.534 | 11.369 | 174 |
| Logs | 1.130 | 10.007 | 109 |
| Metrics | 1.153 | 9.163 | 80 |
| All five steps | 5.149 | 20.947 | 368 |

For 675 batches the final local span ended before the preceding metrics call returned. In 66 of those cases the difference exceeded a whole 10 ms release interval. From the later of those two timestamps to the next projection start, the median was 47 µs and only one sample exceeded 10 ms. The queue can remain full because the worker is still awaiting a previous RPC. The median delay to start processing once both are ready is small.

These RPCs include encoding, the HTTP/2 stack, loopback traffic, Collector processing and scheduling. Some connection work can fall inside the first RPC. In the slowest 1% of batches per trial, logs were the longest stage 10 times, traces seven, metrics six and setup once. Speeding up socket setup alone would leave much of this tail. Local span end precedes enqueue. Skipped events have no spans, so there is no per-skip attribution.

## Scheduling and bursts

On this VM the [Python driver](../sessions.py) achieved only 2,483–2,822 requests/s across the eight build-by-schedule medians in a short 3,200/s test. The following comparisons use the [nghttp2 driver](pace.c). It checks every HTTP reply and allows the same settlement and identity checks. Its client costs and timing boundaries differ from Python's.

The first control delays every twentieth group by 25 ms. The second requires at least 4 ms between finishing one write and starting the next group. Both retain the original release times. Each fresh-server row covers two trials of 305 groups of 32, or 19,520 requests. Rates and p99s are medians of trial statistics. Short gaps and skips are totals.

| Extra delay | Minimum gap | HTTP/s | Flush gaps under 2 ms | HTTP p99 ms | p99 from due time ms | Skips |
|---|---|---:|---:|---:|---:|---:|
| None | None | 3,207 | 1 | 5.13 | 6.03 | 1,056 |
| 25 ms | None | 3,209 | 65 | 12.10 | 35.32 | 2,816 |
| 25 ms | 4 ms | 3,208 | 0 | 3.56 | 26.23 | 864 |
| None | 4 ms | 3,206 | 0 | 10.22 | 48.16 | 1,600 |

The injection produced clusters of writes. Spacing the delayed groups removed the short gaps and reduced skips by 1,952 at similar throughput. Without injected delays, the minimum gap removed one short gap and skips **increased** by 544. A minimum gap cannot compensate for a slow peer or a descheduled server. Each setting was tested separately on shared hardware. The differences cannot be assigned entirely to the pacing control.

### Giving the worker a turn

A checked experimental build gave the worker one scheduling turn before assigning an ID to the next buffered request when all 32 IDs had been used and the worker had been woken. It could then try once more for a prepared ID. It did not wait for an acknowledgment or retry any export.

With 96 requests in a single flush and the peer withholding every response until all application replies finished, the default admitted 32 and the candidate admitted 64 in six runs each. Under the four paced workloads above the candidate skipped 2,016, 1,792, 1,504 and 1,344 details respectively, in table order. It helped in two settings and hurt in two. Total skips rose from 6,336 to 6,656 across 78,080 offers per build. The burst improvement alone is insufficient to change admission behavior.

## Longer trials with the real Collector

Follow the [pacing instructions](../LOAD.md#pacing-a-longer-trial) with the unmodified [fresh server](https://github.com/by77er/rattle-observability/commit/3bdaf3ccf2aaf9057b7d2efb33ce9f7f9cee669b) and [guarded full-batch reuse](https://github.com/by77er/rattle-observability/commit/c3430ccbe9b71f39dae444fcec8b63de9010ffb5). The latter retains a connection only between successful full batches and checks whether new streams are allowed. Both builds retain the 32-entry queue, 100 ms idle and failure wait, 500 ms connect timeout, one-second signal deadlines and no replay.

Each trial offered 6,000 groups of 32 over 60 seconds at 3,200 requests/s. There was no injected delay. The minimum gap was 4 ms. Four matched pairs used alternating order and rotated CPUs. Every build had 768,000 offers. HTTP p99 starts when constructing a request group. Due p99 also charges waiting to start. CPU is measured through drain and reported in microseconds per matched event. Combined CPU adds the server and Collector clocks in each trial before taking the median.

| Measurement | Fresh | Guarded reuse |
|---|---:|---:|
| Median achieved HTTP/s | 3,200.3 | 3,200.4 |
| Export TCP opens | 22,947 | 4 |
| Full batches | 22,947 | 23,147 |
| Matched events | 734,304 | 740,704 |
| Matched share of offers | 95.61% | 96.45% |
| Skipped details | 33,696 | 27,296 |
| Median server CPU µs/match | 44.64 | 34.84 |
| Median combined CPU µs/match | 116.83 | 102.78 |
| Median trial HTTP p99 ms | 6.80 | 7.24 |
| Median trial lag p99 ms | 8.27 | 22.31 |
| Median trial due p99 ms | 17.14 | 30.82 |

Every application response was an empty 204. The three Collector files matched on unique trace and span IDs for every admitted event. There were no reported failures, deadlines, missed observations or resets. The four guarded runs each opened one export connection. Neither build had a flush gap under 2 ms.

Here are the individual pairs, in execution order. Within each cell the first number is fresh and the second is guarded. CPU IDs are server, client and Collector respectively. Steal is the Collector CPU's guest steal counter change during the measurement including drain, in seconds.

| Pair | CPUs | First build | Server CPU µs/match | Skips | HTTP p99 ms | Due p99 ms | Collector steal s |
|---|---|---|---:|---:|---:|---:|---:|
| 1 | 5, 3, 4 | Fresh | 61.19 / 45.68 | 10,560 / 8,864 | 6.94 / 7.41 | 28.17 / 20.92 | 34.57 / 27.77 |
| 2 | 3, 4, 5 | Guarded | 27.01 / 24.01 | 9,600 / 8,128 | 7.29 / 8.16 | 15.24 / 36.34 | 23.52 / 19.31 |
| 3 | 3, 4, 5 | Fresh | 28.08 / 22.94 | 8,288 / 4,992 | 6.66 / 6.45 | 19.04 / 25.31 | 21.19 / 15.54 |
| 4 | 4, 5, 3 | Guarded | 87.56 / 81.14 | 5,248 / 5,312 | 6.32 / 7.06 | 12.13 / 36.66 | 15.83 / 15.06 |

Server CPU per matched event fell in all four pairs. The median **within-pair** savings were 14.7% for the server and 18.7% for the combined processes. Ratios of the medians above can differ. Skips fell in three pairs, with 6,400 additional matches overall. In contrast, the [earlier shorter trials](LATENCY.md#longer-confirmation-with-a-connection-admission-check) had more skips with reuse.

HTTP p99 rose in three pairs, by a median paired 9.3%. Due p99 also rose in three. The client spent a median 225 ms runnable in the guest's run queue with fresh connections and 517 ms with reuse, summed over each traffic interval. Every guarded trial also recorded less steal on the Collector CPU than its corresponding fresh trial. Conditions favored different roles at different times. These observations cannot establish that the reuse policy caused the higher latency or all of the delivery improvement.

Keep one fresh connection per batch by default. The CPU saving is consistent here. A production change needs a repeatable tail and delivery result under comparable scheduling conditions. No queue, deadline, sampling, retry or failure-accounting change was needed to obtain these measurements.

## Reproduction and limits

The 46 measured trials ran on December 26, 2026 on a shared Linux 6.18.64 x86-64 VM with nine guest CPUs. Server, load generator and Collector were pinned to distinct guest CPUs, starting at 5, 3 and 4. The Collector was version 0.167.0 with `GOMAXPROCS=1`. The clients used Python 3.12.16 with the [pinned packages](../requirements.txt) and libnghttp2 1.64.0. Builds used Bazel 9.3.1 and the pinned Rattle compiler with `--define checked=take`. No upstream library coverage work was part of this comparison.

Follow [the commands](../LOAD.md#separating-export-pressure-from-scheduling). The log plans record the hashes and CPU assignments. All measurements used groups of 32 every 10 ms and a fresh server and Collector per trial. The group counts below exclude the warmup scrape.

| Log | Driver | Server order input | Groups | Cycles | Timing options |
|---|---|---|---:|---:|---|
| catch, steady, late, smooth | Python | reader, guarded | 320 | 1 | Four pacing controls |
| ccatch, csteady, clate, csmooth | nghttp2 | reader, fair | 305 | 1 | Four pacing controls |
| rpc | nghttp2 | marked reader | 400 | 3 | `--rpc-times` |
| sustained | nghttp2 | reader, guarded | 6,000 | 2 | `--min-gap-us 4000` |

Catch uses the original schedule. Steady adds `--min-gap-us 4000`. Late adds `--delay-every 20 --delay-us 25000` to the original schedule. Smooth combines both controls. Python ran late, smooth, steady and catch, in that order. The native client ran catch, smooth, late and steady. The shorter trials test mechanisms and are sensitive to run order and host scheduling. The earlier [transport comparison](LATENCY.md) used a different client schedule and shorter trials.

| Label | Measured server SHA-256 |
|---|---|
| reader | `4e252c57710e2e4e571bc0961e7e14ec99e537d470e3a596e59603aef63c2746` |
| guarded | `72211b44792c9ab27d2adda02d6029070f27312a695dfffb2923afe850289805` |
| fair | `2fb11ed94a18f3370b07a5d3745f0e791c0fadb7d773bae06a4271c5867729aa` |
| marked reader | `f03bc693982c43e4bc4be2b3bef92712914fdf8b2bffe25672af8419b92c003e` |

The fair experiment changed only the example's admission path. The diagnostic patch is isolated from the default build. Neither variant is used to evaluate long-run reuse.
