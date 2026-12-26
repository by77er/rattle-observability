# Collector connections and idle CPU

This earlier experiment recommended keeping the [first optimized server](https://github.com/by77er/rattle-observability/commit/251d3aa1bdd0665820da00d91a8e7dd24a8f533a)'s one connection per batch. It led to the [HTTP/2 reader fix](../../patches/h2-reader-wake.patch). See the [subsequent sustained trials](LATENCY.md) for the full-batch policy. The [connection reuse experiment](https://github.com/by77er/rattle-observability/commit/251bd5bcd97c7aa2fa67290794666e4b0cd967ce) consistently saves connections. Its effect on client latency, server CPU and skipped detail varies across runs.

## Why a delayed reply cost CPU

The HTTP/2 mailbox stores one waiting reader per stream. When a task polled again before data arrived, the old path scheduled the previous reader and registered the current one. Both could be the same task. The wake caused another poll, which caused another wake. A ready read could also schedule the caller again. Either connection policy could spend close to a core just waiting for a reply.

The patch swaps the current waker into the mailbox on a pending read. Outside the lock it wakes a displaced reader only if `will_wake` cannot identify it as the same task. A ready read drops the unused clone. Incoming data, end of stream, cancellation and returning receive credit retain their notifications. The [verification notes](../../VERIFICATION.md#capture-and-delivery) separate contracts from runtime checks.

The [idle test](../waiting.py) withholds headers for the trace reply and splits the logs reply mid-message. It waits 20 ms for earlier work to settle, samples process CPU over the next 200 ms and then finishes the response. Across three runs per build, each unpatched build failed the 25% guard every time. The fixed builds recorded zero additional CPU nanoseconds in all 12 sampled waits. The test checks the captured signals, counts, deadlines and settlement before applying the CPU guard.

A second scripted peer ran 30 full batches per case with one batch in flight. It added 5 ms before each of the three unary replies. The table gives median server CPU milliseconds per batch from successive client flushes, including HTTP and export work. The final batch ends at settlement. This intervention changes time spent waiting while preserving the number of RPCs and records.

| Reader | Connection | No added delay | 5 ms per reply | Increase |
|---|---|---:|---:|---:|
| Original | Fresh | 4.27 | 19.21 | 14.94 |
| Original | Reused | 4.24 | 18.02 | 13.78 |
| Fixed | Fresh | 0.47 | 0.61 | 0.14 |
| Fixed | Reused | 0.43 | 0.55 | 0.12 |

## Connection reuse

In the first six paired trials per rate, the original reader ran against a real Collector for 100 groups per trial. At 640 offered requests/s, reuse cut TCP active opens from 301 to 6 and raised median trial p99 from 6.95 to 11.51 ms. The reused version won three of six CPU pairs and three of six p99 pairs. Skips rose from 16 to 112 of 9,600 requests. At 160/s, opens fell from 150 to 6 and median trial p99 rose from 19.23 to 34.55 ms. Measuring each response from the end of its group write reduced that gap to 18.84 vs 19.65 ms. Client work and scheduling contributed to the observed slowdown.

A four-way repeat varied the reader and connection policy independently. Each cell below covers four trials of 100 groups. CPU and p99 are medians of trial values. Opens and skips are totals.

| Offered/s | Reader | Connection | Server CPU µs/request | HTTP p99 ms | Opens | Skipped |
|---:|---|---|---:|---:|---:|---:|
| 160 | Original | Fresh | 400.90 | 44.63 | 97 | 0 |
| 160 | Original | Reused | 214.97 | 32.83 | 4 | 0 |
| 160 | Fixed | Fresh | 120.86 | 15.36 | 98 | 0 |
| 160 | Fixed | Reused | 90.24 | 10.62 | 4 | 0 |
| 640 | Original | Fresh | 127.99 | 27.71 | 200 | 16 |
| 640 | Original | Reused | 109.04 | 13.18 | 4 | 0 |
| 640 | Fixed | Fresh | 28.74 | 11.09 | 201 | 16 |
| 640 | Fixed | Reused | 31.25 | 38.24 | 4 | 112 |

Another four-way run of 80 groups included the fixed fresh binary twice under separate labels. At 640/s the median paired p99 difference between these identical copies was +59.5% and the CPU difference was −27.6%. Reuse now skipped zero details, compared with 32 and 48 for the identical fresh binaries. Batching ID generation passed verification but skipped 64 and had mixed CPU results at 160/s. Neither candidate showed a reliable advantage across these tests.

The original 640/s run saw namespace-wide delayed ACK counts rise from 6 to 282 with reuse. The change alone cannot identify a delay on a specific stream. With a scripted peer, four matched trials of 40 full batches per case and the fixed reader, reuse cut median trial CPU per batch from 481 to 382 µs. Asking the peer for immediate TCP ACKs after each read gave 461 and 401 µs respectively. The scripted peer did not reproduce the higher delayed ACK counts seen with the Collector. These runs show a saving when batches are continuously ready. They do not establish a TCP cause for the earlier p99 increase.

## Confirmation against the Collector

A separate comparison used fresh connections in both builds. Six paired trials per rate each offered 120 groups at 25 ms intervals. CPU includes the drain. The last two columns count completions across all six trials per build and rate.

| Offered/s | Reader | Server CPU µs/request | Collector CPU µs/request | HTTP p99 ms | Matched | Skipped |
|---:|---|---:|---:|---:|---:|---:|
| 160 | Original | 265.36 | 132.83 | 9.69 | 2,880 | 0 |
| 160 | Fixed | 88.81 | 136.82 | 16.87 | 2,880 | 0 |
| 640 | Original | 114.98 | 66.76 | 19.94 | 11,440 | 80 |
| 640 | Fixed | 33.91 | 79.15 | 14.17 | 11,504 | 16 |

The fixed reader used less server CPU in all 12 pairs. Median within-pair reductions were 65.8% at 160/s and 73.1% at 640/s. The direction also holds when stopping the CPU clock before the last scrape and drain. All application replies were empty 204s. Every admitted event settled with no reported failure or deadline and matching identities in the trace, log and metric files.

At 160/s the fixed build had a higher p99 in four pairs, reversing the first four-way comparison. At 640/s it had a lower p99 in four. Across the six trials per build, client CPU steal time totaled 0.71 vs 1.08 s at the lower rate and 1.14 vs 0.78 s at the higher rate. Server, client and Collector were pinned to distinct guest CPUs, with the roles rotating between blocks. The VM did not provide exclusive physical cores. Retain all trials and repeat on an isolated host before drawing conclusions about tail latency or enabling cross-batch reuse.

## Failure behavior and controls

A separate six-pair test used the stalled listener in [load.py](../load.py), 50 groups of 16, distinct client and server CPUs and alternating order. Server CPU over the roughly 1.23 s traffic interval fell from 116–120 ticks to 0–2 ticks at 100 Hz. This counter rounds short intervals. Each trial returned 800 successful application responses, skipped 736 details and reported three expired calls. At sampling time the failure bound was 32, with another 32 details pending. The test stops after observing the first failed batch.

With local metrics alone, 16 control trials saw no new TCP opens during measurement. Neither build consistently used less CPU. The patch leaves the queue capacity, 100 ms idle and failure wait, deadline policy, loss accounting and no-replay policy unchanged.

## Reproduction

Follow the [transport commands](../LOAD.md#export-transport-comparison) using Linux x86-64, Collector 0.167.0, Bazel 9.3.1 and [the pinned compiler](../../VERIFICATION.md#reproducing-the-checks). Measurements were taken on December 26, 2026. Each binary matched its own `server.verdict`. To repeat the four-way comparison, build both linked commits above, then apply the same changes to `MODULE.bazel` and `patches/` to each in separate worktrees. Pass four `--server` arguments in table order with `--cycles 1 --groups 100 --widths 4 16`. The original reuse comparison used `--cycles 3 --groups 100 --widths 16 4`. The scripted delays and TCP settings are diagnostics, separate from the live Collector workload.

| Reader | Connection | Server SHA-256 |
|---|---|---|
| Original | Fresh | `1746e868c6350e341f8c3b60962ff4b033ac26ae7dc696d8c4778165beb0663b` |
| Original | Reused | `2e53e0bdedd4a7e18ef68799e784a5857909783a88d3d43f98949e54c34bf605` |
| Fixed | Fresh | `4e252c57710e2e4e571bc0961e7e14ec99e537d470e3a596e59603aef63c2746` |
| Fixed | Reused | `27391e15bfebce368808df6f67e3c7082b11390c0c0983d045115ab80526349f` |
