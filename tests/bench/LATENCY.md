# HTTP latency and sustained Collector traffic

Keep fresh connections as the default. At 160 requests/s the apparent regression changed direction across runs. The worst delays occurred on the client and before the first span started. At 3,200 requests/s the [guarded reuse experiment](https://github.com/by77er/rattle-observability/tree/c3430ccbe9b71f39dae444fcec8b63de9010ffb5) saved CPU but skipped more detail and increased HTTP p99 in the longer comparison.

## Investigating the 160 requests/s tail

The [earlier comparison](TRANSPORT.md) showed median trial p99 increase from 9.69 to 16.87 ms when the spinning reader was fixed. That result included the client building the requests and decoding the replies. The earlier log has no packet timestamps, so a new run cannot assign a cause to each old sample.

These repeats used the same executable hashes. A group is four requests every 25 ms. Each cell is the median of six trial p99s. All admitted events matched across the Collector's three files and no details were skipped in these 160/s runs.

| Experiment | Groups per trial | Original reader | Fixed reader |
|---|---:|---:|---:|
| Earlier comparison | 120 | 9.69 ms | 16.87 ms |
| Kernel timestamps | 120 | 29.91 ms | 33.69 ms |
| Without timestamps | 160 | 25.42 ms | 12.68 ms |

Without packet instrumentation, the fixed reader had lower p99 in five pairs and lower server CPU in all six. With timestamps enabled, it had lower p99 in two pairs and lower server CPU in all six. Different group counts and scheduling make these separate comparisons. Neither comparison estimates the overhead of timestamping.

### Where the slow requests spent time

Each [packet stage](../LOAD.md#locating-slow-responses) uses the same response's timestamps. Stage columns below show the median of the six trial p99s in milliseconds. The independently measured handler column uses decoded spans in microseconds. No ordering assumption links the two streams of observations.

| Reader | Start to transmit (ms) | Loopback round trip (ms) | Arrival to read (ms) | Decode (ms) | Handler (µs) |
|---|---:|---:|---:|---:|---:|
| Original | 5.37 | 19.02 | 3.09 | 2.98 | 4.5 |
| Fixed | 15.37 | 7.62 | 1.31 | 5.21 | 5.5 |

For each trial, take the five slowest responses out of 480. With the fixed reader, the largest component was before transmission for 16 of those 30 responses, between transmission and kernel arrival for nine, and after the read for five. In the original build, the corresponding counts were four, 22 and three, plus one dominated by the wait to read. The client can issue overdue groups together. Reads spanning multiple groups affected 22 of the 30 slow responses on the fixed build and 18 on the original. A timestamp from a combined read can overstate the time to the first response in it.

### Controls at 160/s

With local recording and no Collector, two labels for the same fixed binary had a median paired p99 difference of 22.2% in four pairs. There were zero measured TCP opens during application traffic. Pinning three guest CPUs does not eliminate trial-to-trial variability.

In another run the client waited for each group to finish before starting the next. It retained the original schedule, so lateness still accumulated in issue lag. This removed all reads spanning groups. Six trials per build used 160 groups each. Median trial p99 was 10.90 ms before the fix and 13.91 ms with the fix. In the fixed build, 27 of 42 slow responses spent the most time between transmission and arrival, three waiting to read and 12 decoding. The median trial p99 of client thread CPU for constructing a group fell from 2.40 to 1.81 ms. Handler p99 went from 5.5 to 4.0 µs. The tail does not consistently follow client construction, server handler duration or CPU consumption.

### From kernel transmission to the first span

A final repeat used 140 groups per trial with one group outstanding. The client matched the four spans for each group by time after requiring complete delivery. The [timing method](../LOAD.md#locating-slow-responses) compares the first span start, the last span end and the last kernel arrival for the group. The last three columns are median group p99s in milliseconds. They do not add up to the per-request HTTP p99.

| Build | HTTP p99 ms | TX to first span | First start to last end | Last end to final RX |
|---|---:|---:|---:|---:|
| Original reader | 5.94 | 1.464 | 0.280 | 0.003 |
| Fixed reader | 13.97 | 6.852 | 0.273 | 0.004 |
| Fixed reader with guarded reuse | 17.83 | 5.195 | 0.294 | 0.003 |

In all 12 of the fixed reader's slowest round trips (two per trial), the longest interval was between transmission and the first span. This was also true for every one of its nine groups with a round trip over 5 ms. The median time to the first span across all 840 groups was just 87 µs, compared with 83 µs before the fix. The six fixed-reader trials had a median 11 server-CPU steal ticks per trial, compared with five for the original reader. Across all 18 trials, the Pearson correlation of group p99 to first span with server-CPU steal ticks was 0.86.

The first block contained the three highest steal counts and the three highest p99s to first span. Subtracting each build's mean from both variables gives a correlation of 0.87. Also subtracting each block's mean of the residuals reduces it to 0.19. A block keeps guest CPU assignments fixed and tests all three builds in succession. Shared conditions during the blocks account for much of the association. There is little evidence here that steal explains the differences between builds within a block.

The client sometimes spends milliseconds building requests and decoding replies. On the server side, a slow group usually waits before its first recorded span. That interval includes loopback delivery, socket readiness, runtime scheduling, HTTP/2 dispatch and [trace context setup](../../examples/server/src/trace.rt), including taking a prepared ID. The [timed handler interval](../../examples/server/src/main.rt) starts at routing and ends before terminal accounting and enqueueing. Its short duration does not rule out costs on either side. These measurements cannot isolate a single cause. Restoring a busy wait would undo the observed CPU improvement.

## Sustained export

These experiments compare three policies on top of the fixed reader.

- **Fresh** opens one connection per batch, as in [the reader fix](https://github.com/by77er/rattle-observability/commit/5e6c39b2a685b11f7d136d6b317fdc1799d69207).
- **All healthy** retains the connection after a successful nonempty batch. This uses the [earlier experiment's worker](https://github.com/by77er/rattle-observability/commit/251bd5bcd97c7aa2fa67290794666e4b0cd967ce) with the reader fix.
- **Full only** requires both batches to contain 32 completions, no charged failures and no observed closure. Both reuse policies release idle sessions.

### 3,200 requests/s

Six trials per policy offered 500 groups of 32 at 10 ms intervals. All three clients achieved approximately 3,202 HTTP responses/s. Each policy received 96,000 requests in total. The two CPU columns show median microseconds per matched completion for the server and for the server and Collector together. Each combined figure uses the sum of process times within each trial. Opens, matched completions and skipped details are totals.

| Policy | Opens | Matched | Skipped | Server CPU | Combined CPU | HTTP p99 ms | Group lag p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fresh | 2,974 | 95,168 | 832 | 25.69 | 73.10 | 18.51 | 14.59 |
| All healthy | 8 | 94,848 | 1,152 | 23.60 | 69.69 | 33.25 | 35.76 |
| Full only | 6 | 95,360 | 640 | 22.90 | 61.06 | 21.74 | 20.95 |

Full-only reuse reduced server CPU per match in five of six pairs, with a median paired reduction of 15.4%. Its HTTP p99 increased in four pairs. In runs made up entirely of full batches both policies make essentially the same reuse decision. Differences between them on this workload alone cannot establish an advantage for the extra size check.

### 1,280 requests/s

Six trials per policy offered 300 groups of 16 at 12.5 ms intervals. Each policy received 28,800 requests. This lets two groups fill a batch and includes occasional timer flushes.

| Policy | Opens | Matched | Skipped | Server CPU | Combined CPU | HTTP p99 ms | Group lag p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fresh | 899 | 28,720 | 80 | 30.93 | 83.74 | 11.72 | 2.33 |
| All healthy | 6 | 28,752 | 48 | 25.00 | 68.92 | 10.82 | 5.56 |
| Full only | 7 | 28,752 | 48 | 27.32 | 67.21 | 9.98 | 4.77 |

Full-only reuse reduced median paired server CPU per match by 16.4% and had lower CPU in five pairs. It had lower HTTP p99 in four. These trials leave cross-batch reuse on sparse traffic unproven.

### Longer confirmation with a connection admission check

The final candidate additionally checks whether the peer still takes new streams. A processed GOAWAY rules out reuse. Six trials per build sent 1,000 groups of 32 on a 10 ms schedule. Each build handled 192,000 requests. The client achieved median rates of 3,200.5 and 3,199.2 requests/s.

| Policy | Opens | Matched | Skipped | Server CPU | Combined CPU | HTTP p99 ms | Group lag p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fresh | 5,950 | 190,400 | 1,600 | 24.15 | 70.78 | 20.53 | 30.46 |
| Guarded full only | 7 | 189,376 | 2,624 | 21.09 | 58.09 | 29.65 | 29.69 |

The guarded worker reduced paired CPU per matched completion by a median 11.1% for the server and 12.7% for the server and Collector together. Both improved in five pairs. HTTP p99 was worse in five pairs. Skips were higher in four. Matched share fell from 99.17% to 98.63%. All HTTP replies were empty 204s. Each admitted completion settled with matching identities across all three signals and zero reported failures or deadlines. All skips occurred before export.

The client fell behind its schedule in both builds. Of 5,994 successive group intervals per build, 55 and 59 respectively were under 2 ms. That can cause a burst even when the average rate matches the target. Across these 12 trials the correlation between p99 group lag and skips was 0.90. The trial with the most skips also had the worst group lag. All trials are included. A useful next control would hold issue lag low independently of the server and measure the distribution of time waiting for the three acknowledgments.

## Reproducing the trials

The 116 trials ran on a shared x86-64 Linux 6.18.64 VM with nine virtual CPUs. They used Bazel 9.3.1, Rattle `3237c1496` with `--define checked=take` and Collector 0.167.0 with `GOMAXPROCS=1`. The [benchmark instructions](../LOAD.md#export-transport-comparison) describe the builds and checks. From the repository root, run `python3 tests/sessions.py FILE --cpus 5 3 4` with one `--server LABEL=/absolute/path/to/binary` per label in the listed order and the options in the last column. Use a new JSONL file each time. Read it with `python3 tests/sessions.py FILE --read`.

| Run | Server labels | Options |
|---|---|---|
| trace160 | before reader hot | `--widths 4 --groups 120 --cycles 1 --timestamps` |
| plain160 | before reader | `--widths 4 --groups 160 --cycles 3` |
| local160 | reader twin | `--widths 4 --groups 120 --cycles 2 --modes local --timestamps` |
| isolated160 | before reader | `--widths 4 --groups 160 --cycles 3 --timestamps --one-group` |
| windows | before reader guarded | `--widths 4 --groups 140 --cycles 1 --timestamps --one-group` |
| paced | reader reuse hot | `--widths 16 --interval-us 12500 --groups 300 --cycles 1` |
| pressure | reader reuse hot | `--widths 32 --interval-us 10000 --groups 500 --cycles 1` |
| fullconfirm | reader guarded | `--widths 32 --interval-us 10000 --groups 1000 --cycles 3` |

Each log records the executable hashes. The first timestamped runs preceded client thread timing. Group windows were added for the final 160/s run.

| Label | Source | SHA-256 of measured server |
|---|---|---|
| before | [Original](https://github.com/by77er/rattle-observability/commit/251d3aa1bdd0665820da00d91a8e7dd24a8f533a) | `1746e868c6350e341f8c3b60962ff4b033ac26ae7dc696d8c4778165beb0663b` |
| reader, twin | Fixed reader at `5e6c39b` | `4e252c57710e2e4e571bc0961e7e14ec99e537d470e3a596e59603aef63c2746` |
| reuse | Fixed reader with just `examples/server/src/publish.rt` from `251bd5b` | `27391e15bfebce368808df6f67e3c7082b11390c0c0983d045115ab80526349f` |
| hot | Fixed reader with just the guarded worker, replacing both `!session.requests.accepts_new_streams()` checks with `session.requests.is_over()` | `91ed7ebf715fc5aaa2d2425c1ef353e79135d36fb79a82c707d65e2e70d76e08` |
| guarded | Full-batch experiment including the stream admission check | `72211b44792c9ab27d2adda02d6029070f27312a695dfffb2923afe850289805` |
