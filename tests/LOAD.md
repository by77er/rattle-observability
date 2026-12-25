# Measuring the example server

Use Linux, the [integration prerequisites](../README.md#check-the-integration) and a built server. Run from the repository root on a quiet machine. Use a new output path for each experiment.

```sh
python3 tests/load.py run.jsonl
python3 tests/load.py run.jsonl --read
```

The experiment starts a fresh server for each trial. It runs with collection disabled, local metrics only, a real loopback Collector and a loopback listener that accepts no application data. To compare export implementations, pass `--reference /absolute/path/to/server` during collection. This adds the supplied executable as a fifth mode using a real Collector. Use the same toolchain, routes, queue size and socket settings for both builds.

The four modes run in four balanced orders. With five modes there are ten orders, including reversals. Each mode appears equally often at each position. Each ordered pair of distinct modes is adjacent equally often. The JSON lines preserve the order and the hash of each executable.

## Workload and checks

Each trial establishes one HTTP/2 connection with a scrape. The client then offers four requests every 25 ms for 50 groups, or 160 requests per second. It writes each group together and requests a quick TCP acknowledgment after each read. When stream credit runs out, it waits and keeps the original schedule. Every application reply must be an empty 204. The final scrape must agree with the expected count and show no resets or missed observations.

For a healthy Collector, the test decodes all three output files after shutdown. It checks that every admitted event has a distinct trace and span pair and that the sets of pairs agree across signals. It counts length-prefixed protobuf records, one per signal request in this Collector configuration. A stalled listener must cause both skipped detail and a reported failure. Unfinished batches can still be pending when the trial ends.

## Reading the measurements

- `latency_ns` measures each response from the start of group construction through client decoding. It includes client and network costs. Requests are in issue order.
- `lag_ns` measures each group's delay from its scheduled release. To include waiting, add the corresponding group delay to each request. The reported lag p99 is the largest of 50 delays. The response p99 uses the nearest rank, the 198th of 200 sorted samples.
- `cpu_ticks` covers user and system time of the server during the request interval, excluding any later drain. Divide by `ticks_per_second`. Short runs can round to zero. `peak_kib` is the process high water mark at the end of traffic.
- `skipped` counts details omitted before export. `failed` is the upper bound reported so far. A stalled export may incur further failures. `batches` gives the number of items in each Collector record for healthy receivers.

Use the raw groups to assess scheduling noise. A single offered rate, loopback networking and short trials cannot establish saturation throughput, production overhead or a tail-latency guarantee.
