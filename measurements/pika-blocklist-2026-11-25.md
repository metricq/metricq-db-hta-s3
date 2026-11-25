# pika-server's MetricQ availability check, 2026-11-25

Before every post-processing run (cron, `0 2 * * *` in pika's config
template), pika-server builds a block list of nodes without MetricQ data
(`MetricqBlockList.build`, `src/post_processing/job_energy.py:150-215`). It
sends one `AGGREGATE` request (no `interval_max`) per node power metric, all
over the same fixed two-second window from `metricq.json` (`checkclient`,
1729851998..1729852000, 2024-10-25 10:26:38-40 UTC), with the Python client's
`history_aggregate(..., timeout=20)` and no retry; a timeout blocks the node.
Partitions are checked one after the other, the nodes of a partition all at
once (`asyncio.gather`): alpha 39, barnard 720, capella 154,
capella-interactive 2, julia 1, romeo 186, 1102 requests in all.

[pika-blocklist.go](pika-blocklist-2026-11-25/pika-blocklist.go) does the same
against the development database (`50733d3`, local RustFS, same laptop as
[raw-burst](raw-burst-2026-11-23.md)): the six groups in that order, all
requests of a group at once, a two-second `AGGREGATE` at 10:26:38 UTC of a day
early in the history (two points per reply), 20 s client timeout. Request
*i* uses `load.hta-s3.m(i mod 1000)`; the 102 requests beyond the 1000 load
metrics reuse a metric with the window one day earlier. Like the Python
client, a request that times out stays in the queue. The probe of the
raw-burst report runs alongside (one-hour `AGGREGATE_TIMELINE` of a random
metric, 1000 intervals, every second).

| Run | Window | Wall time | Latency p50 / p90 / max | DB time p50 / p90 / max (sum) | Queue wait p50 / max | Probe during check | Range GETs data / index | Errors / timeouts |
| --- | --- | ---: | --- | --- | --- | --- | --- | --- |
| 1 | 2026-10-13, cold | 2.31 s | 412 / 1304 / 1551 ms | 13.9 / 21.9 / 45.5 ms (16.5 s) | 399 / 1534 ms | 684 ms (DB 16 ms) | 1108 / 1978 | 0 / 0 |
| 2 | as run 1, repeated | 1.04 s | 151 / 436 / 609 ms | 6.2 / 10.6 / 26.0 ms (6.6 s) | 144 / 599 ms | 56 ms (DB 7 ms) | 860 / 0 | 0 / 0 |
| 3 | 2026-10-27, cold | 1.86 s | 331 / 1020 / 1211 ms | 10.7 / 16.6 / 38.5 ms (13.0 s) | 317 / 1196 ms | 305 ms (DB 15 ms) | 1104 / 1099 | 0 / 0 |

Queue wait is latency minus database time. The barnard group (720 requests)
takes 1.58 / 0.62 / 1.22 s of the wall time. Probe before the check:
11-18 ms p50. Replies are a few dozen bytes; the database container stayed at
0.86-0.90 GiB. CSVs: [run 1](pika-blocklist-2026-11-25/check-run1.csv),
[run 2](pika-blocklist-2026-11-25/check-run2.csv),
[run 3](pika-blocklist-2026-11-25/check-run3.csv), probes and
`metrics-run*-before/after.txt` snapshots next to them.

- The check is not heavy: 1102 tiny requests, one data range GET each and one
  to two index GETs when cold. Its cost is the count, not the volume.
- The sum of database time divided by the wall time is 7.1 / 6.3 / 7.0: the
  eight history workers are busy throughout. 720 requests at 14 ms on eight
  workers are 1.26 s, close to barnard's 1.58 s. 97 % of each request's
  latency is waiting in the queue behind the rest of its partition.
- A probe that arrives during the barnard group waits for it (684 ms, of
  which 16 ms in the database). Other users see a short stall once a night,
  not overload.
- Cold index pages double the database time per request (run 1 vs 2). Since
  pika asks for the same window every night, the pages are warm only if the
  cache keeps them for a day.
- The 20 s timeout is far away here. It is reached when the last request of
  barnard waits 20 s, i.e. at about 20 s × 8 / 720 ≈ 220 ms of database time
  per request. On remote S3, with a data and up to two index GETs per cold
  request, a GET latency of 70-100 ms would get there; nodes at the end of the
  queue are then blocked for the night although their metric exists.
- A window without data returns a one-aggregate reply with count 0 (checked
  with three requests at 2026-09-01), which pika counts as available. Only a
  metric no database answers for times out and is blocked.

Reproduce (from the repository root; `-scale` and `-max-inflight` change the
group sizes and cap concurrency within a group):

```sh
export TMPDIR=$HOME/.cache/claude-tmp
go build -o $TMPDIR/pika-blocklist measurements/pika-blocklist-2026-11-25/pika-blocklist.go
cd measurements/pika-blocklist-2026-11-25
systemd-run --user --scope -q -p MemoryMax=2G -p MemorySwapMax=0 $TMPDIR/pika-blocklist \
  -snap metrics-run1 -out check-run1.csv -probe-out probe-run1.csv
# run 3: -start 2026-10-27T10:26:38Z
```
