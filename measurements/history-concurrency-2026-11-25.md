# History concurrency and S3 latency, 2026-11-25

The database served eight history requests at once (metricq-go's default
`HistoryPrefetch`), each consumer waiting for its query's S3 GETs before taking
the next request. [raw-burst-2026-11-23](raw-burst-2026-11-23.md) and
[pika-blocklist-2026-11-25](pika-blocklist-2026-11-25.md) showed that bursts
of requests spend most of their time in that queue, not in the database.
Queries hold no engine lock while they read, so more consumers can overlap
their GET waits. This measures `--history-concurrency` 8, 32 and 64, each
against the local RustFS as it is and with 20 ms added to every GET
(`--s3-get-delay`, closer to a remote store).

Same laptop and development stack as before. The database was rebuilt with
the change and restarted for every configuration, so the first pika check of
each runs on cold caches; the second repeats it with the index pages cached.
The runner is [run-matrix.sh](history-concurrency-2026-11-25/run-matrix.sh)
with [override.yml](history-concurrency-2026-11-25/override.yml); the log is
[run.log](history-concurrency-2026-11-25/run.log), CSVs and counter snapshots
are next to it.

- **pika check**: 1102 two-second `AGGREGATE` requests in six groups, all
  requests of a group at once ([pika-blocklist.go](pika-blocklist-2026-11-25/pika-blocklist.go)).
- **raw burst**: one day of raw values (`FLEX_TIMELINE`, 86,400 points) for
  each of 1000 metrics at once ([raw-burst.go](raw-burst-2026-11-23/raw-burst.go)).

Wall time of the whole check or burst, database time per request (p50) in
parentheses:

| GET delay | Concurrency | pika, cold | pika, warm | raw burst | raw burst: probe wait max |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0 | 8 | 2.18 s (12 ms) | 1.09 s (7 ms) | 11.2 s (75 ms) | 10.1 s |
| 0 | 32 | 1.83 s (43 ms) | 0.88 s (20 ms) | 11.9 s (254 ms) | 10.8 s |
| 0 | 64 | 1.68 s (78 ms) | 0.69 s (20 ms) | 10.4 s (419 ms) | 9.2 s |
| 20 ms | 8 | **10.57 s** (75 ms) | 3.42 s (25 ms) | 12.2 s (90 ms) | 11.1 s |
| 20 ms | 32 | **2.59 s** (62 ms) | 1.00 s (27 ms) | 10.5 s (241 ms) | 9.4 s |
| 20 ms | 64 | **2.25 s** (103 ms) | 0.69 s (32 ms) | 9.6 s (382 ms) | 8.5 s |

No errors and no client timeouts in any run. The database used at most
1.24 GiB.

- **Small requests waiting for S3 overlap well.** With 20 ms per GET, a cold
  pika check (up to three GETs in sequence per request) took 10.6 s with
  eight consumers and 2.6 s with 32; the barnard group alone went from 7.0 s
  to 1.5 s. 64 consumers gain another 13 %. Without the delay the gain is
  small (2.18 → 1.68 s), since the local store answers in about a
  millisecond and there is little waiting to hide.
- **Large requests do not.** The raw burst stays at 10-12 s in every
  configuration: decoding and encoding 86 million points is CPU work, and
  database, RustFS, RabbitMQ and the client share the laptop's eight cores.
  More consumers only stretch each request's database time (75 → 419 ms).
  Interactive queries still wait behind the whole burst (probe wait
  8.5-11 s), so more concurrency does not address that; it needs a limit on
  how many consumers expensive requests may take.
- 32 is the new default: it takes most of the gain at 20 ms, and
  `query_memory_bytes` (512 MiB) fits about 23 raw day queries of 22 MB
  anyway.

The S3 client now keeps up to 256 idle connections to the endpoint instead
of the SDK's 10, so bursts of concurrent GETs reuse connections. Its effect
was not measured separately; against the local RustFS over plain HTTP it
would be small.
