# Tuning

Start with the defaults of the executable. Change a parameter only when the
[dashboard](monitoring.md) shows the symptom it addresses, and change one at a
time. All effective values are exported as `metricq_db_config{parameter=…}`,
so the dashboard draws them next to the measured values.

## Symptom → parameter

| Symptom (dashboard panel / metric) | Likely cause | What to change |
| --- | --- | --- |
| **Backpressure** = 1, `ingest_backpressure_events_total` rising, RabbitMQ queue grows | WAL or ingest memory limit reached: checkpoints too slow or S3 down | Check *Checkpoint errors* and *Object store → Errors* first. If S3 is healthy: raise `wal_high_bytes`/`wal_hard_bytes` (disk) or `ingest_memory_limit_bytes` (memory). |
| *Deliveries per fsync* p50 ≈ 1 while samples/s is high | batches too small, fsync-bound | Raise `ingest_prefetch` (default 400; single-sample deliveries need several hundred per fsync). |
| *Deliveries per fsync* p95 = prefetch and backpressure events | batches reach the ingest memory limit | Lower `ingest_prefetch` or raise `ingest_memory_limit_bytes`. |
| *WAL fsync latency* p99 > 10 ms | slow WAL disk | Move the WAL to an SSD; batching (prefetch) amortizes it. |
| Many *Checkpoints by trigger* `wal`/`object_target` per minute, *Blocks written* mostly `partial` | holding disabled or too small | Enable/raise `hold_max_age_seconds`; check `hold_memory_bytes`. |
| Checkpoints `hold_budget`, *Held memory* at the hold budget | held set larger than `hold_memory_bytes` | Raise `hold_memory_bytes` (and `ingest_memory_limit_bytes` above it) if memory allows. |
| *Oldest held stream* sawtooth reaches `hold_max_age_seconds`, `hold_age` checkpoints | normal | — Increase `hold_max_age_seconds` to reduce fragments further; costs replay time and memory. |
| *Checkpoint duration* p95 grows | S3 PUT latency, many streams | Check *Request latency*; larger `checkpoint_unsaved_bytes` makes fewer, larger checkpoints. |
| *Fragmentation* (small blocks) keeps rising, *Blocks in and out* flat | compaction cannot keep up | Raise `compaction_io_bytes_per_second`, `compaction_cycle_max_seconds`; lower `compaction_cycle_interval_seconds`; reduce fragment creation via holding. |
| *Jobs*: `catalog budget` events | inventories of mixed objects are large | Usually self-adjusting (*source-object limit* drops). Persistent: holding reduces mixed objects. |
| *Compaction job pending* stays 1, *Last successful job* grows | jobs fail repeatedly | Look at the logs (`compaction failed`) and *Object store → Errors*. |
| *Stored bytes*: dead share high and not shrinking | reclamation too slow or disabled | Lower `compaction_reclaim_dead_fraction` (more rewriting) or raise the rate limit. |
| Cold queries slow, many GETs per query | fragmented layout | Ensure locality is enabled; raise `compaction_output_object_bytes` for larger full sections; give compaction more rate. |
| `query_errors_total`: "would exceed query_max_response_bytes" | client requests too many points for one AMQP message | Ask clients for aggregate levels (larger `interval_max`); raising the limit needs a larger RabbitMQ `max_message_size`. |
| `query_errors_total`: "query memory" | large concurrent queries | Raise `query_memory_bytes` if memory allows. |
| Process memory high | held records, caches | Lower `hold_memory_bytes`, `ingest_memory_limit_bytes`; see [Sizing](sizing.md#memory). |

## Parameters by area

### Ingestion

- **`ingest_prefetch`** — upper bound of deliveries per WAL fsync. Too small: one fsync
  per few deliveries, throughput bound by disk latency. Too large: a batch
  alone can exceed the ingest memory limit and forces an inline checkpoint.
  Measured optimum 50–200 for 500-sample chunks.
- **`ingest_memory_limit_bytes`** — memory for records not yet in blocks. Reaching it
  refuses deliveries (backpressure) until a checkpoint frees memory.

### Queries

- **`history_concurrency`** — history requests served at once (one AMQP
  consumer each). A query spends most of its time waiting for S3 GETs and
  holds no engine lock meanwhile, so more consumers overlap those waits.
  Too few: requests queue behind each other, and a burst of many requests
  delays every interactive query behind it. Too many: no gain once the CPU
  is busy; `query_memory_bytes` bounds the memory of concurrent queries
  either way. Measured in `measurements/history-concurrency-2026-11-25.md`.

### WAL

- **`wal_target_bytes`** — a checkpoint starts when the active segment reaches
  it. Lower: more frequent, smaller checkpoints, less replay after a crash.
- **`wal_high_bytes`** — ingestion stops above it. The difference to the target
  is the buffer for slow or failing checkpoints: at *R* bytes/s of WAL, the
  database rides out about (high − target) / *R* seconds of S3 outage before
  pushing back to RabbitMQ.
- **`wal_hard_bytes`** — absolute bound, must fit on the WAL disk.

### Checkpoints and holding

- **`checkpoint_unsaved_bytes`** — records that exist only in the WAL (not in blocks,
  not in held deltas) trigger a checkpoint at this size. Larger: fewer
  checkpoints and manifests, more replay.
- **`hold_max_age_seconds`** — maximum time a stream is kept in memory before being
  written as a partial block. The main lever against fragmentation: fragments
  per hour ≈ active streams × 3600 / `hold_max_age_seconds`. Costs memory (records of
  the last `hold_max_age_seconds` of slow streams) and delta traffic.
- **`hold_memory_bytes`** — memory budget for held records. Exceeding it writes the
  largest streams early. Size it above the steady-state held set (see
  *Held memory*).
- **`hold_expiry_interval_seconds`** — groups age-triggered checkpoints; larger
  values mean fewer checkpoints, streams are written up to this much later.

### Compaction

- **`compaction_cycle_interval_seconds`**, **`compaction_cycle_max_seconds`** — how often and how long
  compaction runs. Duty cycle ≈ cycle_max / cycle_interval.
- **`compaction_io_bytes_per_second`** — rate limit of maintenance I/O, protects S3 and
  queries. The main lever for compaction throughput.
- **`compaction_job_max_blocks`**, **`compaction_job_max_bytes`** — job size. Larger jobs amortize the
  per-job metadata cost; each job takes a catalog snapshot and one publication.
  The block limit must let a job fill `compaction_output_object_bytes`: with
  compacted blocks of about 3 KB, 512 blocks write at most about 1.5 MB, so
  repacking can neither build a full section nor fill an output object; the
  object count then grows steadily.
- **`compaction_merge_cooldown_seconds`** — do not merge objects younger than this; avoids
  re-merging a growing tail repeatedly.
- **`compaction_output_object_bytes`** — output pack size. Larger packs mean fewer objects; a pack
  is deleted only when all its blocks are dead.
- **`compaction_reclaim_dead_fraction`** — rewrite objects with at least this share of dead bytes.
  Lower reclaims space sooner at the price of more copying.
- **`compaction_locality_fan_in`**, **`compaction_locality_disabled`** — let the
  contiguous sections of a metric level grow geometrically until they are cut
  into full objects of `compaction_output_object_bytes`, so a
  `FLEX_TIMELINE` query needs few GETs.
  The fan-in is the least number of sections merged at once. A larger fan-in
  rewrites data less often but leaves more sections per stream;
  a larger `compaction_output_object_bytes` gives larger full sections.

## Reading the fragmentation panels

`storage_small_blocks` counts every block below 1024 records. It splits into
`storage_tail_blocks`, the open suffix of each stream (its newest partial
blocks that together still fit into one block: a tail that only new records
fill, a coarse level may take days to years, plus a small new block whose merge
with a large tail is deferred for up to an hour), and
`storage_fragment_blocks`, small blocks inside a stream, which are compaction
work. Tails around the number of streams are healthy. Fragments should stay
near zero; a steady rise means compaction falls behind. `checkpoint_blocks_total{size="partial"}` is the
inflow of new partial blocks; `compaction_input_blocks_total −
compaction_output_blocks_total` is the outflow.

`storage_data_sections` counts contiguous sections: runs of consecutive blocks
of one metric level stored back to back in one object. A query reads each
section with one range request, so the count is the number of requests needed
to read every stream in full. `storage_fragmentation_ratio` relates it to one
section per stream (`storage_streams`) plus one per
`compaction_output_object_bytes` of data. About 1 is ideal; the open tail of
each stream adds up to one more section per stream, and the newest sections of
each stream, not yet full, add a few more, so values up to about 2–3 are healthy for
many small streams. Sections per stream grow with history, the ratio should
not: a steady rise means locality compaction falls behind. A database created
before this statistic counts it once at startup, pausing publication for one
catalog pass.

### Compaction throughput and metadata

`compaction_continuous=true` wakes the background worker after a successful
checkpoint and resumes a remaining backlog after the cycle start window.
The default is false. Enable it when the idle interval limits backlog removal;
the shared I/O limiter remains active across consecutive cycles. WAL pressure,
a due checkpoint, interrupted jobs, no useful work and cancellation stop the
continuation. More CPU time can then be spent on maintenance; check query and
ACK latency as well as completed jobs.

The compactor shares a 32 MiB decoded catalog LRU across phases, prefetches
known needed index pages with coalesced checked ranges, and publishes several
consecutive metric/level sections per locality job within the same source
budgets. Merge compression uses at most eight workers inside the single
coordinator. It never groups by time windows.

With a positive merge cooldown, a partial block with at least 256 records gains
at least 25% before another merge. A prefix that cannot fit its next block is
finished immediately. Sparse tails become eligible after at least one hour
(or four cooldown periods, whichever is greater) without newer source data.
Zero cooldown keeps aggressive consolidation. This limits repeated tail writes,
while allowing a query to temporarily read additional fragments.

Large catalog inventories use immutable pages of up to 128 descriptors. Editing
a few blocks no longer rewrites the complete inventory, but may increase PUT
count. Inventory packs upload through a bounded pipeline with at most four
in-flight PUTs. Preparation and staging-key registration stay serial; no pack
shares inventory pages between owners. Normal packs target 4 MiB, so four
uploads plus the currently prepared pack retain roughly 20 MiB of encoded
payload; buffer capacity and encoding scratch use additional memory. A single
exceptional page may reach 32 MiB; this is a per-pack limit,
not a total memory limit. Errors cancel the queue, join all workers and prevent
publication; failed PUTs are not retried. The catalog is written only after all
inventory uploads succeed. Partly live metadata packs are retained until their
last page is retired.
The throughput measurement (`measurements/compaction-throughput.md`) records
both bytes and requests; it is a local S3 fragmentation fixture, not a sustained
production capacity guarantee.

The inventory upload comparison (`measurements/inventory-upload-pipeline.md`)
measures the four-slot pipeline separately: catalog-phase latency decreases,
while total local compaction/GC time remains effectively unchanged.

Data blocks use a versioned binary codec with zstd: fastest at checkpoints,
best when compaction rewrites them (see
[storage layout](../architecture/storage-layout.md#dataindex-block-codec)).
Index pages use gzip BestSpeed.
Fixed fields avoid per-block Gob schemas; full raw blocks can still
be slightly larger. See the codec measurements (`measurements/binary-block-codec.md`)
for allocation, byte-volume and compaction results.
