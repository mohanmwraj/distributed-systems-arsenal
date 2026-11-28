# Migration engine: architecture and tuning guide

How the Phase 2 pipeline is built, why, and how to operate it at terabyte scale on Google Cloud
Dataflow. Sections 5 to 7 are the tuning guide: OOM errors, hot keys, and exactly-once
semantics. For build and run instructions, see [README.md](README.md).

## Contents

1. [What the pipeline guarantees](#1-what-the-pipeline-guarantees)
2. [Topology](#2-topology)
3. [Data contracts](#3-data-contracts)
4. [Windowing and late data](#4-windowing-and-late-data)
5. [Tuning Dataflow for OOM errors](#5-tuning-dataflow-for-oom-errors)
6. [Hot keys and data skew](#6-hot-keys-and-data-skew)
7. [Exactly-once processing semantics](#7-exactly-once-processing-semantics)
8. [Backpressure and throttling](#8-backpressure-and-throttling)
9. [Dead-letter queue and replay](#9-dead-letter-queue-and-replay)
10. [Distributed tracing](#10-distributed-tracing)
11. [Operating the job](#11-operating-the-job)
12. [Design decisions and alternatives](#12-design-decisions-and-alternatives)
13. [What is and isn't verified](#13-what-is-and-isnt-verified)

---

## 1. What the pipeline guarantees

| Guarantee | Mechanism | Where |
|---|---|---|
| Every valid record reaches Cloud SQL exactly once in effect, however often Dataflow retries | Idempotent upsert keyed on `(shard_id, record_id)`, with content-hash and event-time guards | `MigratedRecordsTable` |
| Every valid record is published to Pub/Sub at least once, with a key consumers dedupe on | Deterministic `record_id` attribute | `PubsubSink` |
| No record is dropped for lateness | The record path stays in the global window; only statistics are windowed | `MigrateRecords` |
| Window statistics converge on the correct total despite retries, reordering and late panes | Accumulating panes plus a pane-index guard in the upsert | `WindowedStats`, `WindowStatsTable` |
| Bad data never stalls the job | Every DoFn routes deterministic failures to a dead-letter output; nothing throws on bad input | `DeadLetter.TAG` |
| Database load is bounded whatever the worker count | Writes are keyed by writer shard: connections ≤ `min(writerShards, workers × poolPerWorker)` | `CloudSqlSink` |
| A saturated database stops autoscaling instead of feeding it | Backoff time is reported on Beam's throttling counter | `CloudSqlWriteFn` |
| One record can be followed end to end | W3C `traceparent` carried in every element, Pub/Sub message, SQL row and dead letter | `tracing/` |

---

## 2. Topology

Every step has an explicit, stable name. Dataflow matches steps by name on `--update`, so the
names below are part of the job's compatibility contract.

```
ReadDatasets                      MatchFiles → OpenFiles → ReadLines   (once, or watch every 60 s)
  │
Migrate  (pure core: no I/O, fully testable under TestPipeline)
  ├─ ParseJson ─────────────────────────────────────────────────────────▶ dead letters  PARSE
  ├─ TransformPayloads ─────────────────────────────────────────────────▶ dead letters  TRANSFORM
  ├─ RecordsInGlobalWindow
  │     ├─▶ WriteRecordsToCloudSql   IntoGlobalWindow → KeyByWriterShard
  │     │                            → BatchPerShard → Upsert ───────────▶ dead letters  CLOUD_SQL_WRITE
  │     ├─▶ PublishRecordsToPubsub   ToPubsubMessage → Publish
  │     └─▶ WindowedStats            KeyByKindAndCategory → WindowByEventTime
  │                                  → CombinePerKey (hot-key fan-out) → AttachWindowAndPane
  │             └─▶ WriteWindowStatsToCloudSql ─────────────────────────▶ dead letters  CLOUD_SQL_WRITE
  └─ FlattenDeadLetters
FlattenAllDeadLetters → WriteDeadLetters   GCS JSONL (+ optional Pub/Sub alert topic)
```

**Why the I/O sits at the edges.** `MigrateRecords` takes lines and returns records,
statistics and dead letters. All business logic (parsing, validation, normalization,
windowing, triggers) runs in unit tests with in-memory input and `TestStream`, without GCP.
`MigrationPipeline.build` attaches the sinks.

**Why both sinks consume the same PCollection.** Cloud SQL and Pub/Sub are written in
parallel from `records`, not chained. Section 7.5 explains why chaining would lose messages.

**Fusion.** Dataflow fuses `ParseJson → TransformPayloads → KeyByWriterShard / ToPubsubMessage /
KeyByKindAndCategory` into one stage, so a record crosses no network between them. The fusion
breaks are the reshuffle inside `TextIO.readFiles` (it spreads file byte ranges across
workers), `GroupIntoBatches` (keyed state), `Combine.perKey` (shuffle) and the dead-letter
window or write.

---

## 3. Data contracts

### 3.1 Input: Phase 1 JSONL

Phase 1 (`agentic-service`) writes one JSON object per line to
`gs://<bucket>/synthetic/<jobId>/dataset.jsonl`. `JsonlDatasetSink` stamps each line with an
envelope:

```json
{"schemaVersion":1,"datasetId":"<jobId>","generatedAt":"2026-11-28T15:15:34.655Z",
 "kind":"algorithm_edge_case","id":"163edd57-ade4-3557-b8a8-922797cd4b9d", ...record fields...}
```

| Version | Envelope | Event time | Handling |
|---|---|---|---|
| v0 (legacy) | No `schemaVersion`, `datasetId` or `generatedAt` | Inferred from processing time, flagged `event_time_inferred` | Migrated. Its window statistics are approximate. |
| v1 | All three present | `generatedAt` | Migrated |
| v2 and later | n/a | n/a | Dead-lettered `UNSUPPORTED_SCHEMA_VERSION`, replayed once the parser learns the version |

The parser rejects rather than guesses. `id` must be a canonical UUID; Phase 1 issues
name-based UUIDv3 values, which are deterministic for a seed. The contract is tested from
both sides: Phase 1's generator test asserts the envelope on every line, and Phase 2's parser
tests assert each rejection rule. A run of real Phase 1 output (4,000 lines, both kinds)
through the bundled jar produced 4,000 transformed records and zero dead letters.

### 3.2 Output: Cloud SQL (PostgreSQL)

Schema: [`sql/V1__migration_target.sql`](sql/V1__migration_target.sql).

- **`migrated_records`**: `PARTITION BY LIST (shard_id)` into 64 partitions `p00..p63`, with
  primary key `(shard_id, record_id)`. `shard_id = floorMod(SplitMix64(uuid.msb ^ uuid.lsb), 64)`
  is computed in the pipeline (`Sharding`). It is a storage contract, pinned by golden-value
  tests: changing it would route a replayed record to a different partition and duplicate it.
  The writer checks the live partition count at startup (`SchemaGuard`) and refuses to run on a
  mismatch.
- **`record_window_stats`**: one row per `(window_start, window_end, kind, category)`, with
  `pane_index`, `pane_timing`, `is_final` and the owning `pipeline_job`. It is range-partitioned
  on `window_start` with a default partition at `fillfactor 70`, which leaves room for HOT
  updates because panes rewrite the same rows.

Partitioning matters at this scale for three reasons:

- Each writer shard covers whole partitions, so a batch touches one partition's indexes.
- Autovacuum works per partition, so each partition is vacuumed in less time.
- Partitions can be detached or archived independently.

### 3.3 Output: Pub/Sub

- **Body:** the migrated record as JSON with alphabetical keys, including the `content` document.
- **Attributes:**
  - `record_id` (dedupe key)
  - `content_hash` (skip unchanged content)
  - `kind`
  - `schema_version` (target schema, currently 2)
  - `traceparent`
  - `event_ts`: the event time, used as the timestamp attribute so downstream Beam jobs get
    event-time watermarks.
- **Ordering:** no ordering keys, so consumers must not assume order. `event_ts` and
  `content_hash` are enough to implement last-writer-wins.

### 3.4 Output: dead letters

```json
{"stage":"PARSE","errorType":"MALFORMED_JSON","errorMessage":"Unexpected character ...",
 "payload":"{broken json","payloadTruncated":false,"payloadSha256":"3f93...","recordId":null,
 "traceparent":null,"pipelineJob":"migration-batch-...","failedAt":"2026-11-28T15:06:36.577Z"}
```

Section 9 covers stages, error types and replay.

---

## 4. Windowing and late data

### 4.1 Two paths, two semantics

| Path | Window | Late data | Why |
|---|---|---|---|
| Records → Cloud SQL, Pub/Sub | Global | Never dropped | A migration must move every record, however late. |
| Statistics → `record_window_stats` | Event-time FIXED (default 5 min) or SLIDING (size, period) | Accepted for `allowedLateness` (120 min), then dropped *from statistics only* | Analytics need bounded state and a definite "complete" answer. |

The Cloud SQL sink also re-windows its input into the global window before `GroupIntoBatches`.
That transform is stateful, and a stateful DoFn drops elements whose window has already
expired. In the global window nothing expires, so even the final pane of a late statistics
window is written.

### 4.2 Trigger (streaming)

```java
Window.into(FixedWindows.of(size))            // or SlidingWindows.of(size).every(period)
    .triggering(AfterWatermark.pastEndOfWindow()
        .withEarlyFirings(AfterProcessingTime.pastFirstElementInPane().plusDelayOf(30s))
        .withLateFirings(AfterProcessingTime.pastFirstElementInPane().plusDelayOf(60s)))
    .withAllowedLateness(120 min, ClosingBehavior.FIRE_ALWAYS)
    .withOnTimeBehavior(OnTimeBehavior.FIRE_ALWAYS)
    .accumulatingFiredPanes()
```

| Pane | When | `pane_timing` | Purpose |
|---|---|---|---|
| Early | Every 30 s while data arrives | `EARLY` | Provisional numbers within seconds |
| On-time | Watermark passes window end, always emitted | `ON_TIME` | A definite "watermark complete" row, even with no new data |
| Late | 60 s after the first late element, coalesced | `LATE` | A burst of late records costs one upsert, not one per record |
| Final | Window expires (end + allowed lateness), always emitted | `LATE`/`ON_TIME`, `is_final = true` | Consumers know the number will never change again |

**Accumulating, not discarding.** Each pane carries the window's full total. With the
pane-index guard (section 7.4), the stored row converges on the right total whatever the
order or duplication of writes. Discarding mode would need additive upserts
(`count = count + ?`), which double-count on every retry.

In batch mode the watermark jumps to the end once input is exhausted. Each window then fires
exactly once, complete, with pane index 0.

### 4.3 Event time and why allowed lateness is 120 minutes

`ParseJsonFn` emits each record with `outputWithTimestamp(generatedAt)`. In streaming, the
file-watch source stamps elements with the time it discovered the file. A Phase 1 job writes
`generatedAt` values over its whole runtime and finalizes the GCS object only at the end. So a
file's records arrive backdated by up to the job's duration, plus up to one poll interval.

- Backdating an output timestamp needs the deprecated `getAllowedTimestampSkew` override. The
  override is deliberate and documented in `ParseJsonFn`.
- Phase 1 does not cap job duration. The 120-minute default assumes jobs finish within about an
  hour and leaves roughly 2× headroom. If you run longer generation jobs, raise it.
- Data later than allowed lateness is counted by Dataflow as dropped due to lateness, in the
  statistics branch only. The record is still migrated.

**Tuning rule:** set `allowedLatenessMinutes` ≥ (longest producer job) + `watchIntervalSeconds`
+ the slowest expected upload. More lateness costs state: every open window is kept for
`size + allowedLateness`. With FIXED 5-minute windows and about 30 keys, that is trivial. With
SLIDING windows, multiply by `size / period`.

---

## 5. Tuning Dataflow for OOM errors

### 5.1 Where worker memory goes

A Dataflow Java worker runs one JVM per VM. Its heap is shared by:

```
heap ≈ harness threads × per-thread working set      (elements in flight, batches, parse trees)
     + per-JVM shared state                          (connection pool, tracer, caches)
     + runner buffers                                (shuffle and GBK buffers when not offloaded)
```

Batch workers run one harness thread per vCPU by default. Java streaming workers default to
hundreds of threads, because most streaming threads wait on I/O. More threads means more
elements in flight at once. That is why the streaming deploy caps the thread count (section
5.4).

### 5.2 This pipeline's per-thread budget

Every unbounded quantity has an explicit bound:

| Holder | Bound | Approximate worst case per thread |
|---|---|---|
| Source line | `maxLineChars` = 1 MiB chars; longer lines are dead-lettered before parsing | 2 MiB (UTF-16) |
| Jackson tree for one line | Bounded by the line; nesting depth ≤ 64 (`Json.MAPPER`) | about 5–10 MiB for a 1 MiB line |
| Canonical content and hash | One copy of the content | 2 MiB |
| SQL batch | `sqlBatchSize` 500 rows **and** `sqlBatchBytes` 4 MiB (weighed as UTF-16) | about 4 MiB of rows, plus about 4–8 MiB of driver encoding and rewritten statements |
| Pub/Sub message | One record; the 10 MB Pub/Sub limit is never approached because of `maxLineChars` | about 2× the record |

Typical Phase 1 lines are under 1 KB, so normal per-thread usage is in kilobytes. Even the
worst case, about 30 MiB per thread, is small:

- Batch, n2-standard-8 (32 GB): 8 threads × 30 MiB ≈ 240 MiB.
- Streaming, n2-highmem-4 (32 GB): 64 threads × 30 MiB ≈ 2 GB.

These are estimates from data sizes, not measurements. Section 5.3 shows how to measure.

Shared state is bounded too:

- One Hikari pool per JVM (`DataSources`, ≤ `sqlMaxPoolSizePerWorker` = 4 connections), never
  one per DoFn instance.
- One OpenTelemetry SDK per JVM, with a `BatchSpanProcessor` queue of 8,192 spans. It drops
  spans when full rather than growing.

### 5.3 Diagnose before tuning

| Symptom | Where | What it usually means |
|---|---|---|
| `java.lang.OutOfMemoryError` in worker logs, worker restarts, work items retried | Cloud Logging, job page | Heap exhausted: find out by what |
| "Shutting down JVM after N consecutive periods of measured GC thrashing" | Worker logs | Heap nearly full; GC can't keep up (a slow OOM) |
| Memory utilization near 100% on a few workers only | Job metrics → memory | Skew: a hot key or a giant element (section 6) |
| Batch job fails after 4 attempts of one work item | Job page | The same input OOMs every time: a giant element or GBK materialization |

The deploy script already sets `dumpHeapOnOOM=true` and
`saveHeapDumpsToGcsPath=gs://$BUCKET/migration/heapdumps/$JOB`. An OOM leaves a heap dump in GCS
instead of a restart loop. Open it in Eclipse MAT or VisualVM and look at the dominator tree:
the biggest retained objects name the culprit.

To profile CPU and heap continuously, add
`--dataflowServiceOptions=enable_google_cloud_profiler`.

### 5.4 Levers, in the order to try them

1. **Fix the code first.** Most Dataflow OOMs are pipeline bugs, not sizing problems:
   - **Never materialize a `GroupByKey` iterable** (`new ArrayList<>(values)`, or `values` to a
     stream to a collection). A hot key's values may not fit in memory. This pipeline only
     materializes `GroupIntoBatches` output, which is bounded by count *and* bytes
     (`CloudSqlWriteFn` explains this in a comment).
   - **No per-DoFn-instance resources that scale with threads.** Pools, clients and SDKs are
     static per JVM, created once with double-checked locking.
   - **No unbounded caches or `@StartBundle` accumulators.** If a DoFn buffers, it flushes by
     size, as `GroupIntoBatches` does.
   - **Side inputs must be small.** A side input is loaded into every worker's memory. This
     pipeline has none.
2. **Reduce concurrency per worker.** `--numberOfWorkerHarnessThreads` caps elements in flight.
   The streaming deploy sets 64: SQL writers mostly wait on the database, and hundreds of
   waiting threads each holding a batch is how streaming jobs OOM.
3. **More memory per vCPU.** Move from `n2-standard` (4 GB/vCPU) to `n2-highmem` (8 GB/vCPU).
   The streaming deploy uses `n2-highmem-4`. This is cheaper than doubling vCPUs.
4. **Move state off the worker.** Dataflow Shuffle for batch and Streaming Engine for streaming
   (`--enable-streaming-engine` in the deploy script) keep shuffle data and keyed state in the
   service rather than in worker memory and disks. `GroupIntoBatches` buffers and windowed
   combine state then live in Streaming Engine.
5. **Right-size per step.** Beam resource hints (`--resourceHints=min_ram=…`, or
   `PTransform.setResourceHints` on one step) with Dataflow Prime
   (`--dataflowServiceOptions=enable_prime`) give a memory-hungry step bigger workers without
   resizing the whole job. Prime streaming jobs also scale worker memory vertically after OOMs.
6. **Fix the input shape.**
   - `TextIO` materializes a whole line before any DoFn sees it. `maxLineChars` protects
     everything downstream, but a multi-gigabyte "line" (a file with no newlines) will still
     OOM the reader. The only fix is at the producer. Phase 1's single-writer sink always
     writes one record per line.
   - Gzip files are not splittable, so one worker reads the whole file sequentially. For
     terabyte inputs, write uncompressed or many shards; `readFiles` then splits each file
     into byte ranges across hundreds of workers.
7. **Break fusion when one element fans out to many.** Fan-out inside a fused stage
   multiplies the elements in flight on one worker. Add `Reshuffle.viaRandomKey()` after the
   fan-out. `readFiles` already reshuffles file ranges, so this pipeline doesn't need one.

### 5.5 Anti-patterns that cause OOMs

| Anti-pattern | Instead |
|---|---|
| `GroupByKey`, then collect values into a list | `Combine.perKey` (lifts into partial aggregates), or `GroupIntoBatches` (bounded) |
| One connection pool per DoFn instance | A static per-JVM pool keyed by config (`DataSources`) |
| Raising `-Xmx` or the machine size before reading a heap dump | Read the dump first; most OOMs are one bad pattern |
| Increasing worker count to fix an OOM | Memory is per worker; more workers don't shrink a hot key or a giant element |
| Unbounded `@StartBundle`/`@FinishBundle` buffers | Bound by count and bytes, or let `GroupIntoBatches` do it |
| A large side input "because it's convenient" | A `CoGroupByKey` join, or a lookup with a per-JVM bounded cache |

---

## 6. Hot keys and data skew

### 6.1 Where skew can appear here, and how each place is handled

| Place | Risk | Handling |
|---|---|---|
| Source files | One huge file, or gzip, is read by one worker | `readFiles` splits files into byte ranges. Dynamic work rebalancing splits stragglers further. Avoid gzip at this scale. |
| Statistics keys `(kind, category)` | About 30 keys across terabytes: **every key is hot** | Combiner lifting plus `withHotKeyFanout(16)` (6.3) |
| SQL writer keys | One key is processed by one thread at a time, so a heavy key throttles the job | 64 keys spread uniformly by construction: `writerShard = shard_id mod writerShards`, and `shard_id` is a SplitMix64 hash of a random UUID. No key is heavier than the others. |
| Database partitions | Hash skew would put one partition, and its indexes, under all writes | The same uniform `shard_id`; the golden-value test checks uniformity within 15% |
| Business skew (one topic has 50% of records) | Would matter only if something keyed by topic | The record path never keys by business fields; only statistics do, and those use a combiner |

**Why more workers don't fix a hot key.** All values for a key go to one worker: Dataflow
shards work by key range. A key with 40% of the data takes 40% of the work on one machine,
whether the job has 10 workers or 500. The only fixes are to shrink the work per key
(pre-aggregate) or to split the key.

### 6.2 Detecting hot keys

- Dataflow logs "A hot key was detected in step …" when one key limits a stage's throughput.
  The deploy script sets `hotKeyLoggingEnabled=true`, so the log also names the key. Without
  it, you know a hot key exists but not which one.
- On the job graph, look at the step's stragglers and the wall time per step. One step with
  low parallelism and high wall time, while the worker count is high, is the signature.
- Custom metrics: the `batch_size` distribution on `Upsert` shows whether all writer shards are
  filling batches evenly.

### 6.3 Remedies by transform type

**Associative and commutative aggregation (`Combine`): combiner lifting plus fan-out.**
Dataflow lifts `Combine.perKey` into a partial combine before the shuffle. Each worker
pre-aggregates its own records per key, so only one small accumulator per key per bundle
crosses the network, not every record. That alone removes most skew.

For extreme keys, the final merge on one worker is still the bottleneck. `withHotKeyFanout(n)`
adds an intermediate stage:

```
(key, v)  →  ((key, rand % n), v)  →  partial combine per sub-key  →  (key, partial)  →  final merge
```

So the merge work for one key is spread over n workers first. `WindowedStats` uses
`hotKeyFanout = 16`; values below 2 disable it. The cost is one extra shuffle of small
accumulators. The combiner (`ComplexityStatsFn`) uses a mutable accumulator, so merging doesn't
allocate per element.

The fan-out stage runs in discarding mode internally and composes correctly with the
accumulating trigger. `WindowedStatsTest` checks this: a 5,000-row single key with fan-out 16
gives exact totals across early, on-time and late panes.

**Non-associative per-key logic (`GroupByKey`): salt, process, merge.** If the computation
decomposes, salt the key (`(key, hash(id) % n)`), do the work per salted key, then merge on the
real key. If it doesn't decompose, the key really is serial: accept it, or redesign the key.

**Stateful DoFns and `GroupIntoBatches`: choose keys that are uniform by construction.** State
for one key can't be spread out without changing its meaning. The SQL sink therefore doesn't
key by anything that can be hot. Its key is the writer shard, a hash of a random UUID, so the
key space is uniform by design and its size *is* the concurrency knob. The alternative is
`GroupIntoBatches.withShardedKey()`, which lets the runner split one hot key into sub-shards.
Use it when the natural key must be kept, for example per-tenant batching.

**I/O sinks: concurrency equals the number of keys.** Raising `sqlWriterShards` raises
throughput and database load together. That coupling is intended: the database, not Dataflow,
sets the ceiling (section 8).

---

## 7. Exactly-once processing semantics

### 7.1 What Dataflow guarantees, and what it doesn't

**Inside the pipeline, Dataflow is exactly-once.** Each element's effect on keyed state,
shuffle and downstream PCollections is committed once:

- Batch: a work item's output is committed atomically, and output from failed attempts is
  discarded.
- Streaming: each key's state and output are committed in checkpoints, and shuffled records
  are deduplicated by ID.

**Outside the pipeline, DoFn code runs at least once.** A bundle is re-executed after a worker
crash, a preemption, an autoscaling move or an exception. Any side effect inside a DoFn (a JDBC
write, a Pub/Sub publish, an HTTP call) can happen more than once for the same element.

Therefore:

```
end-to-end exactly-once  =  Dataflow exactly-once processing
                          + idempotent (or transactional) sinks
                          + deterministic inputs to those sinks
```

The pipeline gives effectively-once results: each record's effect is applied once even when
its processing repeats.

### 7.2 Per sink

| Sink | Raw delivery | How it becomes exactly-once in effect |
|---|---|---|
| `migrated_records` | At least once per batch | `INSERT … ON CONFLICT (shard_id, record_id) DO UPDATE … WHERE content_hash IS DISTINCT FROM EXCLUDED.content_hash AND event_time <= EXCLUDED.event_time` |
| `record_window_stats` | At least once per pane | Accumulating panes plus `WHERE pipeline_job IS DISTINCT FROM EXCLUDED.pipeline_job OR EXCLUDED.pane_index > pane_index` |
| Pub/Sub topic | At least once | Consumers dedupe on `record_id`, which is the same across retries *and* re-runs |
| GCS dead letters | Effectively once per committed bundle (`TextIO` writes temp files and finalizes them) | Rare duplicates after finalize races are possible; dedupe on `(stage, payloadSha256)` |
| Dead-letter alert topic | At least once | Alerts only; duplicates are harmless |

What each upsert clause buys:

- **`ON CONFLICT (shard_id, record_id)`**: a replay updates instead of inserting a duplicate.
- **`content_hash IS DISTINCT FROM`**: a replay of identical content writes nothing. This
  matters at terabyte scale. Under PostgreSQL MVCC, an unconditional `DO UPDATE` writes a new
  tuple version even when no value changed. Replaying a terabyte would double the dead tuples
  and leave autovacuum far behind.
- **`event_time <=`**: an older version arriving after a newer one never overwrites it, so
  out-of-order replays converge on the newest version.

### 7.3 Determinism requirements

Idempotent sinks only help if the retry writes the *same* key and value. Each input to a sink
write is checked for determinism:

| Value | Deterministic? | How |
|---|---|---|
| `record_id` | Yes | From the source line. Phase 1 IDs are UUIDv3 of `(seed, kind, batch, position)`, so even regenerating a dataset with the same seed reproduces them. |
| `shard_id` | Yes | A pure function of `record_id` (SplitMix64), pinned by golden tests |
| `content_hash` | Yes | SHA-256 of canonical JSON: sorted keys, NFC-normalized text, folded whitespace. The envelope (`datasetId`, `generatedAt`, `traceparent`) is excluded, so the same content from a regenerated dataset hashes the same and writes nothing. |
| `event_time` | Yes for v1 (`generatedAt`); **no for v0** (inferred from processing time) | For v0 the hash guard still makes the record write idempotent; only v0 *statistics* are approximate, as documented. |
| Batch membership | **No**: `GroupIntoBatches` composes batches differently on retry | Safe, because each row's upsert is independent. Duplicates within one batch are collapsed first with a deterministic preference (newest event time, then content hash), which also avoids PostgreSQL's "ON CONFLICT DO UPDATE command cannot affect row a second time". |
| Pane index | Yes | Assigned by the runner from committed trigger state |
| Trace ID | Yes | Taken from the source line, or else derived from `SHA-256(record_id)`. Retries land in the same trace. |

**Rules for changing this code:**

- Never put `now()`, `UUID.randomUUID()`, `Math.random()` or iteration order of a `HashMap`
  into anything a sink uses as a key or a guard.
- Use the database's `now()` only for audit columns (`migrated_at`, `updated_at`) that no guard
  reads.

### 7.4 The pane-index guard, step by step

Window `[10:00, 10:05)`, key `(algorithm_edge_case, binary search)`, job `J`:

| Write arrives | Stored before | Guard | Stored after |
|---|---|---|---|
| J pane 0 EARLY, count 2 | — | insert | count 2, pane 0 |
| J pane 1 ON_TIME, count 5 | 2 / pane 0 | 1 > 0 ✓ | count 5, pane 1 |
| J pane 0 again (bundle retry) | 5 / pane 1 | 0 > 1 ✗ | unchanged |
| J pane 2 LATE final, count 6 | 5 / pane 1 | 2 > 1 ✓ | count 6, pane 2, final |
| J pane 1 again (reordered) | 6 / pane 2 | 1 > 2 ✗ | unchanged |
| J2 pane 0 (a full re-run) | 6 / pane 2, job J | different job ✓ | J2's numbers; J2 now owns the row |

The guard makes accumulating panes idempotent and order-insensitive. A different job always
wins, because a re-run recomputes windows from scratch with pane indexes starting at 0. One job
owns the statistics at a time. An in-place `--update` keeps the job name and the trigger
state, so pane indexes continue.

### 7.5 Why the sinks are not chained

A tempting design is "write to SQL, then publish only rows that changed", which avoids
publishing duplicates. It is not retry-safe:

1. A bundle upserts a row (the row changes), then the worker dies before publishing.
2. Dataflow retries the bundle. The upsert is now a no-op (same hash), so "changed" is false.
3. The message is never published.

Parallel sinks make each sink independently at-least-once and idempotent, which composes.
Duplicates on Pub/Sub are cheap to remove at the consumer; lost messages are not recoverable.

### 7.6 Consumer-side dedupe for Pub/Sub

- **Durable dedupe:** an idempotent write keyed on `record_id`, such as the same upsert pattern,
  or a seen-set retained longer than any replay window.
- **Beam consumers** can also read with `PubsubIO.read().withIdAttribute("record_id")`. That
  drops duplicates only within the runner's short dedupe window, not a backfill replayed hours
  later, so it supplements the durable dedupe rather than replacing it.
- **Why the publisher doesn't use `withIdAttribute`:** on write it attaches an opaque ID that
  is stable across retries within one job but differs on a re-run, so it can't dedupe a
  backfill. The deterministic `record_id` can.

### 7.7 Limits of these guarantees

- **Statistics count deliveries, not distinct records.** If a dataset is delivered again under
  a new object name in streaming, or a batch glob overlaps a previous run's input, the records
  table is unaffected but the window counts include those records again. Query
  `migrated_records` for distinct counts.
- **Two jobs writing statistics at once will flap**, because each overwrites the other's row
  (the job-ownership rule). Run one statistics-producing job at a time, or give each job its
  own table.
- **At-least-once streaming mode** (`AT_LEAST_ONCE=1` →
  `dataflowServiceOptions=streaming_mode_at_least_once`) is cheaper and has lower latency, but
  Dataflow may then process an element more than once *inside* the pipeline:
  - `migrated_records` stays correct, because the upsert is idempotent.
  - Pub/Sub sees more duplicates, which the consumer dedupe handles.
  - **Window statistics may over-count**, because a duplicated element enters the combine
    twice.

  It is opt-in only for that reason.
- **An older version with different content is ignored by design**, because the newest
  event time wins. Correcting a record means publishing it with a newer `generatedAt`.

---

## 8. Backpressure and throttling

Beam has no explicit backpressure API. A slow stage builds a backlog, and Dataflow's
autoscaler decides whether more workers would help. With an external database, more workers
make things *worse*, so the pipeline has to bound its own concurrency and report when it is
being throttled.

### 8.1 Controls in this pipeline

| Control | Default | Effect |
|---|---|---|
| Writer shards (keys of `GroupIntoBatches`) | 64 (+4 for statistics) | Hard cap on concurrent SQL writers across the job, whatever the worker count |
| Pool size per JVM | 4 | Caps connections per worker. Open connections ≤ `min(writerShards, workers × 4)`. |
| Pool `minimumIdle=0`, `idleTimeout=60s` | | Workers that no longer own a shard (after rebalancing or autoscaling) drop their connections within about a minute, so the bound holds over time |
| Batch bounds | 500 rows, 4 MiB, 5 s max buffering | Large batches for throughput, a byte cap for memory, and a latency cap for streaming |
| Retry policy | 5 attempts, full-jitter exponential backoff | Transient errors (SQLSTATE classes 08, 40, 53, 57014/57P*, 55P03) retry without a thundering herd |
| Throttling counter | `beam-throttling-metrics`/`throttling-msecs` | Backoff time is reported, so the autoscaler sees "limited by an external service" and stops adding workers |
| `statement_timeout` | 120 s | A stuck statement fails, gets classified as transient, and retries, instead of holding a connection forever |

**Escalation when retries run out:**

- The batch throws, and Dataflow retries the bundle.
- In batch mode, a work item that fails 4 times fails the job, which is the right outcome
  for a dead database.
- In streaming mode, Dataflow retries indefinitely, which shows up as rising system lag on
  `WriteRecordsToCloudSql`. Alert on it.
- Systemic errors (SQLSTATE classes 28 auth, 3D/3F missing database or schema, 42 SQL error,
  0A unsupported, 25 transaction state) fail immediately and loudly.
- Row errors (21, 22, 23) are isolated row by row and dead-lettered. They never block the
  batch.

### 8.2 Sizing Cloud SQL for a backfill

Throughput into Cloud SQL is roughly
`writerShards × rows per batch ÷ batch latency`. Measure batch latency in the
`migration.sql.upsert_batch` spans or the `Upsert` step's wall time. A worked example with an
**assumed** batch latency, to show the arithmetic rather than to predict:

```
1 TB of ~700-byte lines            ≈ 1.4 billion records
64 writers × 500 rows / 0.1 s       = 320,000 rows/s
1.4e9 / 320,000                     ≈ 73 minutes of pure write time
```

If measured latency is higher, raise `sqlWriterShards` together with the instance size and
`max_connections`. The writer count is the knob, and the database is the ceiling.

Checklist:

- `max_connections` ≥ writer shards + 4 + Phase 1's pool + admin headroom.
- Enough instance vCPUs for that many concurrent upserts.
- For a first load into an empty table, consider creating the secondary indexes after the
  load.
- Don't turn off `synchronous_commit` for speed. An acknowledged commit lost in a database
  crash looks written to Dataflow, which breaks exactly-once.

Most of the 500 workers do parsing, transformation and publishing. The throttling signal stops
the autoscaler from scaling up just because the SQL stage is slow.

### 8.3 Pub/Sub

`PubsubIO` batches publishes internally. Check the project's regional publisher throughput
quota before a terabyte backfill. A quota error surfaces as retried bundles, which publish
again; the consumer dedupe absorbs those duplicates.

---

## 9. Dead-letter queue and replay

### 9.1 What gets dead-lettered

| Stage | Error types | Payload |
|---|---|---|
| `PARSE` | `MALFORMED_JSON`, `NOT_A_JSON_OBJECT`, `OVERSIZED_LINE`, `INVALID_SCHEMA_VERSION`, `UNSUPPORTED_SCHEMA_VERSION`, `INVALID_RECORD_ID`, `UNKNOWN_KIND`, `MISSING_EVENT_TIME`, `INVALID_EVENT_TIME`, `INVALID_DATASET_ID` | The original line |
| `TRANSFORM` | `VALIDATION_FAILED` (Phase 1 contract violated), `TRANSFORM_CRASHED` (a bug: unexpected exception) | A replayable source line rebuilt by `SourceRecord.toSourceLine()` |
| `CLOUD_SQL_WRITE` | `SQL_<SQLSTATE>` for row-permanent errors (classes 21, 22, 23) | The migrated record as JSON (target format) |

**Why nothing throws on bad data.**

- In streaming, Dataflow retries a failing bundle forever. One bad line would stall its shard
  of the pipeline indefinitely: a poison pill.
- In batch, one bad line would fail the job after 4 attempts.

Each failure is therefore converted to a `DeadLetter` on a tagged output. The job continues,
and the failure is counted (`dead_letters_<STAGE>`).

Payloads over 256 Ki chars are truncated (`payloadTruncated: true`). Truncation never splits a
surrogate pair, and `payloadSha256` always covers the full original.

### 9.2 Where dead letters go

- **GCS:** `gs://$BUCKET/migration/dlq/$JOB/dead-letters-*.jsonl`. In streaming, dead letters
  are windowed (`deadLetterWindowMinutes`, 10) and written with a fixed shard count
  (`deadLetterShards`, 4). They are re-stamped to processing time first, so a dead letter from
  backdated data still lands in a current window and is never dropped as late.
- **Optional alert topic** (`deadLetterTopic`), with attributes `stage`, `error_type`,
  `pipeline_job`, `record_id` and `traceparent`. Route it to alerting, for example a
  log-based metric or a Cloud Function that pages when `TRANSFORM_CRASHED` appears.

### 9.3 Replay

`PARSE` and `TRANSFORM` payloads are source lines, so replaying them is another batch run:

```bash
gcloud storage cat "gs://$BUCKET/migration/dlq/$JOB/dead-letters-*.jsonl" \
  | jq -r 'select((.stage=="PARSE" or .stage=="TRANSFORM") and (.payloadTruncated|not)) | .payload' \
  > replay.jsonl
gcloud storage cp replay.jsonl "gs://$BUCKET/migration/replay/$JOB/replay.jsonl"
INPUT_PATTERN="gs://$BUCKET/migration/replay/$JOB/*.jsonl" ./migration-engine/scripts/deploy-dataflow.sh batch
```

Fix the cause first: teach the parser the new schema version, or fix the transformer bug.
Replay is safe to repeat, because every sink is idempotent.

`CLOUD_SQL_WRITE` payloads are already in target format. After fixing the database cause (a
constraint or a column type), the simplest correct replay is to re-run the batch job over the
original dataset: rows already written are no-ops.

---

## 10. Distributed tracing

**Propagation.**

- Each element carries a W3C `traceparent`, taken from the source line if Phase 1 supplied one.
  Otherwise it is a deterministic root: the trace ID is the first 128 bits of a SHA-256 over
  the record ID (with a fixed prefix), so a retry or a re-run lands in the same trace.
- The context travels inside `SourceRecord` and `MigrationRecord`, which are encoded by the
  hand-written coders. Thread-locals don't survive a fusion break, but element fields do.
- The trace ends up in three outputs: the `traceparent` attribute on every Pub/Sub message,
  the `trace_id` column in `migrated_records`, and the `traceparent` field on every dead
  letter. A record, its row, its message, and its failure can all be joined to the same trace.

**Spans.**

- Per element: `migration.parse`, `migration.transform`, `migration.pubsub.prepare`.
- Per SQL batch: `migration.sql.upsert_batch`. A batch has hundreds of parents, so it is a
  root span with **links** to the sampled records' contexts (up to 128), not a child of any one
  of them.

**Sampling.**

- The decision is deterministic per trace ID, using the same rule as OpenTelemetry's
  `TraceIdRatioBased`. Every worker agrees without coordinating, and a sampled record is
  sampled in every stage.
- The SDK uses `parentBased(alwaysOn)`, so it honours the element's decision.
- The default rate is 0.001: about 1.4 million traces for a 1 TB backfill. Lower it for cost.

**Export.**

- OTLP/HTTP to Cloud Trace's native endpoint (`https://telemetry.googleapis.com/v1/traces`),
  with Application Default Credentials from the worker service account and a `gcp.project_id`
  resource attribute.
- One SDK per JVM, with a bounded `BatchSpanProcessor` (8,192-span queue, 512 per export). It
  drops spans under pressure rather than blocking processing or growing the heap.
- A shutdown hook flushes on worker exit.
- `traceExporter=LOGGING` writes spans to worker logs for debugging. `NONE` disables tracing.

---

## 11. Operating the job

### 11.1 Launch profiles (`scripts/deploy-dataflow.sh`)

| | `batch` (backfill) | `streaming` (continuous) |
|---|---|---|
| Machine | `n2-standard-8` | `n2-highmem-4` |
| Workers | 50 initial, up to 500 | 10 initial, up to 300 |
| Autoscaling | `THROUGHPUT_BASED` | `THROUGHPUT_BASED` with Streaming Engine |
| Harness threads | default (1 per vCPU) | 64 |
| Cost options | `FLEXRS=1` → `--flexrs-goal=COST_OPTIMIZED` (delayed start, preemptible capacity; safe because every sink is idempotent) | `AT_LEAST_ONCE=1` (section 7.7 trade-offs) |
| Job name | Timestamped, so each run owns its statistics | Stable (`migration-streaming`), so `UPDATE=1` replaces it in place |

Both profiles run as a Flex Template:

- The fat jar is packaged in a Java 21 launcher image in Artifact Registry.
- Workers have no public IPs; they reach Google APIs through Private Google Access.
- Workers run as a dedicated least-privilege service account (`scripts/provision-gcp.sh`).

### 11.2 Updating vs draining a streaming job

| Change | How |
|---|---|
| DoFn logic, same graph and coders | `UPDATE=1`: in-place update keeps window state and buffered batches |
| A step renamed or added | `--transform-name-mappings`, or drain and relaunch |
| Window size or type, trigger, or a coder's encoding | State-incompatible: **drain**, then launch a new job |
| `tablePartitions` or the sharding function | A storage-contract change: new table plus a backfill, never in place |

**Drain** stops reading new files and advances the watermark to infinity:

- All windows fire their final panes (`ClosingBehavior.FIRE_ALWAYS`).
- `GroupIntoBatches` flushes its buffers on window expiry, so nothing buffered is lost.

**Cancel** drops in-flight data. This is still safe for the records table, because a relaunch
re-reads the files and the upsert is idempotent. Statistics for the in-flight windows are lost.

### 11.3 What to watch

| Metric | Meaning |
|---|---|
| `records_parsed`, `records_transformed` | Throughput; the gap is dead letters |
| `dead_letters_PARSE` / `_TRANSFORM` / `_CLOUD_SQL_WRITE` | Data quality by stage. Any `TRANSFORM_CRASHED` is a bug. |
| `rows_attempted` vs `rows_affected` | On a replay, `rows_affected` ≈ 0: idempotency working |
| `in_batch_duplicates` | Duplicate deliveries collapsed before the database |
| `transient_retries`, `throttling-msecs` | Database pressure. Sustained growth means raise capacity or lower `sqlWriterShards`. |
| `batch_size` distribution | Small batches in batch mode mean too many writer shards for the data rate |
| System lag and data freshness (streaming) | End-to-end health; alert on sustained growth |

### 11.4 Quotas and networking for hundreds of workers

- **Compute:** 500 × n2-standard-8 = 4,000 N2 vCPUs in one region, plus persistent disk per
  worker. Check the regional quotas (`provision-gcp.sh` prints the command).
- **IP addresses:** `--disable-public-ips` avoids the external IP quota entirely. The worker
  subnet (`/18`, about 16,000 addresses) needs Private Google Access, and a firewall rule for
  TCP 12345–12346 between workers.
- **Cloud SQL connections:** section 8.2.

---

## 12. Design decisions and alternatives

| Decision | Alternative | Why |
|---|---|---|
| Custom batched JDBC sink | `JdbcIO.write()` | `JdbcIO` retries or fails the whole batch. It can't isolate a bad row into a dead-letter output, so one bad row becomes a poison bundle (infinite retries in streaming). The custom sink classifies by SQLSTATE (transient, row-permanent, systemic), isolates rows, reports throttling, and opens spans with links. |
| Pipeline-computed `shard_id` with LIST partitions | PostgreSQL `HASH` partitioning | The writer must know a row's partition to align writer shards with partitions (one batch, one partition). A pipeline-computed value, pinned by golden tests, makes that explicit and portable. |
| Records in the global window | Window everything | Windowing the record path would let late records be dropped. A migration must move every record. |
| Accumulating panes with a pane guard | Discarding panes with additive upserts | Additive upserts double-count on every retry. |
| Deterministic `record_id` attribute | `PubsubIO.Write.withIdAttribute` | The writer's ID differs across re-runs, so it can't dedupe a backfill (7.6). |
| OTLP to `telemetry.googleapis.com` | Cloud Trace-specific exporter | The Cloud Trace exporter is deprecated, and Cloud Trace ingests OTLP natively. |
| Match, readMatches, readFiles | `TextIO.read().from(glob)` | One transform for batch and streaming. Files are expanded at run time, not at submission, which matters with millions of files. |
| IAM database authentication via the Cloud SQL Java connector | Password in pipeline options | No secrets in job parameters (they are visible in the console) and no Auth Proxy sidecar. |

---

## 13. What is and isn't verified

**Verified locally** (`./mvnw verify` from the repository root):

- 45 unit and pipeline tests: parser rules, transformer rules, golden sharding values,
  coders, the trigger and late-data behaviour with `TestStream`, the hot-key fan-out with exact
  totals, SQL error classification, batch isolation and retry against a fake JDBC driver,
  topology stable names, and option validation.
- `CloudSqlSinkIT`: 6 Testcontainers tests against real PostgreSQL. They cover partitioned
  upserts, replay idempotency (zero rows affected on replay), the event-time guard, the pane
  guard, row isolation, and the schema guard. They run when Docker is available and are
  skipped otherwise.
- **Fat-jar smoke runs on the DirectRunner.** The real `main()` with the shaded jar:
  - A crafted dataset with two bad lines produced exactly two dead letters.
  - Real Phase 1 output (4,000 lines) produced 4,000 transformed records and zero dead
    letters.

**Not verified:**

- No run on Dataflow, Cloud SQL or Pub/Sub. The deploy and provisioning scripts support
  `DRY_RUN=1`, but have not been executed against a project.
- The `gcloud` flags follow the `gcloud dataflow flex-template build|run` reference. Confirm
  them against `--help` for your installed gcloud version before the first launch.
- The memory estimates (5.2) and the throughput example (8.2) are arithmetic from data sizes
  and assumptions, not measurements. Measure on a 1% sample first.
