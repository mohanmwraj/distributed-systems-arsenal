# migration-engine (Phase 2)

An Apache Beam (Java 21) pipeline for Google Cloud Dataflow. It moves the synthetic JSONL
datasets produced by Phase 1 (`agentic-service`) from Cloud Storage into a partitioned Cloud SQL
for PostgreSQL table and a Pub/Sub topic, in parallel.

- **Modes:** batch backfill, or streaming (watching for new files).
- **Statistics:** event-time windowed statistics with explicit late-data handling.
- **Idempotency:** every write is idempotent.
- **Dead letters:** bad input goes to a replayable dead-letter queue instead of failing the job.
- **Tracing:** W3C trace context follows each record into every output.

**Design and tuning:** [ARCHITECTURE.md](ARCHITECTURE.md) covers the topology, OOM tuning, hot
keys and data skew, exactly-once semantics, backpressure, dead-letter replay, tracing and
operations.

## Layout

```
migration-engine/
├── pom.xml                         # Beam 2.78.0 via Beam's GCP BOM; -Pbundle builds the fat jar
├── ARCHITECTURE.md                 # design, tuning (OOM, hot keys, exactly-once), operations
├── sql/V1__migration_target.sql    # 64-way LIST-partitioned target table + window stats table
├── scripts/
│   ├── provision-gcp.sh            # one-time: APIs, service account, topics, subnet, IAM DB user
│   └── deploy-dataflow.sh          # build, package as Flex Template, launch (batch | streaming)
└── src/main/java/com/arsenal/migration/
    ├── MigrationPipeline.java      # entry point + topology (stable step names)
    ├── MigrateRecords.java         # pure core: lines → records, window stats, dead letters
    ├── options/                    # MigrationPipelineOptions (custom args) + cross-field validation
    ├── io/                         # ReadDatasets (match/watch GCS), PubsubSink
    ├── parse/                      # RecordParser, ParseJsonFn (envelope, event time, schema versions)
    ├── transform/                  # RecordTransformer, TransformRecordFn, Sharding, TextNormalizer
    ├── stats/                      # WindowedStats (FIXED/SLIDING, triggers, hot-key fan-out)
    ├── sql/                        # CloudSqlSink, JdbcBatchWriter, error classifier, table bindings
    ├── dlq/                        # DeadLetter, formatting, GCS + Pub/Sub dead-letter sink
    ├── tracing/                    # TraceContext (W3C), Telemetry (OpenTelemetry → Cloud Trace)
    ├── model/                      # SourceRecord, MigrationRecord (+ deterministic coders)
    └── common/                     # hardened Jackson mapper, SHA-256 helpers
```

## Build and test

From the repository root:

```bash
./mvnw -pl migration-engine verify             # unit + pipeline tests; Testcontainers IT needs Docker
./mvnw -pl migration-engine -Pbundle package   # fat jar: target/migration-engine-1.0.0-SNAPSHOT-bundled.jar
```

| Test class | What it proves |
|---|---|
| `RecordParserTest` | Envelope rules, schema versions, event-time inference, rejection reasons |
| `RecordTransformerTest` | Phase 1 contract validation, normalization, canonical content hash |
| `ShardingTest` | Golden partition values (a storage contract) and uniformity |
| `WindowedStatsTest` | Early, on-time, late and final panes with `TestStream`; too-late data; exact hot-key totals with fan-out; sliding windows |
| `JdbcBatchWriterTest`, `SqlErrorClassifierTest` | Retry, isolation and dead-lettering by SQLSTATE class, against a fake JDBC driver |
| `MigrateRecordsTest`, `MigrationPipelineTest` | End-to-end core, stable step names, option validation, dry run |
| `CodersTest`, `ReadDatasetsTest`, `TraceContextTest` | Coder round trips and determinism, glob reading, W3C parsing and sampling |
| `CloudSqlSinkIT` | Real PostgreSQL (Testcontainers): replay idempotency, event-time guard, partition routing, pane guard, row isolation, schema guard |

## Run locally (DirectRunner)

**1. Data-quality pass, no sinks.** This parses and transforms everything and writes only dead
letters. It is useful to check a dataset before a real run.

```bash
java -jar migration-engine/target/migration-engine-1.0.0-SNAPSHOT-bundled.jar \
  --runner=DirectRunner \
  --inputPattern="$PWD/data/*.jsonl" \
  --deadLetterPath="$PWD/out/dlq" \
  --dryRun=true
```

On Windows, write globs with backslashes (`C:\data\*.jsonl`). Beam reads `C:/data` as a URI with
scheme `c`.

**2. Into a local PostgreSQL.** Reuse Phase 1's compose file:

```bash
docker compose -f agentic-service/docker-compose.yml up -d postgres
docker compose -f agentic-service/docker-compose.yml exec -T postgres \
  psql -U arsenal -d arsenal < migration-engine/sql/V1__migration_target.sql

java -jar migration-engine/target/migration-engine-1.0.0-SNAPSHOT-bundled.jar \
  --runner=DirectRunner \
  --inputPattern="$PWD/data/*.jsonl" \
  --deadLetterPath="$PWD/out/dlq" \
  --jdbcUrl="jdbc:postgresql://localhost:5432/arsenal?user=arsenal&password=arsenal"
```

Run it twice: the second run changes no rows, because the upsert skips identical content.

**Getting input.** Use any Phase 1 job output (`POST /api/v1/synthetic/jobs` with
`"mode":"ALGORITHMIC"` costs no tokens; see the Phase 1 README), or any JSONL that follows the
line contract in [ARCHITECTURE.md §3.1](ARCHITECTURE.md#31-input-phase-1-jsonl).

## Deploy to Dataflow

```bash
# One time per project (prints the manual steps it doesn't automate: IAM DB auth flag,
# max_connections, schema, quota check).
PROJECT=my-project BUCKET=my-bucket CLOUD_SQL_INSTANCE_NAME=arsenal-pg \
  ./migration-engine/scripts/provision-gcp.sh

# Terabyte backfill: n2-standard-8, 50 → 500 workers, THROUGHPUT_BASED autoscaling.
PROJECT=my-project BUCKET=my-bucket CLOUD_SQL_INSTANCE=my-project:us-central1:arsenal-pg \
  ./migration-engine/scripts/deploy-dataflow.sh batch

# Continuous: n2-highmem-4, 10 → 300 workers, Streaming Engine. UPDATE=1 replaces it in place.
PROJECT=my-project BUCKET=my-bucket CLOUD_SQL_INSTANCE=my-project:us-central1:arsenal-pg \
  ./migration-engine/scripts/deploy-dataflow.sh streaming
```

- `DRY_RUN=1` prints every command without running it.
- Other switches: `FLEXRS=1` (cheaper batch), `AT_LEAST_ONCE=1` (cheaper streaming; window
  statistics may over-count), `MACHINE_TYPE`, `MAX_WORKERS`, `SQL_WRITER_SHARDS` and others,
  all listed in the script header.
- The flag names follow the `gcloud dataflow flex-template` reference. Check them against
  `gcloud dataflow flex-template run --help` for your gcloud version before the first launch.

## Pipeline options

All custom options are in `MigrationPipelineOptions`. Standard Beam and Dataflow options
(`--runner`, `--project`, `--region`, `--streaming`, `--numberOfWorkerHarnessThreads`, …) work
alongside them.

| Option | Default | Purpose |
|---|---|---|
| `--inputPattern` | required | GCS or local glob of Phase 1 JSONL files |
| `--watchIntervalSeconds` | 60 | Streaming: how often to look for new files |
| `--maxLineChars` | 1048576 | Longer lines are dead-lettered (`OVERSIZED_LINE`) before parsing |
| `--windowType` | FIXED | `FIXED` or `SLIDING` statistics windows |
| `--windowSizeMinutes` / `--windowPeriodMinutes` | 5 / 1 | Window size; period applies to SLIDING only |
| `--allowedLatenessMinutes` | 120 | Late data accepted into statistics (records are never dropped) |
| `--earlyFiringSeconds` / `--lateFiringSeconds` | 30 / 60 | Early and late pane cadence |
| `--hotKeyFanout` | 16 | Intermediate sub-keys per statistics key; < 2 disables |
| `--cloudSqlInstance` | — | `project:region:instance`, via the Cloud SQL Java connector with IAM auth |
| `--cloudSqlDatabase` / `--cloudSqlUser` | arsenal / — | Database and IAM user (service account email without `.gserviceaccount.com`) |
| `--cloudSqlIpTypes` | PRIVATE | Connector IP preference |
| `--jdbcUrl` | — | Plain JDBC URL instead of the connector (local runs, tests) |
| `--sqlWriterShards` | 64 | Maximum concurrent SQL writers in the whole job |
| `--sqlBatchSize` / `--sqlBatchBytes` | 500 / 4 MiB | Batch bounds (count and bytes) |
| `--sqlMaxBufferingSeconds` | 5 | Flush partial batches after this long |
| `--sqlMaxPoolSizePerWorker` | 4 | Hikari pool size per worker JVM |
| `--sqlMaxAttempts` | 5 | Transient-error attempts per batch |
| `--tablePartitions` | 64 | Must equal the table's partition count (checked at startup) |
| `--outputTopic` | — | `projects/<p>/topics/<t>` for migrated records |
| `--deadLetterPath` | required | GCS or local directory for dead-letter JSONL |
| `--deadLetterTopic` | — | Optional alert topic for dead letters |
| `--deadLetterWindowMinutes` / `--deadLetterShards` | 10 / 4 | Streaming dead-letter file windowing |
| `--traceExporter` | NONE | `NONE`, `LOGGING` or `CLOUD_TRACE` (OTLP to telemetry.googleapis.com) |
| `--traceSampleRate` | 0.001 | Deterministic per-trace sampling ratio |
| `--dryRun` | false | Skip Cloud SQL and Pub/Sub; dead letters only |

Validation fails fast, before any GCP call, with every error listed. It rejects `cloudSqlInstance`
together with `jdbcUrl`, a malformed instance or topic name, and a run with no sink unless
`--dryRun=true`.
