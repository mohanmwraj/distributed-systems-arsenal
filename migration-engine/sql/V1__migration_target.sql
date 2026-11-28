-- Target schema for the Phase 2 migration engine (Cloud SQL for PostgreSQL 15+).
--
-- Apply once before the first pipeline run, as a migration/owner user. The pipeline's IAM user
-- only needs SELECT, INSERT, UPDATE (see the GRANT at the bottom). Workers never run DDL:
-- hundreds of workers racing to create tables is a deployment bug, not a feature.

-- ---------------------------------------------------------------------------------------------
-- migrated_records: one row per record, LIST-partitioned on shard_id.
--
-- shard_id is computed by the pipeline (Sharding.partitionFor: SplitMix64 of the record UUID,
-- mod 64), not by PostgreSQL hash partitioning, so the pipeline can batch writes per partition:
-- each SQL batch touches one partition and one index. 64 partitions keep each partition's
-- indexes small enough to stay cached and let vacuum work partition by partition.
--
-- The partition count is a contract: it must equal --tablePartitions (default 64). Workers
-- verify it at startup and refuse to run on a mismatch.
-- ---------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS migrated_records (
    shard_id              SMALLINT         NOT NULL CHECK (shard_id >= 0),
    record_id             UUID             NOT NULL,
    kind                  TEXT             NOT NULL,
    category              TEXT             NOT NULL,
    title                 TEXT             NOT NULL,
    difficulty            TEXT             NOT NULL,
    severity              TEXT,
    complexity            DOUBLE PRECISION NOT NULL,
    content_hash          CHAR(64)         NOT NULL,
    payload               JSONB            NOT NULL,
    event_time            TIMESTAMPTZ      NOT NULL,
    event_time_inferred   BOOLEAN          NOT NULL DEFAULT FALSE,
    dataset_id            TEXT,
    source_schema_version SMALLINT         NOT NULL,
    trace_id              CHAR(32),
    pipeline_job          TEXT             NOT NULL,
    migrated_at           TIMESTAMPTZ      NOT NULL DEFAULT now(),
    -- The partition key must be part of every unique constraint on a partitioned table.
    -- shard_id is a pure function of record_id, so this is equivalent to UNIQUE (record_id).
    PRIMARY KEY (shard_id, record_id)
) PARTITION BY LIST (shard_id);

DO $$
BEGIN
    FOR i IN 0..63 LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS migrated_records_p%s PARTITION OF migrated_records FOR VALUES IN (%s)',
            lpad(i::text, 2, '0'), i);
    END LOOP;
END $$;

-- Declared on the parent, so every partition gets its own local index.
CREATE INDEX IF NOT EXISTS migrated_records_kind_category_time
    ON migrated_records (kind, category, event_time DESC);
CREATE INDEX IF NOT EXISTS migrated_records_dataset
    ON migrated_records (dataset_id) WHERE dataset_id IS NOT NULL;

-- ---------------------------------------------------------------------------------------------
-- record_window_stats: one row per (window, kind, category), updated by every fired pane.
-- RANGE-partitioned by window start so old windows can be detached and dropped cheaply.
-- Production: manage monthly partitions with pg_partman; the DEFAULT partition guarantees
-- an insert never fails for want of a partition.
-- ---------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS record_window_stats (
    window_start   TIMESTAMPTZ      NOT NULL,
    window_end     TIMESTAMPTZ      NOT NULL,
    kind           TEXT             NOT NULL,
    category       TEXT             NOT NULL,
    record_count   BIGINT           NOT NULL,
    complexity_sum DOUBLE PRECISION NOT NULL,
    complexity_min DOUBLE PRECISION NOT NULL,
    complexity_max DOUBLE PRECISION NOT NULL,
    complexity_avg DOUBLE PRECISION GENERATED ALWAYS AS (complexity_sum / NULLIF(record_count, 0)) STORED,
    pane_index     BIGINT           NOT NULL,
    pane_timing    TEXT             NOT NULL,
    is_final       BOOLEAN          NOT NULL,
    pipeline_job   TEXT             NOT NULL,
    updated_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, window_end, kind, category)
) PARTITION BY RANGE (window_start);

-- Every pane rewrites the row. Free space on each page (fillfactor 70) lets PostgreSQL do HOT
-- updates (no index writes) because the updated columns are not indexed.
CREATE TABLE IF NOT EXISTS record_window_stats_default
    PARTITION OF record_window_stats DEFAULT WITH (fillfactor = 70);

-- Least privilege for the pipeline's IAM database user (no DELETE, no DDL):
-- GRANT SELECT, INSERT, UPDATE ON migrated_records, record_window_stats
--     TO "migration-worker@YOUR_PROJECT.iam";
