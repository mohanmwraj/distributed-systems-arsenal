package com.arsenal.migration.sql;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.Optional;
import java.util.UUID;

import javax.sql.DataSource;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.tracing.TraceContext;

/**
 * Binding for {@code migrated_records}, which is LIST-partitioned on {@code shard_id}.
 *
 * <p><b>The upsert is the idempotency mechanism.</b> Dataflow re-executes bundles after worker
 * failures, autoscaling and preemption, so every row may be written more than once. The
 * statement makes that harmless:
 * <ul>
 *   <li>{@code ON CONFLICT (shard_id, record_id)}: a replay updates instead of duplicating.</li>
 *   <li>{@code content_hash IS DISTINCT FROM}: a replay of identical content changes nothing.
 *       Under MVCC an unconditional {@code DO UPDATE} writes a new tuple version even when no
 *       value changed; replaying a terabyte would double the table's dead tuples and leave
 *       autovacuum far behind.</li>
 *   <li>{@code event_time <=}: an older version replayed after a newer one never overwrites it.</li>
 * </ul>
 */
public final class MigratedRecordsTable implements SqlBinding<MigrationRecord> {

    public static final String TABLE = "migrated_records";

    static final String UPSERT = """
            INSERT INTO migrated_records (
                shard_id, record_id, kind, category, title, difficulty, severity, complexity,
                content_hash, payload, event_time, event_time_inferred, dataset_id,
                source_schema_version, trace_id, pipeline_job)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?, ?, ?)
            ON CONFLICT (shard_id, record_id) DO UPDATE SET
                kind = EXCLUDED.kind,
                category = EXCLUDED.category,
                title = EXCLUDED.title,
                difficulty = EXCLUDED.difficulty,
                severity = EXCLUDED.severity,
                complexity = EXCLUDED.complexity,
                content_hash = EXCLUDED.content_hash,
                payload = EXCLUDED.payload,
                event_time = EXCLUDED.event_time,
                event_time_inferred = EXCLUDED.event_time_inferred,
                dataset_id = EXCLUDED.dataset_id,
                source_schema_version = EXCLUDED.source_schema_version,
                trace_id = EXCLUDED.trace_id,
                pipeline_job = EXCLUDED.pipeline_job,
                migrated_at = now()
            WHERE migrated_records.content_hash IS DISTINCT FROM EXCLUDED.content_hash
              AND migrated_records.event_time <= EXCLUDED.event_time
            """;

    /** Newest event wins; ties broken by content hash so every retry picks the same row. */
    private static final Comparator<MigrationRecord> PREFERENCE = Comparator
            .comparingLong(MigrationRecord::eventTimeMillis)
            .thenComparing(MigrationRecord::contentHash);

    private final String pipelineJob;
    private final int expectedPartitions;

    /** @param expectedPartitions verified against the live table at startup; 0 skips the check */
    public MigratedRecordsTable(String pipelineJob, int expectedPartitions) {
        this.pipelineJob = pipelineJob;
        this.expectedPartitions = expectedPartitions;
    }

    @Override
    public String upsertSql() {
        return UPSERT;
    }

    @Override
    public void bind(PreparedStatement ps, MigrationRecord r) throws SQLException {
        ps.setShort(1, (short) r.shardId());
        ps.setObject(2, UUID.fromString(r.recordId()));
        ps.setString(3, r.kind());
        ps.setString(4, r.category());
        ps.setString(5, r.title());
        ps.setString(6, r.difficulty());
        if (r.severity() == null) {
            ps.setNull(7, Types.VARCHAR);
        } else {
            ps.setString(7, r.severity());
        }
        ps.setDouble(8, r.complexity());
        ps.setString(9, r.contentHash());
        ps.setString(10, r.contentJson());
        ps.setObject(11, OffsetDateTime.ofInstant(Instant.ofEpochMilli(r.eventTimeMillis()), ZoneOffset.UTC));
        ps.setBoolean(12, r.eventTimeInferred());
        if (r.datasetId() == null) {
            ps.setNull(13, Types.VARCHAR);
        } else {
            ps.setString(13, r.datasetId());
        }
        ps.setShort(14, (short) r.sourceSchemaVersion());
        ps.setString(15, TraceContext.parse(r.traceparent()).map(TraceContext::traceId).orElse(null));
        ps.setString(16, pipelineJob);
    }

    @Override
    public Object dedupKey(MigrationRecord row) {
        return row.recordId();
    }

    @Override
    public MigrationRecord preferred(MigrationRecord a, MigrationRecord b) {
        return PREFERENCE.compare(a, b) >= 0 ? a : b;
    }

    /** Aligned with storage: a writer shard covers whole partitions, so a batch touches one partition. */
    @Override
    public int writerShard(MigrationRecord row, int writerShards) {
        return Math.floorMod(row.shardId(), writerShards);
    }

    @Override
    public long weightBytes(MigrationRecord row) {
        return 2L * row.contentJson().length() + 512;
    }

    @Override
    public DeadLetter toDeadLetter(MigrationRecord row, SQLException error) {
        return DeadLetter.of(DeadLetter.STAGE_CLOUD_SQL, "SQL_" + error.getSQLState(), DeadLetter.describe(error),
                row.toJson(), row.recordId(), row.traceparent());
    }

    @Override
    public Optional<TraceContext> traceContext(MigrationRecord row) {
        return TraceContext.parse(row.traceparent());
    }

    @Override
    public void verifySchema(DataSource dataSource) throws SQLException {
        if (expectedPartitions > 0) {
            SchemaGuard.verifyPartitionCount(dataSource, TABLE, expectedPartitions);
        }
    }
}
