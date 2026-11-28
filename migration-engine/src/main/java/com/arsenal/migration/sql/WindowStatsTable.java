package com.arsenal.migration.sql;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

import com.arsenal.migration.common.Json;
import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.stats.WindowStats;
import com.fasterxml.jackson.core.JsonProcessingException;

/**
 * Binding for {@code record_window_stats}.
 *
 * <p>The guard {@code EXCLUDED.pane_index > stored.pane_index} turns accumulating panes into an
 * idempotent, order-insensitive upsert (see {@link WindowStats}). A row from a <em>different</em>
 * pipeline job always wins, because a re-run recomputes windows from scratch with pane indexes
 * starting again at 0. One job owns the statistics at a time.
 */
public final class WindowStatsTable implements SqlBinding<WindowStats> {

    static final String UPSERT = """
            INSERT INTO record_window_stats (
                window_start, window_end, kind, category, record_count, complexity_sum,
                complexity_min, complexity_max, pane_index, pane_timing, is_final, pipeline_job)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (window_start, window_end, kind, category) DO UPDATE SET
                record_count = EXCLUDED.record_count,
                complexity_sum = EXCLUDED.complexity_sum,
                complexity_min = EXCLUDED.complexity_min,
                complexity_max = EXCLUDED.complexity_max,
                pane_index = EXCLUDED.pane_index,
                pane_timing = EXCLUDED.pane_timing,
                is_final = EXCLUDED.is_final,
                pipeline_job = EXCLUDED.pipeline_job,
                updated_at = now()
            WHERE record_window_stats.pipeline_job IS DISTINCT FROM EXCLUDED.pipeline_job
               OR EXCLUDED.pane_index > record_window_stats.pane_index
            """;

    private final String pipelineJob;

    public WindowStatsTable(String pipelineJob) {
        this.pipelineJob = pipelineJob;
    }

    @Override
    public String upsertSql() {
        return UPSERT;
    }

    @Override
    public void bind(PreparedStatement ps, WindowStats s) throws SQLException {
        ps.setObject(1, OffsetDateTime.ofInstant(Instant.ofEpochMilli(s.windowStartMillis()), ZoneOffset.UTC));
        ps.setObject(2, OffsetDateTime.ofInstant(Instant.ofEpochMilli(s.windowEndMillis()), ZoneOffset.UTC));
        ps.setString(3, s.kind());
        ps.setString(4, s.category());
        ps.setLong(5, s.count());
        ps.setDouble(6, s.complexitySum());
        ps.setDouble(7, s.complexityMin());
        ps.setDouble(8, s.complexityMax());
        ps.setLong(9, s.paneIndex());
        ps.setString(10, s.paneTiming());
        ps.setBoolean(11, s.finalPane());
        ps.setString(12, pipelineJob);
    }

    @Override
    public Object dedupKey(WindowStats s) {
        return List.of(s.windowStartMillis(), s.windowEndMillis(), s.kind(), s.category());
    }

    @Override
    public WindowStats preferred(WindowStats a, WindowStats b) {
        return a.paneIndex() >= b.paneIndex() ? a : b;
    }

    @Override
    public int writerShard(WindowStats s, int writerShards) {
        return Math.floorMod(dedupKey(s).hashCode(), writerShards);
    }

    @Override
    public long weightBytes(WindowStats s) {
        return 256;
    }

    @Override
    public DeadLetter toDeadLetter(WindowStats s, SQLException error) {
        String payload;
        try {
            payload = Json.MAPPER.writeValueAsString(s);
        } catch (JsonProcessingException e) {
            payload = s.toString();
        }
        return DeadLetter.of(DeadLetter.STAGE_CLOUD_SQL, "SQL_" + error.getSQLState(), DeadLetter.describe(error),
                payload, null, null);
    }
}
