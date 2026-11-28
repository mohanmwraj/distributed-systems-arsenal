package com.arsenal.migration.sql;

import java.io.Serializable;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Optional;

import javax.sql.DataSource;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.tracing.TraceContext;

/**
 * Everything table-specific about writing {@code T}. The batching, retry, isolation and
 * dead-letter machinery in {@link JdbcBatchWriter} and {@link CloudSqlSink} is written once and
 * shared by every table (strategy pattern).
 */
public interface SqlBinding<T> extends Serializable {

    /** A single-row, idempotent upsert statement with positional parameters. */
    String upsertSql();

    void bind(PreparedStatement statement, T row) throws SQLException;

    /** Rows with equal keys conflict on the table's unique key. */
    Object dedupKey(T row);

    /**
     * Picks the row to keep when one batch holds two rows with the same key. A multi-row upsert
     * that touches the same key twice fails in PostgreSQL ("ON CONFLICT DO UPDATE command cannot
     * affect row a second time"), so duplicates are collapsed before binding. Must be
     * deterministic, so retries choose the same winner.
     */
    T preferred(T a, T b);

    /** Which writer shard the row belongs to. Writer shards bound database concurrency. */
    int writerShard(T row, int writerShards);

    /** Approximate encoded size, used to bound batch bytes without encoding every element. */
    long weightBytes(T row);

    DeadLetter toDeadLetter(T row, SQLException error);

    default Optional<TraceContext> traceContext(T row) {
        return Optional.empty();
    }

    /** Fails fast if the live schema does not match this binding's assumptions. */
    default void verifySchema(DataSource dataSource) throws SQLException {
    }
}
