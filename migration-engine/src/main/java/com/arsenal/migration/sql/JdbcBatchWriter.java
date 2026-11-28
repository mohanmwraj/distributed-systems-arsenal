package com.arsenal.migration.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongConsumer;

import javax.sql.DataSource;

import com.arsenal.migration.sql.SqlErrorClassifier.Category;

/**
 * Writes one batch with retry, poison-row isolation and loud failure. Plain Java, no Beam, so
 * every path is unit-testable against a fake database.
 *
 * <pre>
 *   dedupe by key ──▶ one transaction, executeBatch
 *        │ TRANSIENT      ──▶ backoff (full jitter), retry whole batch, up to maxAttempts, then throw
 *        │ ROW_PERMANENT  ──▶ isolation: each row in its own transaction
 *        │                      row TRANSIENT     ──▶ backoff and retry that row
 *        │                      row ROW_PERMANENT ──▶ dead-letter that row only
 *        │                      row SYSTEMIC      ──▶ throw
 *        │ SYSTEMIC       ──▶ throw (fail loudly)
 * </pre>
 *
 * <p>Re-running rows during isolation is safe because every statement is an idempotent upsert
 * and the failed batch was rolled back. Throwing after rows have committed is safe for the same
 * reason: Dataflow's bundle retry re-sends them and the upsert makes them no-ops.
 *
 * <p>Not thread-safe; one instance per DoFn instance.
 */
public final class JdbcBatchWriter<T> {

    @FunctionalInterface
    public interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    /** {@code SUCCESS_NO_INFO} counts (pgjdbc batch rewrite) are reported as {@code unknownCounts}. */
    public record Outcome<T>(int attempted, int duplicatesCollapsed, long rowsAffected, int unknownCounts,
            int retries, List<Failure<T>> failures) {
    }

    public record Failure<T>(T row, SQLException error) {
    }

    private final DataSource dataSource;
    private final SqlBinding<T> binding;
    private final RetryPolicy retry;
    private final Sleeper sleeper;
    private final LongConsumer throttledMillis;

    /**
     * @param throttledMillis receives time spent backing off, reported to Dataflow as throttling
     *                        so the autoscaler does not add workers against a saturated database
     */
    public JdbcBatchWriter(DataSource dataSource, SqlBinding<T> binding, RetryPolicy retry, Sleeper sleeper,
            LongConsumer throttledMillis) {
        this.dataSource = dataSource;
        this.binding = binding;
        this.retry = retry;
        this.sleeper = sleeper;
        this.throttledMillis = throttledMillis;
    }

    public Outcome<T> write(List<T> rows) throws SQLException, InterruptedException {
        List<T> unique = dedupe(rows);
        int duplicates = rows.size() - unique.size();
        int retries = 0;
        for (int attempt = 1; ; attempt++) {
            try {
                int[] counts = executeBatch(unique);
                return new Outcome<>(unique.size(), duplicates, sumKnown(counts), countUnknown(counts), retries,
                        List.of());
            } catch (SQLException e) {
                Category category = SqlErrorClassifier.classify(e);
                if (category == Category.SYSTEMIC) {
                    throw e;
                }
                if (category == Category.ROW_PERMANENT) {
                    return isolate(unique, duplicates, retries);
                }
                if (attempt >= retry.maxAttempts()) {
                    throw e;
                }
                backoff(attempt);
                retries++;
            }
        }
    }

    private Outcome<T> isolate(List<T> rows, int duplicates, int retriesSoFar)
            throws SQLException, InterruptedException {
        List<Failure<T>> failures = new ArrayList<>();
        long affected = 0;
        int retries = retriesSoFar;
        for (T row : rows) {
            for (int attempt = 1; ; attempt++) {
                try {
                    affected += Math.max(0, executeSingle(row));
                    break;
                } catch (SQLException e) {
                    Category category = SqlErrorClassifier.classify(e);
                    if (category == Category.ROW_PERMANENT) {
                        failures.add(new Failure<>(row, e));
                        break;
                    }
                    if (category == Category.SYSTEMIC || attempt >= retry.maxAttempts()) {
                        throw e;
                    }
                    backoff(attempt);
                    retries++;
                }
            }
        }
        return new Outcome<>(rows.size(), duplicates, affected, 0, retries, failures);
    }

    private int[] executeBatch(List<T> rows) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false); // HikariCP restores the pool default when the connection is returned
            try (PreparedStatement statement = connection.prepareStatement(binding.upsertSql())) {
                for (T row : rows) {
                    bind(statement, row);
                    statement.addBatch();
                }
                int[] counts = statement.executeBatch();
                connection.commit();
                return counts;
            } catch (SQLException | RuntimeException e) {
                rollbackQuietly(connection, e);
                throw e;
            }
        }
    }

    private int executeSingle(T row) throws SQLException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(binding.upsertSql())) {
            connection.setAutoCommit(true);
            bind(statement, row);
            return statement.executeUpdate();
        }
    }

    /** A row that cannot even be bound (bad UUID, overflow) is a row problem, classified as SQLState 22000. */
    private void bind(PreparedStatement statement, T row) throws SQLException {
        try {
            binding.bind(statement, row);
        } catch (RuntimeException e) {
            throw new SQLException("Could not bind row: " + e.getMessage(), "22000", e);
        }
    }

    private List<T> dedupe(List<T> rows) {
        Map<Object, T> byKey = new LinkedHashMap<>(rows.size() * 2);
        for (T row : rows) {
            byKey.merge(binding.dedupKey(row), row, binding::preferred);
        }
        return new ArrayList<>(byKey.values());
    }

    private void backoff(int attempt) throws InterruptedException {
        long delay = retry.delayMillis(attempt, bound -> ThreadLocalRandom.current().nextLong(bound + 1));
        throttledMillis.accept(delay);
        sleeper.sleep(delay);
    }

    private static void rollbackQuietly(Connection connection, Exception cause) {
        try {
            connection.rollback();
        } catch (SQLException rollbackError) {
            cause.addSuppressed(rollbackError);
        }
    }

    private static long sumKnown(int[] counts) {
        long sum = 0;
        for (int c : counts) {
            if (c > 0) {
                sum += c;
            }
        }
        return sum;
    }

    private static int countUnknown(int[] counts) {
        int unknown = 0;
        for (int c : counts) {
            if (c == Statement.SUCCESS_NO_INFO) {
                unknown++;
            }
        }
        return unknown;
    }
}
