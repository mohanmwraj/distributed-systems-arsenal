package com.arsenal.migration.sql;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import com.arsenal.migration.dlq.DeadLetter;

public class JdbcBatchWriterTest {

    record Row(String id, String value, int version) {
    }

    static final class RowBinding implements SqlBinding<Row> {
        @Override
        public String upsertSql() {
            return "UPSERT";
        }

        @Override
        public void bind(PreparedStatement statement, Row row) throws SQLException {
            if (row.value() == null) {
                throw new IllegalArgumentException("value is required");
            }
            statement.setString(1, row.id());
            statement.setString(2, row.value());
        }

        @Override
        public Object dedupKey(Row row) {
            return row.id();
        }

        @Override
        public Row preferred(Row a, Row b) {
            return a.version() >= b.version() ? a : b;
        }

        @Override
        public int writerShard(Row row, int writerShards) {
            return 0;
        }

        @Override
        public long weightBytes(Row row) {
            return 1;
        }

        @Override
        public DeadLetter toDeadLetter(Row row, SQLException error) {
            return DeadLetter.of(DeadLetter.STAGE_CLOUD_SQL, error.getSQLState(), error.getMessage(), row.id(), row.id(), null);
        }
    }

    private final FakeDatabase db = new FakeDatabase();
    private final List<Long> sleeps = new ArrayList<>();
    private final AtomicLong throttled = new AtomicLong();
    private final JdbcBatchWriter<Row> writer = new JdbcBatchWriter<>(db.dataSource(), new RowBinding(),
            new RetryPolicy(3, 10, 100), sleeps::add, throttled::addAndGet);

    @Test
    public void writesTheWholeBatchInOneTransaction() throws Exception {
        JdbcBatchWriter.Outcome<Row> outcome = writer.write(List.of(row("a"), row("b"), row("c")));

        assertEquals(Map.of("a", "a-v1", "b", "b-v1", "c", "c-v1"), db.committed);
        assertEquals(List.of(3), db.executedBatchSizes);
        assertEquals(3, outcome.rowsAffected());
        assertTrue(outcome.failures().isEmpty());
    }

    @Test
    public void collapsesDuplicateKeysBeforeBindingKeepingThePreferredRow() throws Exception {
        JdbcBatchWriter.Outcome<Row> outcome = writer.write(List.of(
                new Row("a", "old", 1), new Row("a", "new", 2), row("b")));

        assertEquals("one statement must never touch the same key twice", List.of(2), db.executedBatchSizes);
        assertEquals("new", db.committed.get("a"));
        assertEquals(1, outcome.duplicatesCollapsed());
    }

    @Test
    public void isolatesThePoisonRowAndCommitsTheRest() throws Exception {
        db.poisonKey = "b"::equals;

        JdbcBatchWriter.Outcome<Row> outcome = writer.write(List.of(row("a"), row("b"), row("c")));

        assertEquals(Map.of("a", "a-v1", "c", "c-v1"), db.committed);
        assertEquals(1, outcome.failures().size());
        assertEquals("b", outcome.failures().get(0).row().id());
        assertEquals("22P02", outcome.failures().get(0).error().getSQLState());
        assertEquals("batch attempted once, then each row alone", 3, db.singleRowExecutions);
        assertTrue("row errors are not retried", sleeps.isEmpty());
    }

    @Test
    public void retriesTransientFailuresWithBackoffAndReportsThrottling() throws Exception {
        db.transientFailuresRemaining = 2;

        JdbcBatchWriter.Outcome<Row> outcome = writer.write(List.of(row("a"), row("b")));

        assertEquals(2, db.committed.size());
        assertEquals(2, outcome.retries());
        assertEquals(2, sleeps.size());
        assertEquals(sleeps.stream().mapToLong(Long::longValue).sum(), throttled.get());
        assertTrue("full jitter never exceeds the cap", sleeps.stream().allMatch(s -> s >= 0 && s <= 100));
    }

    @Test
    public void throwsWhenTransientRetriesAreExhausted() {
        db.transientFailuresRemaining = 100;

        SQLException e = assertThrows(SQLException.class, () -> writer.write(List.of(row("a"))));

        assertEquals("40001", e.getSQLState());
        assertEquals("maxAttempts=3 means two backoffs", 2, sleeps.size());
        assertTrue(db.committed.isEmpty());
    }

    @Test
    public void systemicFailuresThrowImmediatelyInsteadOfDeadLetteringEverything() {
        db.systemicState = "42P01"; // undefined table

        SQLException e = assertThrows(SQLException.class, () -> writer.write(List.of(row("a"), row("b"))));

        assertEquals("42P01", e.getSQLState());
        assertEquals("no per-row isolation for a systemic error", 0, db.singleRowExecutions);
        assertTrue(sleeps.isEmpty());
    }

    @Test
    public void aRowThatCannotBeBoundIsDeadLetteredAlone() throws Exception {
        JdbcBatchWriter.Outcome<Row> outcome = writer.write(List.of(row("a"), new Row("b", null, 1)));

        assertEquals(Map.of("a", "a-v1"), db.committed);
        assertEquals(1, outcome.failures().size());
        assertEquals("22000", outcome.failures().get(0).error().getSQLState());
    }

    private static Row row(String id) {
        return new Row(id, id + "-v1", 1);
    }
}
