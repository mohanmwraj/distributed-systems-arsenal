package com.arsenal.migration.sql;

import static com.arsenal.migration.Fixtures.edgeCaseLine;
import static com.arsenal.migration.Fixtures.edit;
import static com.arsenal.migration.Fixtures.uuid;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.parse.RecordParser;
import com.arsenal.migration.stats.WindowStats;
import com.arsenal.migration.transform.RecordTransformer;

/**
 * The sink's guarantees against real PostgreSQL, using the production DDL unchanged.
 * Requires Docker; skipped otherwise.
 */
public class CloudSqlSinkIT {

    private static PostgreSQLContainer postgres;
    private static PGSimpleDataSource dataSource;

    private final RecordParser parser = new RecordParser(0.0);
    private final RecordTransformer transformer = new RecordTransformer(64);

    @BeforeClass
    public static void startDatabase() throws Exception {
        Assume.assumeTrue("Docker is required for this integration test",
                DockerClientFactory.instance().isDockerAvailable());
        postgres = new PostgreSQLContainer("postgres:17-alpine");
        postgres.start();
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(postgres.getJdbcUrl());
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());
        dataSource.setReWriteBatchedInserts(true); // as in production
        execute(Files.readString(Path.of("sql", "V1__migration_target.sql")));
    }

    @AfterClass
    public static void stopDatabase() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Before
    public void emptyTables() throws SQLException {
        execute("TRUNCATE migrated_records, record_window_stats");
    }

    @Test
    public void replayingABatchIsANoOpThatWritesNoNewRowVersions() throws Exception {
        JdbcBatchWriter<MigrationRecord> writer = writer(new MigratedRecordsTable("job-1", 64));
        List<MigrationRecord> batch = List.of(record(1, "2024-03-01T10:00:00Z"), record(2, "2024-03-01T10:00:00Z"),
                record(3, "2024-03-01T10:00:00Z"));

        writer.write(batch);
        List<String> versionsBefore = rowVersions();
        writer.write(batch); // a Dataflow bundle retry
        writer.write(batch);

        assertEquals(3, count("SELECT count(*) FROM migrated_records"));
        // xmin changes whenever PostgreSQL writes a new tuple version. Unchanged xmin proves the
        // content-hash guard prevented the update entirely: no dead tuples, no vacuum debt.
        assertEquals(versionsBefore, rowVersions());
    }

    @Test
    public void anOlderVersionNeverOverwritesANewerOne() throws Exception {
        JdbcBatchWriter<MigrationRecord> writer = writer(new MigratedRecordsTable("job-1", 64));
        MigrationRecord older = record(10, "2024-03-01T10:00:00Z");
        MigrationRecord newer = transform(edit(edgeCaseLine(uuid(10), "2024-03-01T11:00:00Z"),
                n -> n.put("commonBug", "Off-by-one when the array has one element.")));

        writer.write(List.of(newer));
        writer.write(List.of(older)); // out-of-order replay

        assertEquals(newer.contentHash(), string("SELECT content_hash FROM migrated_records WHERE record_id = ?", older.recordId()));
    }

    @Test
    public void eachRowLandsInThePartitionNamedByItsShardId() throws Exception {
        MigrationRecord r = record(20, "2024-03-01T10:00:00Z");
        writer(new MigratedRecordsTable("job-1", 64)).write(List.of(r));

        assertEquals(String.format("migrated_records_p%02d", r.shardId()),
                string("SELECT tableoid::regclass::text FROM migrated_records WHERE record_id = ?", r.recordId()));
    }

    @Test
    public void schemaGuardRefusesAPartitionCountMismatch() throws Exception {
        SchemaGuard.verifyPartitionCount(dataSource, MigratedRecordsTable.TABLE, 64);
        assertThrows(IllegalStateException.class,
                () -> SchemaGuard.verifyPartitionCount(dataSource, MigratedRecordsTable.TABLE, 32));
    }

    @Test
    public void windowStatsKeepTheHighestPaneWhateverTheWriteOrder() throws Exception {
        JdbcBatchWriter<WindowStats> writer = writer(new WindowStatsTable("job-1"));
        writer.write(List.of(pane(2, 5)));
        writer.write(List.of(pane(1, 3))); // stale pane arriving late
        assertEquals(5, count("SELECT record_count FROM record_window_stats"));

        writer.write(List.of(pane(3, 6)));
        assertEquals(6, count("SELECT record_count FROM record_window_stats"));
        assertEquals(2, count("SELECT complexity_avg::bigint FROM record_window_stats"));
    }

    @Test
    public void aRowPostgresRejectsIsIsolatedAndTheRestAreWritten() throws Exception {
        JdbcBatchWriter<MigrationRecord> writer = writer(new MigratedRecordsTable("job-1", 64));
        MigrationRecord good = record(30, "2024-03-01T10:00:00Z");
        MigrationRecord bad = transform(edit(edgeCaseLine(uuid(31), "2024-03-01T10:00:00Z"),
                n -> n.put("topic", "binary\u0000search"))); // PostgreSQL text cannot contain NUL

        JdbcBatchWriter.Outcome<MigrationRecord> outcome = writer.write(List.of(good, bad));

        assertEquals(1, outcome.failures().size());
        assertEquals(bad.recordId(), outcome.failures().get(0).row().recordId());
        assertEquals(1, count("SELECT count(*) FROM migrated_records"));
    }

    private MigrationRecord record(int n, String generatedAt) throws Exception {
        return transform(edgeCaseLine(uuid(n), generatedAt));
    }

    private MigrationRecord transform(String line) throws Exception {
        return transformer.transform(parser.parse(line, Instant.parse("2026-11-28T12:00:00Z")));
    }

    private static WindowStats pane(long paneIndex, long count) {
        long start = Instant.parse("2024-03-01T10:00:00Z").toEpochMilli();
        return new WindowStats(start, start + 300_000, "algorithm_edge_case", "binary search", count, 2.0 * count,
                1.0, 3.0, paneIndex, "LATE", false);
    }

    private static <T> JdbcBatchWriter<T> writer(SqlBinding<T> binding) {
        return new JdbcBatchWriter<>(dataSource, binding, RetryPolicy.withMaxAttempts(3), Thread::sleep, millis -> {
        });
    }

    private static List<String> rowVersions() throws SQLException {
        List<String> versions = new ArrayList<>();
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT record_id::text || ':' || xmin::text FROM migrated_records ORDER BY record_id")) {
            while (rs.next()) {
                versions.add(rs.getString(1));
            }
        }
        return versions;
    }

    private static long count(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static String string(String sql, String recordId) throws SQLException {
        try (Connection c = dataSource.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(recordId));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    private static void execute(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }
}
