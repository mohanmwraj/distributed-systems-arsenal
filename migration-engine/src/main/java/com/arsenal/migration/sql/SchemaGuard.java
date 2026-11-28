package com.arsenal.migration.sql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import javax.sql.DataSource;

/**
 * Startup checks that turn silent mass dead-lettering into an immediate, explained failure.
 *
 * <p>If {@code --tablePartitions} disagreed with the DDL, rows for missing partitions would fail
 * with SQLState 23514 ("no partition of relation found for row"). That is a row-level error
 * class, so they would be dead-lettered one by one: a "successful" job that migrated a fraction
 * of the data. Checking the partition count once per worker JVM costs one query.
 */
public final class SchemaGuard {

    private static final Set<String> VERIFIED = ConcurrentHashMap.newKeySet();

    private SchemaGuard() {
    }

    public static void verifyPartitionCount(DataSource dataSource, String table, int expected) throws SQLException {
        String cacheKey = System.identityHashCode(dataSource) + "/" + table + "/" + expected;
        if (VERIFIED.contains(cacheKey)) {
            return;
        }
        String sql = "SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass(?)";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, table);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                long actual = rs.getLong(1);
                if (actual != expected) {
                    throw new IllegalStateException("Expected " + expected + " partitions of " + table + " but found "
                            + actual + ". Apply migration-engine/sql/V1__migration_target.sql and keep "
                            + "--tablePartitions equal to the partition count in the DDL.");
                }
            }
        }
        VERIFIED.add(cacheKey);
    }
}
