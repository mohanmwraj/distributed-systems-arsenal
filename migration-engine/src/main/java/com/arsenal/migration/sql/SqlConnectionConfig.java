package com.arsenal.migration.sql;

import java.io.Serializable;

import com.zaxxer.hikari.HikariConfig;

/**
 * How workers reach Cloud SQL. Serializable and value-comparable, so it doubles as the key of
 * the per-JVM pool cache in {@link DataSources}.
 *
 * <p>Two modes:
 * <ul>
 *   <li><b>Cloud SQL (production):</b> the Cloud SQL Java connector opens TLS connections and
 *       authenticates as the worker service account with IAM database authentication. No
 *       password exists anywhere, which matters because pipeline options are visible to anyone
 *       who can view the Dataflow job.</li>
 *   <li><b>{@code jdbcUrl} (local runs and tests):</b> any PostgreSQL URL.</li>
 * </ul>
 *
 * @param maxPoolSize connections per worker JVM, shared by every DoFn thread on that worker
 */
public record SqlConnectionConfig(
        String jdbcUrl,
        String cloudSqlInstance,
        String database,
        String user,
        String ipTypes,
        int maxPoolSize,
        String applicationName) implements Serializable {

    public static SqlConnectionConfig cloudSql(String instance, String database, String iamUser, String ipTypes,
            int maxPoolSize, String applicationName) {
        return new SqlConnectionConfig(null, instance, database, iamUser, ipTypes, maxPoolSize, applicationName);
    }

    public static SqlConnectionConfig jdbc(String jdbcUrl, int maxPoolSize, String applicationName) {
        return new SqlConnectionConfig(jdbcUrl, null, null, null, null, maxPoolSize, applicationName);
    }

    HikariConfig toHikariConfig() {
        HikariConfig config = new HikariConfig();
        config.setPoolName("arsenal-migration-sql");
        if (jdbcUrl != null) {
            config.setJdbcUrl(jdbcUrl);
        } else {
            config.setJdbcUrl("jdbc:postgresql:///" + database);
            config.setUsername(user);
            config.addDataSourceProperty("socketFactory", "com.google.cloud.sql.postgres.SocketFactory");
            config.addDataSourceProperty("cloudSqlInstance", cloudSqlInstance);
            config.addDataSourceProperty("enableIamAuth", "true");
            config.addDataSourceProperty("ipTypes", ipTypes);
            // The connector provides TLS; driver-level SSL on top of it is redundant.
            config.addDataSourceProperty("sslmode", "disable");
        }
        // pgjdbc rewrites a batch of single-row INSERTs into multi-row INSERTs: one round trip
        // and one plan per batch instead of per row. The cost is SUCCESS_NO_INFO update counts.
        config.addDataSourceProperty("reWriteBatchedInserts", "true");
        config.addDataSourceProperty("ApplicationName", applicationName);
        config.addDataSourceProperty("tcpKeepAlive", "true");
        // A server-side cap so one stuck statement cannot pin a connection indefinitely.
        config.addDataSourceProperty("options", "-c statement_timeout=120000");

        config.setMaximumPoolSize(maxPoolSize);
        // Transient workers that never run the write stage hold zero connections, and idle
        // connections close quickly when the autoscaler scales the write stage down.
        config.setMinimumIdle(0);
        config.setIdleTimeout(60_000);
        // Waiting for a pooled connection is the backpressure point: DoFn threads block here
        // rather than opening more connections than the database can serve.
        config.setConnectionTimeout(30_000);
        config.setMaxLifetime(1_800_000);
        // Don't connect in the constructor: pool creation sits inside computeIfAbsent and must
        // be fast. The first getConnection() surfaces any connectivity error.
        config.setInitializationFailTimeout(-1);
        return config;
    }
}
