package com.arsenal.migration.sql;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import javax.sql.DataSource;

import com.zaxxer.hikari.HikariDataSource;

/**
 * One connection pool per worker JVM per configuration.
 *
 * <p><b>The bug this prevents.</b> The obvious design, creating a pool in {@code @Setup}, gives
 * one pool per DoFn <em>instance</em>. A streaming worker runs hundreds of DoFn threads, so 300
 * workers times 300 instances times a pool of 4 is 360,000 connections against a database that
 * accepts a few thousand. Static state is the one place Beam lets workers share resources across
 * DoFn instances, so the pool lives here, keyed by its (serializable, value-equal) config.
 *
 * <p>Pools close on JVM shutdown. Dataflow tears down workers without calling
 * {@code @Teardown} reliably, so connection cleanup must not depend on it.
 */
public final class DataSources {

    private static final ConcurrentMap<SqlConnectionConfig, HikariDataSource> POOLS = new ConcurrentHashMap<>();

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(DataSources::closeAll, "close-jdbc-pools"));
    }

    private DataSources() {
    }

    public static DataSource get(SqlConnectionConfig config) {
        return POOLS.computeIfAbsent(config, c -> new HikariDataSource(c.toHikariConfig()));
    }

    static void closeAll() {
        POOLS.values().forEach(HikariDataSource::close);
        POOLS.clear();
    }
}
