package com.arsenal.migration.sql;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.IdentityHashMap;
import java.util.Map;

/**
 * Decides what a SQL failure means for the pipeline. There are three outcomes, not two:
 *
 * <ul>
 *   <li><b>TRANSIENT</b>: retry with backoff (connection loss, deadlock, serialization failure,
 *       too many connections, statement timeout, failover). If retries run out, throw, and
 *       Dataflow retries the whole bundle.</li>
 *   <li><b>ROW_PERMANENT</b>: this row can never be written (bad data, constraint violation).
 *       Isolate it and dead-letter it; the rest of the batch proceeds.</li>
 *   <li><b>SYSTEMIC</b>: <em>nothing</em> can be written (missing table, missing privilege,
 *       wrong database, read-only replica). Fail loudly. Dead-lettering here would silently
 *       divert the entire dataset to the DLQ while the job reports success, the worst possible
 *       outcome for a migration.</li>
 * </ul>
 *
 * <p>Classification is by SQLState class (the first two characters), which PostgreSQL documents
 * as stable across versions. pgjdbc reports the real cause of a failed batch via
 * {@link SQLException#getNextException()}; the top-level {@code BatchUpdateException} often has
 * a generic or null state. Every exception in the chain is examined, and the most severe
 * classification wins.
 */
public final class SqlErrorClassifier {

    public enum Category {
        // Declared in increasing severity; the most severe in a chain wins.
        TRANSIENT, ROW_PERMANENT, SYSTEMIC
    }

    private SqlErrorClassifier() {
    }

    public static Category classify(SQLException error) {
        Category worst = Category.TRANSIENT;
        Map<Throwable, Boolean> seen = new IdentityHashMap<>();
        for (Throwable current = error; current != null && seen.put(current, Boolean.TRUE) == null; ) {
            if (current instanceof SQLException sql) {
                Category category = classifyOne(sql);
                if (category.compareTo(worst) > 0) {
                    worst = category;
                }
                current = sql.getNextException() != null ? sql.getNextException() : sql.getCause();
            } else {
                current = current.getCause();
            }
        }
        return worst;
    }

    static Category classifyOne(SQLException error) {
        String state = error.getSQLState();
        if (state == null || state.length() < 2) {
            // No server state: typically an I/O failure or a pool timeout.
            return Category.TRANSIENT;
        }
        if (error instanceof SQLTransientException || error instanceof SQLRecoverableException) {
            return Category.TRANSIENT;
        }
        return switch (state.substring(0, 2)) {
            case "08" -> Category.TRANSIENT;          // connection exception
            case "40" -> Category.TRANSIENT;          // serialization failure, deadlock
            case "53" -> Category.TRANSIENT;          // insufficient resources (too many connections)
            case "57" -> state.equals("57014") || state.startsWith("57P")
                    ? Category.TRANSIENT              // statement timeout, admin/crash shutdown
                    : Category.SYSTEMIC;
            case "55" -> state.equals("55P03")
                    ? Category.TRANSIENT              // lock not available
                    : Category.SYSTEMIC;
            case "21", "22", "23" -> Category.ROW_PERMANENT; // cardinality, data exception, integrity
            case "25" -> Category.SYSTEMIC;           // e.g. 25006 read-only transaction (writing to a replica)
            case "28" -> Category.SYSTEMIC;           // authorization
            case "3D", "3F" -> Category.SYSTEMIC;     // database or schema does not exist
            case "42" -> Category.SYSTEMIC;           // undefined table/column, insufficient privilege
            case "0A" -> Category.SYSTEMIC;           // feature not supported
            default -> Category.TRANSIENT;            // unknown: bounded retries, then fail loudly
        };
    }
}
