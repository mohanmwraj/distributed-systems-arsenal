package com.arsenal.migration.sql;

import static org.junit.Assert.assertEquals;

import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;

import org.junit.Test;

import com.arsenal.migration.sql.SqlErrorClassifier.Category;

public class SqlErrorClassifierTest {

    @Test
    public void unwrapsTheRealCauseFromPgjdbcBatchExceptions() {
        // pgjdbc reports a failed batch as a BatchUpdateException with no useful state; the
        // server's error is chained via getNextException().
        BatchUpdateException batch = new BatchUpdateException("Batch entry 3 was aborted", null, 0, new int[0]);
        batch.setNextException(new SQLException("invalid input syntax for type uuid", "22P02"));
        assertEquals(Category.ROW_PERMANENT, SqlErrorClassifier.classify(batch));
    }

    @Test
    public void classifiesBySqlStateClass() {
        assertEquals(Category.TRANSIENT, classify("40001"));  // serialization failure
        assertEquals(Category.TRANSIENT, classify("40P01"));  // deadlock
        assertEquals(Category.TRANSIENT, classify("08006"));  // connection failure
        assertEquals(Category.TRANSIENT, classify("53300"));  // too many connections
        assertEquals(Category.TRANSIENT, classify("57014"));  // statement timeout
        assertEquals(Category.TRANSIENT, classify("57P01"));  // admin shutdown (failover)
        assertEquals(Category.ROW_PERMANENT, classify("23514")); // check violation
        assertEquals(Category.ROW_PERMANENT, classify("22021")); // invalid byte sequence
        assertEquals(Category.SYSTEMIC, classify("42P01"));   // undefined table
        assertEquals(Category.SYSTEMIC, classify("42501"));   // insufficient privilege
        assertEquals(Category.SYSTEMIC, classify("25006"));   // read-only transaction (replica)
        assertEquals(Category.SYSTEMIC, classify("28000"));   // invalid authorization
    }

    @Test
    public void exceptionsWithoutStateAreTransient() {
        assertEquals(Category.TRANSIENT, SqlErrorClassifier.classify(new SQLException("socket closed")));
        assertEquals(Category.TRANSIENT,
                SqlErrorClassifier.classify(new SQLTransientConnectionException("pool timeout", "08001")));
    }

    @Test
    public void theMostSevereErrorInAChainWins() {
        SQLException top = new SQLException("bad row", "22P02");
        top.setNextException(new SQLException("permission denied", "42501"));
        assertEquals("a systemic cause must never be downgraded to a dead letter",
                Category.SYSTEMIC, SqlErrorClassifier.classify(top));
    }

    private static Category classify(String state) {
        return SqlErrorClassifier.classify(new SQLException("error " + state, state));
    }
}
