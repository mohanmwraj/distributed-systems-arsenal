package com.arsenal.migration.sql;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import javax.sql.DataSource;

/**
 * Just enough of a transactional key-value database behind JDBC interfaces (via dynamic
 * proxies) to exercise {@link JdbcBatchWriter}: commit and rollback, batch and single-row
 * execution, and injectable transient, row-level and systemic failures with pgjdbc-shaped
 * exceptions. Parameter 1 is the key, parameter 2 the value.
 */
final class FakeDatabase {

    final Map<String, String> committed = new LinkedHashMap<>();
    final List<Integer> executedBatchSizes = new ArrayList<>();
    int singleRowExecutions;
    int connectionsOpened;

    int transientFailuresRemaining;
    String transientState = "40001";
    String systemicState;
    Predicate<String> poisonKey = key -> false;
    String poisonState = "22P02";

    DataSource dataSource() {
        return proxy(DataSource.class, (p, method, args) -> switch (method.getName()) {
            case "getConnection" -> connection();
            default -> throw new UnsupportedOperationException(method.getName());
        });
    }

    private Connection connection() {
        connectionsOpened++;
        Map<String, String> pending = new LinkedHashMap<>();
        boolean[] autoCommit = {true};
        return proxy(Connection.class, (p, method, args) -> switch (method.getName()) {
            case "setAutoCommit" -> {
                autoCommit[0] = (Boolean) args[0];
                yield null;
            }
            case "getAutoCommit" -> autoCommit[0];
            case "commit" -> {
                committed.putAll(pending);
                pending.clear();
                yield null;
            }
            case "rollback", "close" -> {
                pending.clear(); // uncommitted work is discarded
                yield null;
            }
            case "prepareStatement" -> statement(pending, autoCommit);
            default -> throw new UnsupportedOperationException(method.getName());
        });
    }

    private PreparedStatement statement(Map<String, String> pending, boolean[] autoCommit) {
        Map<Integer, Object> params = new HashMap<>();
        List<Map<Integer, Object>> batch = new ArrayList<>();
        return proxy(PreparedStatement.class, (p, method, args) -> {
            String name = method.getName();
            if (name.startsWith("set") && args != null && args.length >= 2 && args[0] instanceof Integer index) {
                params.put(index, args[1]);
                return null;
            }
            return switch (name) {
                case "addBatch" -> {
                    batch.add(new HashMap<>(params));
                    params.clear();
                    yield null;
                }
                case "executeBatch" -> {
                    executedBatchSizes.add(batch.size());
                    int[] counts = new int[batch.size()];
                    for (int i = 0; i < batch.size(); i++) {
                        counts[i] = apply(batch.get(i), pending, true);
                    }
                    batch.clear();
                    yield counts;
                }
                case "executeUpdate" -> {
                    singleRowExecutions++;
                    int count = apply(params, pending, false);
                    if (autoCommit[0]) {
                        committed.putAll(pending);
                        pending.clear();
                    }
                    yield count;
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException(name);
            };
        });
    }

    private int apply(Map<Integer, Object> row, Map<String, String> pending, boolean inBatch) throws SQLException {
        if (systemicState != null) {
            throw new SQLException("systemic failure", systemicState);
        }
        if (transientFailuresRemaining > 0) {
            transientFailuresRemaining--;
            throw new SQLException("transient failure", transientState);
        }
        String key = (String) row.get(1);
        if (poisonKey.test(key)) {
            SQLException cause = new SQLException("invalid input for key " + key, poisonState);
            if (inBatch) {
                BatchUpdateException batchError = new BatchUpdateException("Batch entry was aborted", null, 0, new int[0]);
                batchError.setNextException(cause);
                throw batchError;
            }
            throw cause;
        }
        pending.put(key, (String) row.get(2));
        return 1;
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return (T) Proxy.newProxyInstance(FakeDatabase.class.getClassLoader(), new Class<?>[] {type}, handler);
    }
}
