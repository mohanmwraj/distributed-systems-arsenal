package com.arsenal.agentic.data;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import com.arsenal.agentic.config.ArsenalProperties;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Read-only access to the enterprise system of record (Cloud SQL for PostgreSQL).
 *
 * <p><b>The LLM never writes SQL.</b> Each MCP tool maps to one allow-listed, parameterized
 * query. A prompt-injected argument can, at worst, select a different customer's row, which the
 * tool layer then constrains further. Defense in depth, from the outside in:
 * <ol>
 *   <li>tool-level argument validation (format allow-lists, clamped limits),</li>
 *   <li>bind parameters only, with no string concatenation of values,</li>
 *   <li>{@code @Transactional(readOnly = true)}: pgjdbc issues {@code BEGIN READ ONLY}, so the
 *       database itself rejects writes,</li>
 *   <li>driver-level {@code maxRows} and {@code queryTimeout}, so a bad plan cannot flood the
 *       context window or pin a pooled connection,</li>
 *   <li>a DB role with SELECT-only grants (deployment concern, see README).</li>
 * </ol>
 */
@Repository
@Transactional(readOnly = true)
public class EnterpriseRepository {

    public record CustomerProfile(
            String customerId, String fullName, String tier, String region,
            BigDecimal lifetimeValue, OffsetDateTime createdAt) {
    }

    public record OrderSummary(
            String orderId, String customerId, String status, BigDecimal totalAmount,
            String currency, OffsetDateTime placedAt) {
    }

    public record ServiceIncident(
            String incidentId, String serviceName, String severity, String status, String title,
            String summary, OffsetDateTime openedAt, OffsetDateTime resolvedAt) {
    }

    private final JdbcClient jdbc;

    public EnterpriseRepository(DataSource dataSource, ArsenalProperties properties) {
        JdbcTemplate template = new JdbcTemplate(dataSource);
        template.setQueryTimeout((int) Math.max(1, properties.tools().queryTimeout().toSeconds()));
        template.setMaxRows(properties.tools().maxRows());
        template.setFetchSize(Math.min(100, properties.tools().maxRows()));
        this.jdbc = JdbcClient.create(template);
    }

    public Optional<CustomerProfile> findCustomer(String customerId) {
        return jdbc.sql("""
                        SELECT customer_id, full_name, tier, region, lifetime_value, created_at
                        FROM customers
                        WHERE customer_id = :customerId
                        """)
                .param("customerId", customerId)
                .query(CustomerProfile.class)
                .optional();
    }

    /**
     * Optional filters are added as static SQL fragments rather than {@code (:x IS NULL OR ...)}:
     * PostgreSQL cannot infer the type of an untyped NULL bind, and a single catch-all plan is
     * usually worse than two specific ones.
     */
    public List<OrderSummary> findOrders(String customerId, String status, int limit) {
        String sql = """
                SELECT order_id, customer_id, status, total_amount, currency, placed_at
                FROM orders
                WHERE customer_id = :customerId
                """
                + (status == null ? "" : "  AND status = :status\n")
                + "ORDER BY placed_at DESC\nLIMIT :limit";
        JdbcClient.StatementSpec spec = jdbc.sql(sql)
                .param("customerId", customerId)
                .param("limit", limit);
        if (status != null) {
            spec = spec.param("status", status);
        }
        return spec.query(OrderSummary.class).list();
    }

    public List<ServiceIncident> findIncidents(String serviceName, int maxSeverityLevel, OffsetDateTime since,
            int limit) {
        return jdbc.sql("""
                        SELECT incident_id, service_name, 'SEV' || severity AS severity, status, title,
                               summary, opened_at, resolved_at
                        FROM service_incidents
                        WHERE service_name = :serviceName
                          AND severity <= :maxSeverityLevel
                          AND opened_at >= :since
                        ORDER BY opened_at DESC
                        LIMIT :limit
                        """)
                .param("serviceName", serviceName)
                .param("maxSeverityLevel", maxSeverityLevel)
                .param("since", since)
                .param("limit", limit)
                .query(ServiceIncident.class)
                .list();
    }
}
