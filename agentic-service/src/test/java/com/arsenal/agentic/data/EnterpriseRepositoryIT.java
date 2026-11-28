package com.arsenal.agentic.data;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import com.arsenal.agentic.TestFixtures;
import com.arsenal.agentic.config.ArsenalProperties;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the real Flyway migrations (including pgvector) and the repository SQL against
 * PostgreSQL in a container: the same engine as Cloud SQL. Skipped automatically when Docker is
 * not available.
 */
@JdbcTest(properties = "spring.cloud.gcp.sql.enabled=false")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers(disabledWithoutDocker = true)
@Import({EnterpriseRepository.class, EnterpriseRepositoryIT.Config.class})
class EnterpriseRepositoryIT {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(
            DockerImageName.parse("pgvector/pgvector:0.8.7-pg17").asCompatibleSubstituteFor("postgres"));

    @TestConfiguration
    static class Config {
        @Bean
        ArsenalProperties arsenalProperties() {
            return TestFixtures.properties();
        }
    }

    @Autowired
    EnterpriseRepository repository;

    @Test
    void findsSeededCustomer() {
        assertThat(repository.findCustomer("CUST-1001")).hasValueSatisfying(c -> {
            assertThat(c.customerId()).isEqualTo("CUST-1001");
            assertThat(c.tier()).isIn("STANDARD", "PRO", "ENTERPRISE");
        });
        assertThat(repository.findCustomer("CUST-0000")).isEmpty();
    }

    @Test
    void ordersAreNewestFirstFilteredAndLimited() {
        var orders = repository.findOrders("CUST-1001", "DELIVERED", 3);
        assertThat(orders).hasSizeLessThanOrEqualTo(3).allSatisfy(o -> assertThat(o.status()).isEqualTo("DELIVERED"));
        var all = repository.findOrders("CUST-1001", null, 50);
        assertThat(all).isSortedAccordingTo((a, b) -> b.placedAt().compareTo(a.placedAt()));
    }

    @Test
    void incidentsRespectSeverityAndWindow() {
        var incidents = repository.findIncidents("checkout-api", 2,
                OffsetDateTime.of(2026, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC), 50);
        assertThat(incidents).isNotEmpty().allSatisfy(i -> assertThat(i.severity()).isIn("SEV1", "SEV2"));
    }
}
