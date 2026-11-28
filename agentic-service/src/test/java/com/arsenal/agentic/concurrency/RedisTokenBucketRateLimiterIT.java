package com.arsenal.agentic.concurrency;

import java.time.Duration;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the Lua token bucket against real Redis (the Memorystore version family). Two limiter
 * instances on one key stand in for two pods: the limit must hold for the pair, not for each.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisTokenBucketRateLimiterIT {

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine")).withExposedPorts(6379);

    static LettuceConnectionFactory connections;
    static StringRedisTemplate redis;

    @BeforeAll
    static void connect() {
        connections = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379)));
        connections.afterPropertiesSet();
        connections.start();
        redis = new StringRedisTemplate(connections);
    }

    @AfterAll
    static void disconnect() {
        connections.destroy();
    }

    @BeforeEach
    void flush() {
        redis.execute((org.springframework.data.redis.core.RedisCallback<Void>) c -> {
            c.serverCommands().flushAll();
            return null;
        });
    }

    @Test
    void theBurstIsSharedAcrossReplicas() throws InterruptedException {
        // Rate is tiny so no refill happens during the test.
        RedisTokenBucketRateLimiter podA = new RedisTokenBucketRateLimiter(redis, "it:shared", 0.001, 10);
        RedisTokenBucketRateLimiter podB = new RedisTokenBucketRateLimiter(redis, "it:shared", 0.001, 10);

        int granted = 0;
        for (int i = 0; i < 10; i++) {
            granted += podA.tryAcquire(Duration.ZERO) ? 1 : 0;
            granted += podB.tryAcquire(Duration.ZERO) ? 1 : 0;
        }

        assertThat(granted).as("10 permits for the fleet, not 10 per pod").isEqualTo(10);
    }

    @Test
    void refillsAtTheConfiguredRateAndWaitsForIt() throws InterruptedException {
        RedisTokenBucketRateLimiter limiter = new RedisTokenBucketRateLimiter(redis, "it:refill", 20, 1);
        assertThat(limiter.tryAcquire(Duration.ZERO)).isTrue();
        assertThat(limiter.tryAcquire(Duration.ZERO)).as("bucket empty").isFalse();

        long started = System.nanoTime();
        assertThat(limiter.tryAcquire(Duration.ofSeconds(1))).as("one token every 50 ms").isTrue();
        long waitedMs = (System.nanoTime() - started) / 1_000_000;
        assertThat(waitedMs).isBetween(20L, 500L);
    }

    @Test
    void theStateKeyExpiresOnceTheBucketWouldBeFull() throws InterruptedException {
        new RedisTokenBucketRateLimiter(redis, "it:ttl", 100, 50).tryAcquire(Duration.ZERO);

        Long ttlMs = redis.getExpire("it:ttl", java.util.concurrent.TimeUnit.MILLISECONDS);
        // 50 tokens at 100/s refill in 500 ms, plus the 1 s margin.
        assertThat(ttlMs).isBetween(1_000L, 1_500L);
        assertThat(redis.opsForHash().entries("it:ttl")).containsKeys("tokens", "ts");
    }
}
