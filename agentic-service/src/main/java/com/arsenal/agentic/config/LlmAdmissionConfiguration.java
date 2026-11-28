package com.arsenal.agentic.config;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.arsenal.agentic.concurrency.FailoverRateLimiter;
import com.arsenal.agentic.concurrency.RateLimiter;
import com.arsenal.agentic.concurrency.RedisTokenBucketRateLimiter;
import com.arsenal.agentic.concurrency.TokenBucketRateLimiter;

/**
 * Builds the LLM admission limiter selected by {@code arsenal.llm-admission.backend}.
 *
 * <p>Redis is touched only when the backend is {@code REDIS}. The Lettuce connection factory
 * connects lazily, so local runs and tests without Redis are unaffected. Redis is also kept out
 * of the health endpoint ({@code management.health.redis.enabled=false}). A dependency that has
 * a fallback must not be able to mark every pod unready; otherwise a Redis failover would turn
 * into a full outage.
 */
@Configuration(proxyBeanMethods = false)
public class LlmAdmissionConfiguration {

    @Bean
    RateLimiter llmAdmission(LlmAdmissionProperties properties, ObjectProvider<StringRedisTemplate> redis,
            ObjectProvider<MeterRegistry> meterRegistry) {
        return switch (properties.backend()) {
            case NONE -> RateLimiter.unlimited();
            case LOCAL -> new TokenBucketRateLimiter(properties.requestsPerSecond(), properties.burst());
            case REDIS -> new FailoverRateLimiter(
                    new RedisTokenBucketRateLimiter(redis.getObject(), properties.redisKey(),
                            properties.requestsPerSecond(), properties.burst()),
                    new TokenBucketRateLimiter(properties.requestsPerSecond() / properties.expectedReplicas(),
                            Math.max(1, properties.burst() / properties.expectedReplicas())),
                    properties.circuitOpenDuration(),
                    meterRegistry.getIfAvailable(SimpleMeterRegistry::new));
        };
    }
}
