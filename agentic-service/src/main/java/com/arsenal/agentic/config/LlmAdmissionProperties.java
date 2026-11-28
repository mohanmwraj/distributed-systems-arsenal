package com.arsenal.agentic.config;

import java.time.Duration;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Global admission control for Claude calls ({@code arsenal.llm-admission.*}). It is applied in
 * {@code AnthropicSdkChatModel}, the single place every route, tool iteration and synthetic batch
 * passes through, so it bounds total calls per second whatever the mix of endpoints.
 *
 * @param backend             {@code NONE} (default: unchanged behaviour), {@code LOCAL} (one
 *                            bucket per replica) or {@code REDIS} (one bucket for the fleet,
 *                            with a per-replica fallback)
 * @param requestsPerSecond   sustained Claude calls per second, for the whole fleet with
 *                            {@code REDIS}, or per replica with {@code LOCAL}
 * @param burst               bucket capacity
 * @param acquireTimeout      how long a request may wait for a permit before it gets a 429
 * @param redisKey            the shared bucket's key
 * @param expectedReplicas    divides the global rate to size the per-replica fallback used
 *                            while Redis is unavailable
 * @param circuitOpenDuration how long Redis is bypassed after a failure
 */
@Validated
@ConfigurationProperties("arsenal.llm-admission")
public record LlmAdmissionProperties(
        @DefaultValue("NONE") @NotNull Backend backend,
        @DefaultValue("50") @Positive double requestsPerSecond,
        @DefaultValue("100") @Min(1) int burst,
        @DefaultValue("2s") @NotNull Duration acquireTimeout,
        @DefaultValue("arsenal:llm-admission") @NotBlank String redisKey,
        @DefaultValue("1") @Min(1) int expectedReplicas,
        @DefaultValue("10s") @NotNull Duration circuitOpenDuration) {

    public enum Backend {
        NONE, LOCAL, REDIS
    }
}
