package com.arsenal.agentic.config;

import java.time.Duration;
import java.util.List;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Every tunable in one immutable, validated tree.
 *
 * <p>Records + constructor binding mean the configuration object is immutable after startup,
 * so it is safe to share across thousands of virtual threads with no synchronization. Bean
 * Validation runs at boot: a bad value fails the deployment instead of failing the 10,000th
 * request at 3 a.m.
 */
@Validated
@ConfigurationProperties(prefix = "arsenal")
public record ArsenalProperties(
        @Valid @NotNull Llm llm,
        @Valid @NotNull Router router,
        @Valid @NotNull Rag rag,
        @Valid @NotNull Synthetic synthetic,
        @Valid @NotNull Tools tools,
        @Valid @NotNull Storage storage) {

    private static final String EFFORT = "low|medium|high|xhigh|max";

    /**
     * Claude transport settings shared by every ChatClient: one HTTP connection pool, one retry
     * policy, one place to change the model.
     */
    public record Llm(
            String apiKey,
            String baseUrl,
            @NotBlank String model,
            /* Non-streaming requests stay at or below ~16K output tokens to remain inside SDK HTTP timeouts. */
            @Min(256) @Max(16000) int maxTokens,
            @NotNull Duration timeout,
            /* The SDK's retries are the ONLY retry layer for model calls (see README: retry amplification). */
            @Min(0) @Max(5) int maxRetries,
            @Min(1) @Max(32) int maxToolIterations,
            @NotNull Duration toolTimeout,
            @Min(1000) int maxToolResultChars,
            boolean serverSideFallbacks,
            @Pattern(regexp = EFFORT) String effort) {
    }

    public record Router(
            @NotBlank String model,
            @Min(256) @Max(16000) int maxTokens,
            @Pattern(regexp = EFFORT) String effort,
            @DecimalMin("0.0") @DecimalMax("1.0") double minConfidence) {
    }

    public record Rag(
            @Min(1) @Max(100) int topKPerQuery,
            @DecimalMin("0.0") @DecimalMax("1.0") double similarityThreshold,
            @Min(1) @Max(6) int queryVariants,
            @Min(1) int rrfK,
            @DecimalMin("0.0") @DecimalMax("1.0") double mmrLambda,
            @Min(1) @Max(50) int maxChunks,
            @Min(1000) int modelContextWindowTokens,
            @Min(256) int reservedOutputTokens,
            @Min(256) int maxContextTokens,
            @DecimalMin("1.0") @DecimalMax("3.0") double tokenSafetyFactor,
            @NotNull Duration retrievalTimeout,
            @Min(64) @Max(2048) int chunkSizeTokens,
            @Min(1024) int maxDocumentBytes,
            @Min(1) @Max(64) int ingestionConcurrency,
            @Pattern(regexp = EFFORT) String effort) {
    }

    public record Synthetic(
            @Min(1) @Max(1024) int maxConcurrentLlmCalls,
            @Min(1) @Max(64) int maxConcurrentJobs,
            @Min(1) @Max(1024) int maxInFlightBatchesPerJob,
            @DecimalMin("0.1") double llmRequestsPerSecond,
            @Min(1) int llmBurst,
            @Min(1) @Max(100) int recordsPerBatch,
            @Min(1) int maxRecordsPerJob,
            @Min(1) int maxRecordsPerSyncRequest,
            @NotNull Duration permitTimeout,
            @Min(16) int sinkQueueCapacity,
            @NotBlank String outputPrefix,
            @NotNull Duration jobRetention,
            @Pattern(regexp = EFFORT) String effort) {
    }

    public record Tools(
            @Min(1) @Max(500) int maxRows,
            @Min(256) int maxDocumentChars,
            @NotEmpty List<@NotBlank String> allowedDocumentPrefixes,
            @NotNull Duration queryTimeout) {
    }

    public record Storage(@NotBlank String bucket, String emulatorHost) {
    }
}
