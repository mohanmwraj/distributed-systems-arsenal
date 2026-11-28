package com.arsenal.agentic.synthetic;

/**
 * A batch produced no usable rows. {@code retryable} separates content failures that are worth
 * one more attempt (unparseable or truncated output) from ones that are not (a refusal). This
 * is distinct from transport failures, which the SDK already retried.
 */
public class BatchGenerationException extends RuntimeException {

    private final boolean retryable;

    public BatchGenerationException(String message, boolean retryable) {
        super(message);
        this.retryable = retryable;
    }

    public boolean retryable() {
        return retryable;
    }
}
