package com.arsenal.migration.model;

/**
 * A record that can never succeed, however often it is retried: malformed JSON, a schema
 * violation, a failed business rule.
 *
 * <p>The distinction matters operationally. Throwing from a DoFn makes Dataflow retry the bundle:
 * four times in batch before failing the job, forever in streaming. A deterministic failure
 * thrown that way is a poison pill that stalls a streaming pipeline. Every instance of this
 * exception is therefore routed to the dead-letter queue instead of being thrown.
 */
public final class InvalidRecordException extends Exception {

    private final String errorType;
    private final String recordId;

    public InvalidRecordException(String errorType, String message, String recordId) {
        super(message);
        this.errorType = errorType;
        this.recordId = recordId;
    }

    public InvalidRecordException(String errorType, String message) {
        this(errorType, message, null);
    }

    /** Stable, machine-readable failure class, e.g. {@code MALFORMED_JSON}. Used for DLQ triage. */
    public String errorType() {
        return errorType;
    }

    /** The record id, when parsing got far enough to know it; otherwise {@code null}. */
    public String recordId() {
        return recordId;
    }
}
