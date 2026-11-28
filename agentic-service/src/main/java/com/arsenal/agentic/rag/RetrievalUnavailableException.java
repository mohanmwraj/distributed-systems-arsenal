package com.arsenal.agentic.rag;

/**
 * Every vector search for a request failed. Surfaced as 503 instead of an empty answer: "the
 * knowledge base has nothing on this" and "the knowledge base is down" must never look the
 * same to a caller.
 */
public class RetrievalUnavailableException extends RuntimeException {

    public RetrievalUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
