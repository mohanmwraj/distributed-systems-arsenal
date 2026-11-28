package com.arsenal.agentic.rag;

/**
 * Hot-path token estimation for context budgeting.
 *
 * <p>Implementations must be conservative (over-count): an under-estimate overflows the budget,
 * an over-estimate merely packs slightly less context.
 */
public interface TokenCounter {

    int count(String text);

    /** Truncates {@code text} so that {@link #count(String)} of the result is at most {@code maxTokens}. */
    String truncate(String text, int maxTokens);
}
