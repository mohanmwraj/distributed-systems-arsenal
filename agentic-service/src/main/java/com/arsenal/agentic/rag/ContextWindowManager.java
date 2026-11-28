package com.arsenal.agentic.rag;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import com.arsenal.agentic.config.ArsenalProperties;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Strict context-window budgeting.
 *
 * <pre>
 *   budget = min( maxContextTokens,
 *                 modelWindow - reservedOutput - tokens(system) - tokens(question) - framing )
 * </pre>
 *
 * The model window (1M tokens) is a hard limit; {@code maxContextTokens} is a product decision.
 * Past a point, more context costs more, adds latency and lowers answer quality because the
 * relevant passage gets diluted. The budget is the smaller of the two.
 *
 * <p>Packing is greedy in relevance order. At most one chunk is truncated (at a token
 * boundary, then re-measured), and only if a useful amount still fits. The kept chunks are
 * then reordered so the strongest evidence sits at the start and end of the context, where
 * long-context models attend best (the "lost in the middle" effect).
 *
 * <p>Stateless and thread-safe.
 */
@Component
public class ContextWindowManager {

    /** Per-chunk framing: "[S12] source: docs/runbook.md (chunk 3)" plus separators. */
    static final int PER_CHUNK_OVERHEAD_TOKENS = 24;
    /** Prompt scaffolding around the sources (tags, instructions in the user turn). */
    static final int PROMPT_FRAMING_TOKENS = 64;
    /** Truncating a chunk below this size leaves a fragment too small to cite meaningfully. */
    static final int MIN_USEFUL_TRUNCATED_TOKENS = 96;
    static final String TRUNCATION_MARKER = " [...]";

    public record PackedContext(
            List<RetrievedChunk> chunks,
            int usedTokens,
            int budgetTokens,
            int promptOverheadTokens,
            int droppedChunks,
            int truncatedChunks) {

        public boolean isEmpty() {
            return chunks.isEmpty();
        }
    }

    private final TokenCounter tokens;
    private final int modelContextWindow;
    private final int reservedOutputTokens;
    private final int maxContextTokens;

    /** Injection constructor. Explicit @Autowired because a second (test) constructor exists. */
    @Autowired
    public ContextWindowManager(TokenCounter tokens, ArsenalProperties properties) {
        this(tokens, properties.rag().modelContextWindowTokens(), properties.rag().reservedOutputTokens(),
                properties.rag().maxContextTokens());
    }

    ContextWindowManager(TokenCounter tokens, int modelContextWindow, int reservedOutputTokens, int maxContextTokens) {
        this.tokens = Objects.requireNonNull(tokens, "tokens");
        this.modelContextWindow = modelContextWindow;
        this.reservedOutputTokens = reservedOutputTokens;
        this.maxContextTokens = maxContextTokens;
    }

    public PackedContext pack(List<RetrievedChunk> rankedChunks, String systemPrompt, String question) {
        int overhead = tokens.count(systemPrompt) + tokens.count(question) + PROMPT_FRAMING_TOKENS;
        int budget = Math.max(0, Math.min(maxContextTokens, modelContextWindow - reservedOutputTokens - overhead));

        List<RetrievedChunk> kept = new ArrayList<>();
        int used = 0;
        int dropped = 0;
        int truncated = 0;
        for (RetrievedChunk chunk : rankedChunks) {
            int remaining = budget - used;
            int cost = tokens.count(chunk.text()) + PER_CHUNK_OVERHEAD_TOKENS;
            if (cost <= remaining) {
                kept.add(chunk);
                used += cost;
                continue;
            }
            int textBudget = remaining - PER_CHUNK_OVERHEAD_TOKENS - tokens.count(TRUNCATION_MARKER);
            if (truncated == 0 && textBudget >= MIN_USEFUL_TRUNCATED_TOKENS) {
                String cut = tokens.truncate(chunk.text(), textBudget) + TRUNCATION_MARKER;
                int cutCost = tokens.count(cut) + PER_CHUNK_OVERHEAD_TOKENS;
                // Re-measure: decode(encode(x)) round trips are not perfectly additive.
                if (cutCost <= remaining) {
                    kept.add(chunk.withText(cut));
                    used += cutCost;
                    truncated++;
                    continue;
                }
            }
            dropped++;
        }
        return new PackedContext(primacyRecencyOrder(kept), used, budget, overhead, dropped, truncated);
    }

    /**
     * Reorders a relevance-ranked list as 1, 3, 5, ..., 6, 4, 2: the two strongest items land at
     * the two edges of the context and the weakest in the middle.
     */
    static <T> List<T> primacyRecencyOrder(List<T> ranked) {
        List<T> front = new ArrayList<>();
        List<T> back = new ArrayList<>();
        for (int i = 0; i < ranked.size(); i++) {
            (i % 2 == 0 ? front : back).add(ranked.get(i));
        }
        Collections.reverse(back);
        front.addAll(back);
        return List.copyOf(front);
    }
}
