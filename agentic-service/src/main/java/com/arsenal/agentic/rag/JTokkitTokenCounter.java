package com.arsenal.agentic.rag;

import com.arsenal.agentic.config.ArsenalProperties;
import com.knuddels.jtokkit.Encodings;
import com.knuddels.jtokkit.api.Encoding;
import com.knuddels.jtokkit.api.EncodingResult;
import com.knuddels.jtokkit.api.EncodingType;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Local BPE estimate scaled by a safety factor.
 *
 * <p>Claude's tokenizer is not public, so a local BPE (o200k) is only an approximation, and
 * newer Claude tokenizers can emit up to ~35% more tokens for the same text. Calling
 * {@code count_tokens} per chunk would add a network round trip to every retrieval, so the
 * hot path uses this local estimate multiplied by {@code arsenal.rag.token-safety-factor}.
 *
 * <p>The factor is calibrated in production, not guessed: {@link RagOrchestrator} records the
 * ratio of estimated to actual {@code usage.input_tokens} as the metric
 * {@code arsenal.rag.token_estimate_ratio}. If p99 drifts below 1.0, raise the factor.
 *
 * <p>Uses the "ordinary" encode methods so user text containing special-token strings (e.g.
 * {@code <|endoftext|>}) is counted as text instead of throwing. Encodings are immutable and
 * thread-safe.
 */
@Component
public class JTokkitTokenCounter implements TokenCounter {

    private final Encoding encoding;
    private final double safetyFactor;

    @Autowired
    public JTokkitTokenCounter(ArsenalProperties properties) {
        this(properties.rag().tokenSafetyFactor());
    }

    private JTokkitTokenCounter(double safetyFactor) {
        if (safetyFactor < 1.0) {
            throw new IllegalArgumentException("safetyFactor must be >= 1.0 (estimates must over-count)");
        }
        this.encoding = Encodings.newLazyEncodingRegistry().getEncoding(EncodingType.O200K_BASE);
        this.safetyFactor = safetyFactor;
    }

    public static JTokkitTokenCounter withSafetyFactor(double safetyFactor) {
        return new JTokkitTokenCounter(safetyFactor);
    }

    @Override
    public int count(String text) {
        if (text == null || text.isEmpty()) {
            return 0;
        }
        return (int) Math.ceil(encoding.countTokensOrdinary(text) * safetyFactor);
    }

    @Override
    public String truncate(String text, int maxTokens) {
        if (text == null || text.isEmpty() || maxTokens <= 0) {
            return "";
        }
        int rawBudget = (int) Math.floor(maxTokens / safetyFactor);
        EncodingResult result = encoding.encodeOrdinary(text, rawBudget);
        return result.isTruncated() ? encoding.decode(result.getTokens()) : text;
    }
}
