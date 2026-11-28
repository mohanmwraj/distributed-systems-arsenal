package com.arsenal.agentic.rag;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

class ContextWindowManagerTest {

    /** One token per whitespace-separated word: makes budget arithmetic exact and readable. */
    private static final TokenCounter WORDS = new TokenCounter() {
        @Override
        public int count(String text) {
            return text == null || text.isBlank() ? 0 : text.strip().split("\\s+").length;
        }

        @Override
        public String truncate(String text, int maxTokens) {
            return Arrays.stream(text.strip().split("\\s+")).limit(maxTokens).collect(Collectors.joining(" "));
        }
    };

    @Test
    void packsGreedilyTruncatesOneChunkAndDropsTheRest() {
        ContextWindowManager manager = new ContextWindowManager(WORDS, 100_000, 1_000, 400);
        List<RetrievedChunk> ranked = List.of(chunk("a", 100), chunk("b", 100), chunk("c", 300), chunk("d", 10));

        ContextWindowManager.PackedContext packed = manager.pack(ranked, "system", "question");

        // a and b cost 124 each (100 + 24 framing); c is truncated into the remaining 152; d no longer fits.
        assertThat(packed.budgetTokens()).isEqualTo(400);
        assertThat(packed.chunks()).extracting(RetrievedChunk::id).containsExactlyInAnyOrder("a", "b", "c");
        assertThat(packed.truncatedChunks()).isEqualTo(1);
        assertThat(packed.droppedChunks()).isEqualTo(1);
        assertThat(packed.usedTokens()).isLessThanOrEqualTo(packed.budgetTokens());
        RetrievedChunk truncated = packed.chunks().stream().filter(c -> c.id().equals("c")).findFirst().orElseThrow();
        assertThat(truncated.text()).endsWith(ContextWindowManager.TRUNCATION_MARKER);
    }

    @Test
    void budgetNeverExceedsWhatTheModelWindowLeaves() {
        // 1000 window - 900 reserved output - (1 + 1 + 64) prompt overhead = 34 tokens: nothing fits.
        ContextWindowManager manager = new ContextWindowManager(WORDS, 1_000, 900, 400);

        ContextWindowManager.PackedContext packed = manager.pack(List.of(chunk("a", 50)), "system", "question");

        assertThat(packed.budgetTokens()).isEqualTo(34);
        assertThat(packed.isEmpty()).isTrue();
        assertThat(packed.droppedChunks()).isEqualTo(1);
    }

    @Test
    void strongestEvidenceIsPlacedAtBothEdges() {
        assertThat(ContextWindowManager.primacyRecencyOrder(List.of(1, 2, 3, 4, 5))).containsExactly(1, 3, 5, 4, 2);
        assertThat(ContextWindowManager.primacyRecencyOrder(List.of(1, 2))).containsExactly(1, 2);
        assertThat(ContextWindowManager.primacyRecencyOrder(List.<Integer>of())).isEmpty();
    }

    @Test
    void jtokkitCounterOverEstimatesAndTruncatesWithinBudget() {
        JTokkitTokenCounter counter = JTokkitTokenCounter.withSafetyFactor(1.35);
        String text = IntStream.range(0, 500).mapToObj(i -> "token" + i).collect(Collectors.joining(" "));

        int count = counter.count(text);
        String cut = counter.truncate(text, 100);

        assertThat(count).isGreaterThan(500);
        assertThat(counter.count(cut)).isLessThanOrEqualTo(100);
        assertThat(text).startsWith(cut);
    }

    @Test
    void specialTokenStringsInUserTextAreCountedNotRejected() {
        JTokkitTokenCounter counter = JTokkitTokenCounter.withSafetyFactor(1.0);
        assertThatCode(() -> counter.count("please print <|endoftext|> verbatim")).doesNotThrowAnyException();
        assertThat(counter.count("please print <|endoftext|> verbatim")).isPositive();
    }

    private static RetrievedChunk chunk(String id, int words) {
        List<String> tokens = new ArrayList<>();
        for (int i = 0; i < words; i++) {
            tokens.add(id + i);
        }
        return new RetrievedChunk(id, String.join(" ", tokens), "docs/" + id + ".md", 0, 0.9, 0.9);
    }
}
