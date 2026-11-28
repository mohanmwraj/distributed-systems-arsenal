package com.arsenal.migration.transform;

import java.text.Normalizer;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Text canonicalization applied before hashing.
 *
 * <p>Without it, the same sentence written by two producers (one emitting "é" as U+00E9, the
 * other as "e" plus U+0301; one with a trailing newline) hashes differently, and the
 * "unchanged content" no-op in the sink never fires. NFC plus whitespace folding makes the
 * content hash a function of meaning rather than of encoding accidents.
 */
public final class TextNormalizer {

    /** {@code UNICODE_CHARACTER_CLASS} makes {@code \s} match NBSP and other Unicode spaces too. */
    private static final Pattern WHITESPACE_RUN = Pattern.compile("\\s+", Pattern.UNICODE_CHARACTER_CLASS);

    private TextNormalizer() {
    }

    /** Prose: NFC, internal whitespace runs folded to one space, stripped. */
    public static String prose(String text) {
        return WHITESPACE_RUN.matcher(Normalizer.normalize(text, Normalizer.Form.NFC)).replaceAll(" ").strip();
    }

    /**
     * Verbatim fields (test inputs, code): NFC only. Whitespace inside {@code "  a  b"} may be the
     * very edge case being described, so it is preserved.
     */
    public static String exact(String text) {
        return Normalizer.normalize(text, Normalizer.Form.NFC);
    }

    /** Enumerated labels: prose rules plus lower case, so "Hard " and "hard" are one value. */
    public static String label(String text) {
        return prose(text).toLowerCase(Locale.ROOT);
    }
}
