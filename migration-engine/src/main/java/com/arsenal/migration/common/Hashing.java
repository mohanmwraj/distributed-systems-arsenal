package com.arsenal.migration.common;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * SHA-256 helpers.
 *
 * <p>{@link MessageDigest} is not thread-safe. Hot paths keep one digest per DoFn instance
 * (Beam never calls one DoFn instance from two threads at once); cold paths such as dead-letter
 * creation take a fresh digest per call.
 */
public final class Hashing {

    private static final HexFormat HEX = HexFormat.of();

    private Hashing() {
    }

    public static MessageDigest newSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java platform must support SHA-256", e);
        }
    }

    public static String sha256Hex(String text) {
        return HEX.formatHex(newSha256().digest(text.getBytes(StandardCharsets.UTF_8)));
    }

    public static String hex(byte[] bytes) {
        return HEX.formatHex(bytes);
    }
}
