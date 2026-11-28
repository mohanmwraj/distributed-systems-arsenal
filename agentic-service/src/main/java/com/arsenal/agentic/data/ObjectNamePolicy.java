package com.arsenal.agentic.data;

import java.util.List;
import java.util.Objects;

/**
 * Allow-list for object names an agent (or an ingestion request) may touch.
 *
 * <p>Tool arguments come from the model, and the model's input can come from a hostile
 * document. Anything that reaches storage is therefore validated like untrusted user input:
 * explicit prefix allow-list, no traversal segments, no control characters.
 */
public final class ObjectNamePolicy {

    private static final int MAX_NAME_LENGTH = 512;

    private final List<String> allowedPrefixes;

    public ObjectNamePolicy(List<String> allowedPrefixes) {
        this.allowedPrefixes = List.copyOf(Objects.requireNonNull(allowedPrefixes, "allowedPrefixes"));
        if (this.allowedPrefixes.isEmpty()) {
            throw new IllegalArgumentException("At least one allowed prefix is required");
        }
    }

    /**
     * Returns the name unchanged if it is allowed.
     *
     * @throws IllegalArgumentException with a message the model can act on
     */
    public String requireAllowed(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Object name or prefix must not be blank. Allowed prefixes: "
                    + allowedPrefixes);
        }
        if (name.length() > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException("Object name exceeds " + MAX_NAME_LENGTH + " characters");
        }
        if (name.startsWith("/") || name.contains("\\") || name.contains("//")) {
            throw new IllegalArgumentException("Object names must be relative paths using single forward slashes");
        }
        for (String segment : name.split("/")) {
            if (segment.equals("..") || segment.equals(".")) {
                throw new IllegalArgumentException("Object names must not contain '.' or '..' segments");
            }
        }
        if (name.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Object names must not contain control characters");
        }
        if (allowedPrefixes.stream().noneMatch(name::startsWith)) {
            throw new IllegalArgumentException("'" + name + "' is outside the allowed prefixes " + allowedPrefixes);
        }
        return name;
    }

    public List<String> allowedPrefixes() {
        return allowedPrefixes;
    }
}
