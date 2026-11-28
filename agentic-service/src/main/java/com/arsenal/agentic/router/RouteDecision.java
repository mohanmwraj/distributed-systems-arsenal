package com.arsenal.agentic.router;

import com.fasterxml.jackson.annotation.JsonPropertyDescription;

/**
 * Structured output of the routing call. Field descriptions become the JSON Schema the model
 * is asked to follow.
 */
public record RouteDecision(
        @JsonPropertyDescription("The single best route for this request")
        Route route,
        @JsonPropertyDescription("Calibrated probability between 0 and 1 that this route is correct")
        double confidence,
        @JsonPropertyDescription("One short sentence explaining the choice")
        String rationale,
        @JsonPropertyDescription("The request rewritten as a standalone, search-friendly question in the user's "
                + "language, keeping every identifier exactly as written")
        String standaloneQuery) {

    /** Used when routing fails or is too uncertain: send the request to the most capable route. */
    public static RouteDecision fallback(String query, String reason) {
        return new RouteDecision(Route.HYBRID, 0.0, reason, query);
    }

    public String effectiveQuery(String original) {
        return standaloneQuery == null || standaloneQuery.isBlank() ? original : standaloneQuery;
    }
}
