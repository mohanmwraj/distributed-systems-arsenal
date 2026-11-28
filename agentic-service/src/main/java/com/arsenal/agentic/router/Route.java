package com.arsenal.agentic.router;

/**
 * The capabilities the router can choose between. The descriptions are rendered verbatim into
 * the router's system prompt, so this enum is the single source of truth for routing
 * semantics. Adding a route means adding a constant and a {@link RouteHandler}; the router
 * fails startup if a route has no handler.
 */
public enum Route {

    KNOWLEDGE_BASE("Questions answered by internal engineering documents: runbooks, architecture decision "
            + "records, design docs, postmortems, best practices."),
    ENTERPRISE_DATA("Questions that need live records from the company database: a specific customer, their "
            + "orders, or production incidents for a service."),
    DOCUMENT_STORAGE("Requests to find, list or read specific files in company object storage."),
    HYBRID("Needs both internal documents and live database records, or the right source is genuinely unclear."),
    DIRECT("General software engineering or system design reasoning that needs no company data."),
    OUT_OF_SCOPE("Unrelated to software engineering or company operations, or a request for harmful content.");

    private final String description;

    Route(String description) {
        this.description = description;
    }

    public String description() {
        return description;
    }
}
