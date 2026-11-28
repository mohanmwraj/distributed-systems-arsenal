package com.arsenal.agentic.config;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.springframework.beans.factory.annotation.Qualifier;

/**
 * Type-safe qualifiers for the four {@code ChatClient} beans.
 *
 * <p>Why not {@code @Qualifier("routerChatClient")}? String qualifiers fail at runtime when
 * someone renames a bean; annotation qualifiers fail at compile time and are greppable. All
 * four clients share ONE {@code ChatModel} (one connection pool, one retry policy) and differ
 * only in immutable default options, which is the whole point of the ChatClient abstraction.
 */
public final class ChatClients {

    private ChatClients() {
    }

    /** Classifies a request into a route. Low effort, small output budget. */
    @Qualifier
    @Documented
    @Retention(RetentionPolicy.RUNTIME)
    @Target({ElementType.FIELD, ElementType.PARAMETER, ElementType.METHOD, ElementType.TYPE})
    public @interface Router {
    }

    /** Answers user requests and owns the MCP tool-calling loop. */
    @Qualifier
    @Documented
    @Retention(RetentionPolicy.RUNTIME)
    @Target({ElementType.FIELD, ElementType.PARAMETER, ElementType.METHOD, ElementType.TYPE})
    public @interface Agent {
    }

    /** Cheap auxiliary calls such as RAG query expansion. */
    @Qualifier
    @Documented
    @Retention(RetentionPolicy.RUNTIME)
    @Target({ElementType.FIELD, ElementType.PARAMETER, ElementType.METHOD, ElementType.TYPE})
    public @interface Utility {
    }

    /** Bulk structured generation for the synthetic-data pipeline. */
    @Qualifier
    @Documented
    @Retention(RetentionPolicy.RUNTIME)
    @Target({ElementType.FIELD, ElementType.PARAMETER, ElementType.METHOD, ElementType.TYPE})
    public @interface Synthetic {
    }
}
