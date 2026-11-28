package com.arsenal.agentic.config;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Executor topology.
 *
 * <p>Request threads: Tomcat runs on virtual threads ({@code spring.threads.virtual.enabled}).
 * Fan-out work (parallel vector searches, parallel tool calls, synthetic batches) runs on one
 * shared virtual-thread-per-task executor defined here.
 *
 * <p>The rule that makes this safe: virtual threads make <em>threads</em> cheap, not
 * <em>downstreams</em>. Nothing here is a pool you size for throughput; every scarce resource
 * (DB connections, LLM rate limits, embedding quota) is protected by an explicit semaphore,
 * rate limiter or pool at the point of use.
 */
@Configuration(proxyBeanMethods = false)
public class ConcurrencyConfiguration {

    public static final String IO_EXECUTOR = "ioExecutor";

    /**
     * {@code shutdownNow} on context close interrupts in-flight work. HTTP requests have already
     * drained by then (graceful shutdown runs first); long-running synthetic jobs are interrupted
     * and marked CANCELLED/FAILED. Durable jobs belong on a queue, which is Phase 2.
     */
    @Bean(name = IO_EXECUTOR, destroyMethod = "shutdownNow")
    ExecutorService ioExecutor() {
        return Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("arsenal-io-", 0).factory());
    }
}
