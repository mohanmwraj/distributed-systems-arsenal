package com.arsenal.agentic.api;

import java.time.Duration;
import java.util.NoSuchElementException;

import com.anthropic.errors.AnthropicServiceException;
import com.anthropic.errors.RateLimitException;
import com.arsenal.agentic.concurrency.CapacityExceededException;
import com.arsenal.agentic.rag.RetrievalUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * Maps failures to RFC 9457 problem details. Two status codes carry most of the meaning:
 * <ul>
 *   <li><b>429</b>: <em>this service</em> is shedding load (bulkhead, rate limit, job slots).
 *       {@code Retry-After} tells well-behaved clients when to come back.</li>
 *   <li><b>503</b>: a <em>dependency</em> is unavailable (the LLM provider after SDK retries,
 *       or the vector store).</li>
 * </ul>
 * Distinguishing the two tells on-call engineers whether to scale this service or look at a
 * dependency.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(CapacityExceededException.class)
    ResponseEntity<ProblemDetail> capacity(CapacityExceededException e) {
        return withRetryAfter(problem(HttpStatus.TOO_MANY_REQUESTS, "Capacity exceeded", e.getMessage()),
                e.retryAfter());
    }

    @ExceptionHandler(RateLimitException.class)
    ResponseEntity<ProblemDetail> upstreamRateLimited(RateLimitException e) {
        log.warn("LLM provider rate limit persisted after SDK retries: {}", e.getMessage());
        return withRetryAfter(problem(HttpStatus.SERVICE_UNAVAILABLE, "Model provider rate limited",
                "The model provider is rate limiting requests. Retry later."), Duration.ofSeconds(30));
    }

    @ExceptionHandler(AnthropicServiceException.class)
    ResponseEntity<ProblemDetail> upstreamError(AnthropicServiceException e) {
        log.error("LLM provider error (HTTP {}): {}", e.statusCode(), e.getMessage());
        HttpStatus status = e.statusCode() >= 500 ? HttpStatus.SERVICE_UNAVAILABLE : HttpStatus.BAD_GATEWAY;
        return ResponseEntity.status(status).body(problem(status, "Model provider error",
                "The model provider returned HTTP " + e.statusCode() + "."));
    }

    @ExceptionHandler(RetrievalUnavailableException.class)
    ResponseEntity<ProblemDetail> retrievalUnavailable(RetrievalUnavailableException e) {
        log.error("Vector search unavailable", e);
        return withRetryAfter(problem(HttpStatus.SERVICE_UNAVAILABLE, "Knowledge base unavailable",
                "Vector search is temporarily unavailable."), Duration.ofSeconds(10));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<ProblemDetail> badRequest(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(problem(HttpStatus.BAD_REQUEST, "Invalid request", e.getMessage()));
    }

    @ExceptionHandler(NoSuchElementException.class)
    ResponseEntity<ProblemDetail> notFound(NoSuchElementException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(problem(HttpStatus.NOT_FOUND, "Not found", e.getMessage()));
    }

    private static ProblemDetail problem(HttpStatus status, String title, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setTitle(title);
        return problem;
    }

    private static ResponseEntity<ProblemDetail> withRetryAfter(ProblemDetail problem, Duration retryAfter) {
        return ResponseEntity.status(problem.getStatus())
                .header(HttpHeaders.RETRY_AFTER, Long.toString(Math.max(1, retryAfter.toSeconds())))
                .body(problem);
    }
}
