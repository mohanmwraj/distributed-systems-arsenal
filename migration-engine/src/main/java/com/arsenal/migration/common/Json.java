package com.arsenal.migration.common;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;

/**
 * One configured {@link ObjectMapper} per worker JVM.
 *
 * <p>An ObjectMapper is thread-safe once configured and expensive to build. DoFns are serialized
 * and shipped to workers, but static fields are not serialized, so every DoFn instance on a
 * worker shares this one instance. Building a mapper per element is a classic Dataflow CPU and
 * GC sink.
 *
 * <p>Input is untrusted, so parsing is strict:
 * <ul>
 *   <li>Duplicate keys are rejected. {@code {"id":"a","id":"b"}} means different things to
 *       different parsers, which is how parser-differential bugs reach a database.</li>
 *   <li>Trailing tokens are rejected, so {@code {"id":"a"} garbage} is not silently accepted.</li>
 *   <li>Nesting depth is capped, because deep nesting is a stack-overflow vector, not data.</li>
 * </ul>
 */
public final class Json {

    private static final int MAX_NESTING_DEPTH = 64;

    public static final ObjectMapper MAPPER = JsonMapper.builder(JsonFactory.builder()
                    .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(MAX_NESTING_DEPTH).build())
                    .build())
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .build();

    private Json() {
    }
}
