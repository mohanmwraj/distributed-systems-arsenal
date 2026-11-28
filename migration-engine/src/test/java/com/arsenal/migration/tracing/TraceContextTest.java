package com.arsenal.migration.tracing;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.List;

import org.junit.Test;

public class TraceContextTest {

    @Test
    public void parsesAndFormatsW3cTraceparent() {
        String header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        TraceContext context = TraceContext.parse(header).orElseThrow();
        assertEquals("4bf92f3577b34da6a3ce929d0e0e4736", context.traceId());
        assertEquals("00f067aa0ba902b7", context.spanId());
        assertTrue(context.sampled());
        assertEquals(header, context.toTraceparent());
    }

    @Test
    public void rejectsHeadersTheSpecSaysToIgnore() {
        List<String> invalid = List.of(
                "",
                "garbage",
                "00-00000000000000000000000000000000-00f067aa0ba902b7-01", // all-zero trace id
                "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01", // all-zero span id
                "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01", // uppercase hex
                "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"); // forbidden version
        for (String header : invalid) {
            assertFalse(header, TraceContext.parse(header).isPresent());
        }
    }

    @Test
    public void parseOrRootNeverThrows() {
        TraceContext context = TraceContext.parseOrRoot("garbage", "record-1");
        assertEquals(32, context.traceId().length());
        assertFalse(context.sampled());
    }

    @Test
    public void rootContextIsDeterministicPerRecord() {
        assertEquals(TraceContext.rootFor("record-1", 0.5), TraceContext.rootFor("record-1", 0.5));
        assertFalse(TraceContext.rootFor("record-1", 0.5).equals(TraceContext.rootFor("record-2", 0.5)));
    }

    @Test
    public void samplingHonoursTheRatio() {
        int sampled = 0;
        int total = 100_000;
        for (int i = 0; i < total; i++) {
            if (TraceContext.rootFor("record-" + i, 0.1).sampled()) {
                sampled++;
            }
        }
        assertTrue("sampled " + sampled, sampled > total * 0.09 && sampled < total * 0.11);
        assertFalse(TraceContext.rootFor("any", 0.0).sampled());
        assertTrue(TraceContext.rootFor("any", 1.0).sampled());
    }
}
