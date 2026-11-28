package com.arsenal.migration.io;

import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ReadDatasetsTest {

    @Rule
    public final transient TestPipeline pipeline = TestPipeline.create();

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void readsEveryLineOfEveryMatchingFile() throws IOException {
        Path root = tmp.getRoot().toPath();
        Files.write(root.resolve("a.jsonl"), List.of("l1", "l2", "l3"));
        Files.write(root.resolve("b.jsonl"), List.of("l4", "l5"));
        Files.write(root.resolve("ignored.txt"), List.of("not matched"));

        PCollection<String> lines = pipeline.apply(ReadDatasets.once(glob("*.jsonl")));

        PAssert.that(lines).containsInAnyOrder("l1", "l2", "l3", "l4", "l5");
        pipeline.run();
    }

    @Test
    public void aBatchGlobMatchingNothingFailsTheJob() {
        pipeline.apply(ReadDatasets.once(glob("missing-*.jsonl")));
        assertThrows("a typo in the input path must not look like an empty dataset",
                RuntimeException.class, pipeline::run);
    }

    /**
     * Globs are strings, not Paths ('*' is not a legal Windows path character), and they keep the
     * platform separator: Beam reads "C:/x" as a URI with scheme "c".
     */
    private String glob(String pattern) {
        return tmp.getRoot().getAbsolutePath() + java.io.File.separator + pattern;
    }
}
