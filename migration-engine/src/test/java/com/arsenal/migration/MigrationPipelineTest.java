package com.arsenal.migration;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.arsenal.migration.options.MigrationPipelineOptions;
import com.arsenal.migration.options.OptionsValidation;

/**
 * Builds the real topology (all sinks wired) without running it. Graph construction is where
 * Beam rejects incompatible windowing in a Flatten, missing coders and bad transform wiring, so
 * this catches most wiring bugs without GCP.
 */
public class MigrationPipelineTest {

    /** Stable names are a contract: in-place streaming updates match steps by name. */
    private static final List<String> STABLE_STEPS = List.of(
            "ReadDatasets", "Migrate", "Migrate/ParseJson", "Migrate/TransformPayloads", "Migrate/WindowedStats",
            "WriteRecordsToCloudSql", "WriteWindowStatsToCloudSql", "PublishRecordsToPubsub",
            "FlattenAllDeadLetters", "WriteDeadLetters");

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void batchTopologyWiresEveryStageUnderItsStableName() {
        Set<String> steps = build(options(allSinks()));
        assertTrue("missing steps in " + steps, steps.containsAll(STABLE_STEPS));
    }

    @Test
    public void streamingTopologyBuildsWithCompatibleWindowing() {
        List<String> args = allSinks();
        args.add("--streaming=true");
        Set<String> steps = build(options(args));
        assertTrue(steps.containsAll(STABLE_STEPS));
        assertTrue("streaming dead letters are windowed", steps.contains("WriteDeadLetters/WindowForFiles"));
    }

    @Test
    public void dryRunWritesOnlyDeadLetters() {
        Set<String> steps = build(options(new ArrayList<>(List.of("--dryRun=true"))));
        assertTrue(steps.contains("WriteDeadLetters"));
        assertFalse(steps.contains("WriteRecordsToCloudSql"));
        assertFalse(steps.contains("PublishRecordsToPubsub"));
    }

    @Test
    public void invalidOptionCombinationsFailBeforeSubmission() {
        List<List<String>> invalid = List.of(
                List.of(),                                                        // no sink at all
                List.of("--dryRun=true", "--windowType=SLIDING", "--windowSizeMinutes=5", "--windowPeriodMinutes=10"),
                List.of("--cloudSqlInstance=not-an-instance", "--cloudSqlUser=u"),
                List.of("--cloudSqlInstance=proj:us-central1:db"),                 // IAM user missing
                List.of("--cloudSqlInstance=proj:us-central1:db", "--cloudSqlUser=u", "--jdbcUrl=jdbc:postgresql:///x"),
                List.of("--outputTopic=records"),                                  // not a topic path
                List.of("--dryRun=true", "--traceSampleRate=1.5"));
        for (List<String> args : invalid) {
            MigrationPipelineOptions o = options(new ArrayList<>(args));
            assertThrows(args.toString(), IllegalArgumentException.class, () -> OptionsValidation.validate(o));
        }
    }

    private List<String> allSinks() {
        return new ArrayList<>(List.of(
                "--jdbcUrl=jdbc:postgresql://localhost:5432/arsenal",
                "--outputTopic=projects/test-project/topics/migrated-records",
                "--deadLetterTopic=projects/test-project/topics/migration-dlq"));
    }

    private MigrationPipelineOptions options(List<String> extra) {
        // Globs are strings, not Paths ('*' is not a legal Windows path character), and they keep
        // the platform separator: Beam reads "C:/x" as a URI with scheme "c".
        String root = tmp.getRoot().getAbsolutePath() + java.io.File.separator;
        List<String> args = new ArrayList<>(List.of(
                "--inputPattern=" + root + "*.jsonl",
                "--deadLetterPath=" + root + "dlq"));
        args.addAll(extra);
        return PipelineOptionsFactory.fromArgs(args.toArray(String[]::new)).as(MigrationPipelineOptions.class);
    }

    private static Set<String> build(MigrationPipelineOptions options) {
        OptionsValidation.validate(options);
        Pipeline pipeline = Pipeline.create(options);
        MigrationPipeline.build(pipeline, options);
        Set<String> names = new HashSet<>();
        pipeline.traverseTopologically(new Pipeline.PipelineVisitor.Defaults() {
            @Override
            public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
                names.add(node.getFullName());
                return CompositeBehavior.ENTER_TRANSFORM;
            }

            @Override
            public void visitPrimitiveTransform(TransformHierarchy.Node node) {
                names.add(node.getFullName());
            }
        });
        return names;
    }
}
