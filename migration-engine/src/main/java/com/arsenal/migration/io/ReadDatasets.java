package com.arsenal.migration.io;

import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.fs.EmptyMatchTreatment;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.Watch;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;

/**
 * Reads the lines of every file matching a glob, once (batch backfill) or continuously
 * (streaming: watch for newly finalized Phase 1 datasets).
 *
 * <p><b>Why match, open, readFiles</b> instead of {@code TextIO.read().from(glob)}: the same
 * transform serves both modes, and the file list is expanded at run time rather than at job
 * submission. With millions of files, expanding and splitting at submission makes the job graph
 * enormous and can time out the launch.
 *
 * <p><b>Parallelism within a file:</b> {@code readFiles} splits each file into byte ranges
 * (64 MB by default) and reshuffles the ranges, so one 500 GB file is read by hundreds of
 * workers, and Dataflow's dynamic work rebalancing splits stragglers further. This needs
 * <em>splittable</em> files: a gzip file is read start to finish by a single worker, whatever
 * its size. Producers writing terabyte-scale data should write uncompressed or many shards.
 *
 * <p>GCS makes an object visible only when its upload is finalized, so continuous matching
 * never reads a half-written dataset.
 */
public final class ReadDatasets extends PTransform<PBegin, PCollection<String>> {

    private final String filepattern;
    private final Duration pollInterval;

    private ReadDatasets(String filepattern, Duration pollInterval) {
        this.filepattern = filepattern;
        this.pollInterval = pollInterval;
    }

    /** Batch: match once. An empty match fails the job, because a typo in the glob is not "no data". */
    public static ReadDatasets once(String filepattern) {
        return new ReadDatasets(filepattern, null);
    }

    /** Streaming: poll forever; each new file is read exactly once. */
    public static ReadDatasets continuously(String filepattern, Duration pollInterval) {
        return new ReadDatasets(filepattern, pollInterval);
    }

    @Override
    public PCollection<String> expand(PBegin begin) {
        FileIO.Match match = FileIO.match().filepattern(filepattern);
        match = pollInterval == null
                ? match.withEmptyMatchTreatment(EmptyMatchTreatment.DISALLOW)
                : match.continuously(pollInterval, Watch.Growth.<String>never())
                        .withEmptyMatchTreatment(EmptyMatchTreatment.ALLOW);
        return begin
                .apply("MatchFiles", match)
                .apply("OpenFiles", FileIO.readMatches())
                .apply("ReadLines", TextIO.readFiles());
    }
}
