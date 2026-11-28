package com.arsenal.agentic.synthetic;

import java.util.List;

import com.arsenal.agentic.synthetic.GenerationSpec.DatasetKind;
import com.arsenal.agentic.synthetic.GenerationSpec.SourceMode;

/**
 * Strategy that produces one batch of rows. Implementations must be thread-safe: the generator
 * calls {@link #generate(BatchPlan)} from many virtual threads at once.
 */
public interface RecordSource {

    /** One unit of work: which cell of the taxonomy to cover, and how many rows to produce. */
    record BatchPlan(DatasetKind kind, int batchIndex, int size, Taxonomy.Stratum stratum, long seed,
            String topicHint) {
    }

    SourceMode mode();

    List<SyntheticRecord> generate(BatchPlan plan);
}
