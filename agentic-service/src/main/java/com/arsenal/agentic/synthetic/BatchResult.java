package com.arsenal.agentic.synthetic;

import java.util.List;

import com.arsenal.agentic.synthetic.GenerationSpec.DatasetKind;

/** Response of the synchronous generation endpoint. */
public record BatchResult(DatasetKind kind, List<SyntheticRecord> records, GenerationStats.Snapshot stats,
        long elapsedMs) {
}
