package com.rani.ai_agent.pipeline.transform;

import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecord;

/**
 * Result of transforming and validating a single {@code raw_retail_record}.
 */
public record TransformOutcome(
        CuratedRetailTransaction curated,
        QuarantinedRetailRecord quarantined
) {

    public boolean isCurated() {
        return curated != null;
    }

    public static TransformOutcome curated(CuratedRetailTransaction transaction) {
        return new TransformOutcome(transaction, null);
    }

    public static TransformOutcome quarantined(QuarantinedRetailRecord record) {
        return new TransformOutcome(null, record);
    }
}
