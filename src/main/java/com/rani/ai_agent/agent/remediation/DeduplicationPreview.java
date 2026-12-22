package com.rani.ai_agent.agent.remediation;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Persisted dry-run preview for {@code CROSS_SHEET_OVERLAP} curated deduplication.
 */
public record DeduplicationPreview(
        UUID id,
        UUID planId,
        UUID transformationRunId,
        DeduplicationScope scope,
        String businessKeyDefinition,
        int previewVersion,
        String eligibleFingerprint,
        long deletionCount,
        long retainedCount,
        long sameSheetPreservedCount,
        BigDecimal quantityImpact,
        BigDecimal lineTotalImpact,
        List<String> affectedSheets,
        List<Long> retainedIds,
        List<Long> deletedIds,
        List<DeduplicationSamplePair> samplePairs,
        Instant createdAt
) {
}
