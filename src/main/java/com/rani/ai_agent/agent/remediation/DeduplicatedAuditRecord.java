package com.rani.ai_agent.agent.remediation;

import java.time.Instant;
import java.util.UUID;

/**
 * Immutable snapshot of a curated row deleted during cross-sheet deduplication.
 */
public record DeduplicatedAuditRecord(
        Long id,
        UUID executionId,
        UUID planId,
        UUID previewId,
        UUID transformationRunId,
        long retainedCuratedId,
        long deletedCuratedId,
        long rawRecordId,
        String retainedSheetName,
        String deletedSheetName,
        String businessKeyHash,
        String rowSnapshotJson,
        Instant deletedAt
) {
}
