package com.rani.ai_agent.pipeline.transform;

import java.time.Instant;
import java.util.UUID;

/**
 * Persistent metadata and quality summary for a transformation run over an ingested batch.
 */
public record TransformationRun(
        UUID id,
        UUID ingestionRunId,
        TransformationRunStatus status,
        long totalRawRecords,
        long curatedCount,
        long quarantinedCount,
        long missingCustomerIdCount,
        long missingDescriptionCount,
        long cancellationCount,
        int warningCount,
        int failureCount,
        String errorSummary,
        Instant startedAt,
        Instant finishedAt
) {

    public static TransformationRun started(UUID id, UUID ingestionRunId, Instant startedAt) {
        return new TransformationRun(
                id,
                ingestionRunId,
                TransformationRunStatus.STARTED,
                0L, 0L, 0L, 0L, 0L, 0L,
                0, 0,
                null,
                startedAt,
                null
        );
    }
}
