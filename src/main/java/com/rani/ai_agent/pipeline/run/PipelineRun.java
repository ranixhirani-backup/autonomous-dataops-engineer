package com.rani.ai_agent.pipeline.run;

import java.time.Instant;
import java.util.UUID;

/**
 * Persistent metadata and aggregate counters for an ingestion run.
 */
public record PipelineRun(
        UUID id,
        String sourceFile,
        PipelineRunStatus status,
        long totalRowsRead,
        long totalRowsPersisted,
        long malformedRowCount,
        String errorSummary,
        Instant startedAt,
        Instant finishedAt
) {

    public static PipelineRun started(UUID id, String sourceFile, Instant startedAt) {
        return new PipelineRun(id, sourceFile, PipelineRunStatus.STARTED, 0L, 0L, 0L, null, startedAt, null);
    }
}
