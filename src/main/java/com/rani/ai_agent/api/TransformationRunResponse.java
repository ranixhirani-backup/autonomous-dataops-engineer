package com.rani.ai_agent.api;

import java.time.Instant;
import java.util.UUID;

import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunStatus;

/**
 * API representation of a {@link TransformationRun}.
 */
public record TransformationRunResponse(
        UUID runId,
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

    public static TransformationRunResponse from(TransformationRun run) {
        return new TransformationRunResponse(
                run.id(),
                run.ingestionRunId(),
                run.status(),
                run.totalRawRecords(),
                run.curatedCount(),
                run.quarantinedCount(),
                run.missingCustomerIdCount(),
                run.missingDescriptionCount(),
                run.cancellationCount(),
                run.warningCount(),
                run.failureCount(),
                run.errorSummary(),
                run.startedAt(),
                run.finishedAt()
        );
    }
}
