package com.rani.ai_agent.api;

import java.time.Instant;
import java.util.UUID;

import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunStatus;

/**
 * API representation of a {@link PipelineRun}.
 */
public record IngestionRunResponse(
        UUID runId,
        String sourceFile,
        PipelineRunStatus status,
        long totalRowsRead,
        long totalRowsPersisted,
        long malformedRowCount,
        String errorSummary,
        Instant startedAt,
        Instant finishedAt
) {

    public static IngestionRunResponse from(PipelineRun run) {
        return new IngestionRunResponse(
                run.id(),
                run.sourceFile(),
                run.status(),
                run.totalRowsRead(),
                run.totalRowsPersisted(),
                run.malformedRowCount(),
                run.errorSummary(),
                run.startedAt(),
                run.finishedAt()
        );
    }
}
