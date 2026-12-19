package com.rani.ai_agent.pipeline.ingestion;

import com.rani.ai_agent.pipeline.run.PipelineRun;

/**
 * Domain event published when an ingestion run reaches a terminal state.
 */
public record IngestionRunCompletedEvent(PipelineRun run) {
}
