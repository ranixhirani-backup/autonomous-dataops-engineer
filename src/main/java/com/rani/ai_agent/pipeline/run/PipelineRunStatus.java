package com.rani.ai_agent.pipeline.run;

/**
 * Execution lifecycle states for a single pipeline ingestion run.
 */
public enum PipelineRunStatus {
    STARTED,
    COMPLETED,
    COMPLETED_WITH_ERRORS,
    FAILED
}
