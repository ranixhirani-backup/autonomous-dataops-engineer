package com.rani.ai_agent.pipeline.transform;

/**
 * Execution lifecycle states for a transformation and quality validation run.
 */
public enum TransformationRunStatus {
    STARTED,
    COMPLETED,
    COMPLETED_WITH_WARNINGS,
    FAILED
}
