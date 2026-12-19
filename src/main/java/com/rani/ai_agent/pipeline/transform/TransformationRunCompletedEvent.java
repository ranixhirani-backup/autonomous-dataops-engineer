package com.rani.ai_agent.pipeline.transform;

import java.util.List;

import com.rani.ai_agent.pipeline.validation.QualityCheckResult;

/**
 * Domain event published when a transformation and quality-check run reaches a terminal state.
 */
public record TransformationRunCompletedEvent(
        TransformationRun run,
        List<QualityCheckResult> qualityChecks
) {
}
