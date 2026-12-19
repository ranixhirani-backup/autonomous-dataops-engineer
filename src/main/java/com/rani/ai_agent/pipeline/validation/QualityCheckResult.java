package com.rani.ai_agent.pipeline.validation;

import java.time.Instant;
import java.util.UUID;

/**
 * Persisted result of a batch-level quality check or anomaly threshold evaluation.
 */
public record QualityCheckResult(
        Long id,
        UUID transformationRunId,
        UUID ingestionRunId,
        String checkName,
        QualityCheckStatus status,
        long affectedCount,
        long totalCount,
        double measuredRate,
        double threshold,
        String details,
        Instant checkedAt
) {
}
