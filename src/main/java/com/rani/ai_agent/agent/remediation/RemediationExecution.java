package com.rani.ai_agent.agent.remediation;

import java.time.Instant;
import java.util.UUID;

import com.rani.ai_agent.agent.planning.RemediationActionType;

/**
 * Persistent execution and verification record for an approved {@code RemediationPlan}.
 */
public record RemediationExecution(
        UUID id,
        UUID planId,
        UUID incidentId,
        RemediationActionType actionType,
        RemediationExecutionStatus status,
        long rowsAffected,
        UUID resultIngestionRunId,
        UUID resultTransformationRunId,
        String beforeMetricsJson,
        String afterMetricsJson,
        Boolean verificationPassed,
        String verificationSummary,
        String executedBy,
        Instant startedAt,
        Instant finishedAt
) {
}
