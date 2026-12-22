package com.rani.ai_agent.agent.planning;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Persistent typed remediation plan linked to an incident and investigation.
 */
public record RemediationPlan(
        UUID id,
        UUID incidentId,
        UUID investigationId,
        RemediationActionType actionType,
        PlanApprovalStatus approvalStatus,
        UUID targetIngestionRunId,
        UUID targetTransformationRunId,
        String rationale,
        Map<String, String> parameters,
        long estimatedAffectedRows,
        RiskLevel riskLevel,
        String idempotencyKey,
        String approvedBy,
        Instant approvedAt,
        String rejectionReason,
        UUID approvedPreviewId,
        Integer approvedPreviewVersion,
        String approvedPreviewFingerprint,
        Instant createdAt,
        Instant updatedAt
) {
    public RemediationPlan(
            UUID id,
            UUID incidentId,
            UUID investigationId,
            RemediationActionType actionType,
            PlanApprovalStatus approvalStatus,
            UUID targetIngestionRunId,
            UUID targetTransformationRunId,
            String rationale,
            Map<String, String> parameters,
            long estimatedAffectedRows,
            RiskLevel riskLevel,
            String idempotencyKey,
            String approvedBy,
            Instant approvedAt,
            String rejectionReason,
            Instant createdAt,
            Instant updatedAt
    ) {
        this(
                id,
                incidentId,
                investigationId,
                actionType,
                approvalStatus,
                targetIngestionRunId,
                targetTransformationRunId,
                rationale,
                parameters,
                estimatedAffectedRows,
                riskLevel,
                idempotencyKey,
                approvedBy,
                approvedAt,
                rejectionReason,
                null,
                null,
                null,
                createdAt,
                updatedAt
        );
    }
}
