package com.rani.ai_agent.agent.investigation;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.agent.AgentMode;

/**
 * Persisted root-cause investigation record separating deterministic observed facts from model hypotheses.
 */
public record AgentInvestigation(
        UUID id,
        UUID incidentId,
        AgentMode mode,
        String modelName,
        InvestigationStatus status,
        String observedFactsJson,
        String probableRootCause,
        ConfidenceLevel confidence,
        List<String> supportingEvidence,
        String affectedScope,
        String potentialImpact,
        List<String> alternativeExplanations,
        List<String> recommendedNextSteps,
        String rawModelResponse,
        Instant createdAt
) {
}
