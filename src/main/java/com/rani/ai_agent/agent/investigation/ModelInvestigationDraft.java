package com.rani.ai_agent.agent.investigation;

import java.util.List;

/**
 * Structured response schema produced by Gemini (or deterministic mock) during root-cause analysis.
 */
public record ModelInvestigationDraft(
        String probableRootCause,
        ConfidenceLevel confidence,
        List<String> supportingEvidence,
        String affectedScope,
        String potentialImpact,
        List<String> alternativeExplanations,
        List<String> recommendedNextSteps
) {
}
