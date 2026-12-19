package com.rani.ai_agent.agent.planning;

import java.util.Map;

/**
 * Structured remediation plan schema returned by Gemini or deterministic planner.
 */
public record ModelPlanDraft(
        RemediationActionType actionType,
        String rationale,
        Map<String, String> parameters,
        long estimatedAffectedRows,
        RiskLevel riskLevel
) {
}
