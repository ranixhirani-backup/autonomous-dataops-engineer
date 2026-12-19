package com.rani.ai_agent.agent.planning;

/**
 * Approval and execution lifecycle states of a {@link RemediationPlan}.
 */
public enum PlanApprovalStatus {
    PENDING_APPROVAL,
    APPROVED,
    REJECTED,
    EXECUTED,
    FAILED,
    NO_ACTION_REQUIRED
}
