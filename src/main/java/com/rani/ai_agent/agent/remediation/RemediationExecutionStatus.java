package com.rani.ai_agent.agent.remediation;

/**
 * Execution outcome status for a {@link RemediationExecution}.
 */
public enum RemediationExecutionStatus {
    SUCCEEDED,
    FAILED,
    ESCALATED,
    SKIPPED
}
