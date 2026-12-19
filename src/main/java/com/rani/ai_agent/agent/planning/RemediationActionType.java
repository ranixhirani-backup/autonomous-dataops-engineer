package com.rani.ai_agent.agent.planning;

/**
 * Bounded, allowlisted remediation action types supported by the DataOps agent.
 */
public enum RemediationActionType {
    QUARANTINE_INVALID_ROWS,
    DEDUPLICATE_BATCH,
    NORMALIZE_FIELDS,
    REPLAY_BATCH,
    RETRY_TRANSFORMATION,
    MARK_CANCELLATION_TYPE,
    ESCALATE_TO_HUMAN,
    NO_ACTION_REQUIRED
}
