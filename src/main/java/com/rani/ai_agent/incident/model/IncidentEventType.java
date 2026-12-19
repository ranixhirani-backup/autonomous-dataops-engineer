package com.rani.ai_agent.incident.model;

/**
 * Event types recorded in an incident's append-only audit timeline.
 */
public enum IncidentEventType {
    DETECTED,
    STATUS_CHANGED,
    INVESTIGATION_NOTE,
    PLAN_PROPOSED,
    REMEDIATION_EXECUTED,
    VERIFICATION_RESULT,
    RESOLVED,
    ESCALATED,
    COMMENT
}
