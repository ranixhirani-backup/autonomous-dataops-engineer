package com.rani.ai_agent.incident.model;

import java.util.EnumSet;
import java.util.Set;

/**
 * Lifecycle state machine for an {@link Incident}.
 */
public enum IncidentStatus {
    OPEN,
    INVESTIGATING,
    PLANNED,
    REMEDIATING,
    VERIFYING,
    RESOLVED,
    ESCALATED;

    public Set<IncidentStatus> allowedTransitions() {
        return switch (this) {
            case OPEN -> EnumSet.of(INVESTIGATING, ESCALATED, RESOLVED);
            case INVESTIGATING -> EnumSet.of(PLANNED, ESCALATED, RESOLVED);
            case PLANNED -> EnumSet.of(REMEDIATING, ESCALATED, RESOLVED);
            case REMEDIATING -> EnumSet.of(VERIFYING, ESCALATED);
            case VERIFYING -> EnumSet.of(RESOLVED, INVESTIGATING, ESCALATED);
            case ESCALATED -> EnumSet.of(INVESTIGATING, RESOLVED);
            case RESOLVED -> EnumSet.noneOf(IncidentStatus.class);
        };
    }

    public boolean canTransitionTo(IncidentStatus target) {
        return target != null && allowedTransitions().contains(target);
    }
}
