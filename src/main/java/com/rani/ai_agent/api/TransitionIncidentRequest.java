package com.rani.ai_agent.api;

import com.rani.ai_agent.incident.model.IncidentStatus;

/**
 * Request payload to transition an incident through its lifecycle state machine.
 */
public record TransitionIncidentRequest(
        IncidentStatus targetStatus,
        String actor,
        String message,
        String rootCause,
        String resolutionNotes
) {
}
