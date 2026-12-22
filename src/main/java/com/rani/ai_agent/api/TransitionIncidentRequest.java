package com.rani.ai_agent.api;

import java.util.UUID;

import com.rani.ai_agent.incident.model.IncidentStatus;

/**
 * Request payload to transition an incident through its lifecycle state machine.
 */
public record TransitionIncidentRequest(
        IncidentStatus targetStatus,
        String actor,
        String message,
        String rootCause,
        String resolutionNotes,
        UUID previewId,
        Integer previewVersion
) {
    public TransitionIncidentRequest(
            IncidentStatus targetStatus,
            String actor,
            String message,
            String rootCause,
            String resolutionNotes
    ) {
        this(targetStatus, actor, message, rootCause, resolutionNotes, null, null);
    }
}
