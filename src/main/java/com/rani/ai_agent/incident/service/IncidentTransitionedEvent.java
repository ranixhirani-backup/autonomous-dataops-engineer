package com.rani.ai_agent.incident.service;

import com.rani.ai_agent.incident.model.Incident;

/**
 * Domain event published when an {@link Incident} transitions between lifecycle states.
 */
public record IncidentTransitionedEvent(
        Incident previous,
        Incident updated,
        String actor,
        String message
) {
}
