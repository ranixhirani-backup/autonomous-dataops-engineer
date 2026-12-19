package com.rani.ai_agent.api;

import com.rani.ai_agent.incident.model.IncidentEventType;

/**
 * Request payload to append an audit event to an incident timeline.
 */
public record AddIncidentEventRequest(
        IncidentEventType eventType,
        String actor,
        String message,
        String metadataJson
) {
}
