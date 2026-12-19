package com.rani.ai_agent.api;

import java.time.Instant;
import java.util.UUID;

import com.rani.ai_agent.incident.model.IncidentEvent;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;

/**
 * API representation of an {@link IncidentEvent}.
 */
public record IncidentEventResponse(
        Long id,
        UUID incidentId,
        IncidentEventType eventType,
        String actor,
        IncidentStatus fromStatus,
        IncidentStatus toStatus,
        String message,
        String metadataJson,
        Instant createdAt
) {

    public static IncidentEventResponse from(IncidentEvent event) {
        return new IncidentEventResponse(
                event.id(),
                event.incidentId(),
                event.eventType(),
                event.actor(),
                event.fromStatus(),
                event.toStatus(),
                event.message(),
                event.metadataJson(),
                event.createdAt()
        );
    }
}
