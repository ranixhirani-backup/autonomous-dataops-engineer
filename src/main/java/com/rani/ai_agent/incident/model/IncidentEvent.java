package com.rani.ai_agent.incident.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Immutable audit entry in an {@link Incident} timeline.
 */
public record IncidentEvent(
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
}
