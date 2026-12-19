package com.rani.ai_agent.api;

import java.time.Instant;
import java.util.UUID;

import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;

/**
 * API representation of an {@link Incident}.
 */
public record IncidentResponse(
        UUID id,
        IncidentType incidentType,
        IncidentSeverity severity,
        IncidentStatus status,
        UUID ingestionRunId,
        UUID transformationRunId,
        String checkName,
        String title,
        String summary,
        String rootCause,
        String resolutionNotes,
        Instant detectedAt,
        Instant updatedAt,
        Instant resolvedAt
) {

    public static IncidentResponse from(Incident incident) {
        return new IncidentResponse(
                incident.id(),
                incident.incidentType(),
                incident.severity(),
                incident.status(),
                incident.ingestionRunId(),
                incident.transformationRunId(),
                incident.checkName(),
                incident.title(),
                incident.summary(),
                incident.rootCause(),
                incident.resolutionNotes(),
                incident.detectedAt(),
                incident.updatedAt(),
                incident.resolvedAt()
        );
    }
}
