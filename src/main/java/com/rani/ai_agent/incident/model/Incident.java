package com.rani.ai_agent.incident.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Persistent record of a pipeline failure or data quality incident.
 */
public record Incident(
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
}
