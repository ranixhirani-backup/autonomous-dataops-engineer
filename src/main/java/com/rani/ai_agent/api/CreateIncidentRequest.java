package com.rani.ai_agent.api;

import java.util.UUID;

import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentType;

/**
 * Request payload to manually open an incident.
 */
public record CreateIncidentRequest(
        IncidentType incidentType,
        IncidentSeverity severity,
        UUID ingestionRunId,
        UUID transformationRunId,
        String checkName,
        String title,
        String summary,
        String actor
) {
}
