package com.rani.ai_agent.agent.investigation;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.incident.model.Incident;

/**
 * Deterministic evidence bundle collected directly from PostgreSQL repositories prior to model reasoning.
 */
public record ObservedEvidence(
        Incident incident,
        UUID resolvedIngestionRunId,
        UUID resolvedTransformationRunId,
        Map<String, Object> ingestionSummary,
        Map<String, Object> rawStats,
        Map<String, Object> transformationSummary,
        List<Map<String, Object>> qualityChecks,
        Map<String, Object> quarantinedSummary,
        Map<String, Object> curatedStats,
        List<Map<String, Object>> historicalSimilar
) {

    public boolean hasSufficientEvidence() {
        boolean hasIngestion = ingestionSummary != null && !ingestionSummary.containsKey("error");
        boolean hasTransformation = transformationSummary != null && !transformationSummary.containsKey("error");
        return hasIngestion || hasTransformation;
    }

    public Map<String, Object> toFactsMap() {
        Map<String, Object> facts = new LinkedHashMap<>();
        facts.put("incidentId", incident.id().toString());
        facts.put("incidentType", incident.incidentType().name());
        facts.put("severity", incident.severity().name());
        facts.put("checkName", incident.checkName());
        facts.put("title", incident.title());
        facts.put("summary", incident.summary());
        if (resolvedIngestionRunId != null) {
            facts.put("ingestionRunId", resolvedIngestionRunId.toString());
        }
        if (resolvedTransformationRunId != null) {
            facts.put("transformationRunId", resolvedTransformationRunId.toString());
        }
        if (ingestionSummary != null) {
            facts.put("ingestionSummary", ingestionSummary);
        }
        if (rawStats != null) {
            facts.put("rawStats", rawStats);
        }
        if (transformationSummary != null) {
            facts.put("transformationSummary", transformationSummary);
        }
        if (qualityChecks != null && !qualityChecks.isEmpty()) {
            facts.put("qualityChecks", qualityChecks);
        }
        if (quarantinedSummary != null) {
            facts.put("quarantinedSummary", quarantinedSummary);
        }
        if (curatedStats != null) {
            facts.put("curatedStats", curatedStats);
        }
        facts.put("historicalSimilarCount", historicalSimilar != null ? historicalSimilar.size() : 0);
        return facts;
    }
}
