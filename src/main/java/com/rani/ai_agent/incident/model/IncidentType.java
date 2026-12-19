package com.rani.ai_agent.incident.model;

/**
 * Classification of pipeline and data quality incidents.
 */
public enum IncidentType {
    INGESTION_FAILURE,
    MALFORMED_RAW_ROWS,
    TRANSFORMATION_FAILURE,
    QUALITY_CHECK_FAILURE,
    QUALITY_CHECK_WARNING,
    MANUAL
}
