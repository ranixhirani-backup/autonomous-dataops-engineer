package com.rani.ai_agent.incident.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Spring JDBC repository for {@link Incident} persistence and queries.
 */
@Repository
public class IncidentRepository {

    private final JdbcClient jdbcClient;

    public IncidentRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public void insert(Incident incident) {
        String sql = """
                INSERT INTO incident (
                    id, incident_type, severity, status,
                    ingestion_run_id, transformation_run_id, check_name,
                    title, summary, root_cause, resolution_notes,
                    detected_at, updated_at, resolved_at
                ) VALUES (
                    :id, :incidentType, :severity, :status,
                    :ingestionRunId, :transformationRunId, :checkName,
                    :title, :summary, :rootCause, :resolutionNotes,
                    :detectedAt, :updatedAt, :resolvedAt
                )
                """;
        jdbcClient.sql(sql)
                .param("id", incident.id())
                .param("incidentType", incident.incidentType().name())
                .param("severity", incident.severity().name())
                .param("status", incident.status().name())
                .param("ingestionRunId", incident.ingestionRunId(), Types.OTHER)
                .param("transformationRunId", incident.transformationRunId(), Types.OTHER)
                .param("checkName", incident.checkName(), Types.VARCHAR)
                .param("title", incident.title())
                .param("summary", incident.summary())
                .param("rootCause", incident.rootCause(), Types.VARCHAR)
                .param("resolutionNotes", incident.resolutionNotes(), Types.VARCHAR)
                .param("detectedAt", toOffsetDateTime(incident.detectedAt()))
                .param("updatedAt", toOffsetDateTime(incident.updatedAt()))
                .param("resolvedAt", toOffsetDateTime(incident.resolvedAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                .update();
    }

    public void updateLifecycle(
            UUID id,
            IncidentStatus status,
            String rootCause,
            String resolutionNotes,
            Instant updatedAt,
            Instant resolvedAt
    ) {
        String sql = """
                UPDATE incident
                SET status = :status,
                    root_cause = :rootCause,
                    resolution_notes = :resolutionNotes,
                    updated_at = :updatedAt,
                    resolved_at = :resolvedAt
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("status", status.name())
                .param("rootCause", rootCause, Types.VARCHAR)
                .param("resolutionNotes", resolutionNotes, Types.VARCHAR)
                .param("updatedAt", toOffsetDateTime(updatedAt))
                .param("resolvedAt", toOffsetDateTime(resolvedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                .update();
    }

    public Optional<Incident> findById(UUID id) {
        String sql = """
                SELECT id, incident_type, severity, status,
                       ingestion_run_id, transformation_run_id, check_name,
                       title, summary, root_cause, resolution_notes,
                       detected_at, updated_at, resolved_at
                FROM incident
                WHERE id = :id
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(IncidentRepository::mapRow)
                .optional();
    }

    public List<Incident> findFiltered(IncidentStatus status, IncidentSeverity severity, int limit) {
        StringBuilder sql = new StringBuilder("""
                SELECT id, incident_type, severity, status,
                       ingestion_run_id, transformation_run_id, check_name,
                       title, summary, root_cause, resolution_notes,
                       detected_at, updated_at, resolved_at
                FROM incident
                WHERE 1 = 1
                """);
        Map<String, Object> params = new LinkedHashMap<>();
        if (status != null) {
            sql.append(" AND status = :status");
            params.put("status", status.name());
        }
        if (severity != null) {
            sql.append(" AND severity = :severity");
            params.put("severity", severity.name());
        }
        sql.append(" ORDER BY detected_at DESC LIMIT :limit");
        params.put("limit", limit);

        JdbcClient.StatementSpec spec = jdbcClient.sql(sql.toString());
        for (Map.Entry<String, Object> entry : params.entrySet()) {
            spec = spec.param(entry.getKey(), entry.getValue());
        }
        return spec.query(IncidentRepository::mapRow).list();
    }

    public List<Incident> findByIngestionRunId(UUID ingestionRunId) {
        String sql = """
                SELECT id, incident_type, severity, status,
                       ingestion_run_id, transformation_run_id, check_name,
                       title, summary, root_cause, resolution_notes,
                       detected_at, updated_at, resolved_at
                FROM incident
                WHERE ingestion_run_id = :ingestionRunId
                ORDER BY detected_at DESC
                """;
        return jdbcClient.sql(sql)
                .param("ingestionRunId", ingestionRunId)
                .query(IncidentRepository::mapRow)
                .list();
    }

    public List<Incident> findByTransformationRunId(UUID transformationRunId) {
        String sql = """
                SELECT id, incident_type, severity, status,
                       ingestion_run_id, transformation_run_id, check_name,
                       title, summary, root_cause, resolution_notes,
                       detected_at, updated_at, resolved_at
                FROM incident
                WHERE transformation_run_id = :transformationRunId
                ORDER BY detected_at DESC
                """;
        return jdbcClient.sql(sql)
                .param("transformationRunId", transformationRunId)
                .query(IncidentRepository::mapRow)
                .list();
    }

    public List<Incident> findHistoricalSimilar(
            IncidentType incidentType,
            String checkName,
            UUID excludeIncidentId,
            int limit
    ) {
        StringBuilder sql = new StringBuilder("""
                SELECT id, incident_type, severity, status,
                       ingestion_run_id, transformation_run_id, check_name,
                       title, summary, root_cause, resolution_notes,
                       detected_at, updated_at, resolved_at
                FROM incident
                WHERE incident_type = :incidentType
                  AND id <> :excludeId
                """);
        if (checkName != null && !checkName.isBlank()) {
            sql.append(" AND check_name = :checkName");
        }
        sql.append(" ORDER BY detected_at DESC LIMIT :limit");

        JdbcClient.StatementSpec spec = jdbcClient.sql(sql.toString())
                .param("incidentType", incidentType.name())
                .param("excludeId", excludeIncidentId)
                .param("limit", limit);
        if (checkName != null && !checkName.isBlank()) {
            spec = spec.param("checkName", checkName);
        }
        return spec.query(IncidentRepository::mapRow).list();
    }

    private static Incident mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new Incident(
                rs.getObject("id", UUID.class),
                IncidentType.valueOf(rs.getString("incident_type")),
                IncidentSeverity.valueOf(rs.getString("severity")),
                IncidentStatus.valueOf(rs.getString("status")),
                rs.getObject("ingestion_run_id", UUID.class),
                rs.getObject("transformation_run_id", UUID.class),
                rs.getString("check_name"),
                rs.getString("title"),
                rs.getString("summary"),
                rs.getString("root_cause"),
                rs.getString("resolution_notes"),
                toInstant(rs.getObject("detected_at", OffsetDateTime.class)),
                toInstant(rs.getObject("updated_at", OffsetDateTime.class)),
                toInstant(rs.getObject("resolved_at", OffsetDateTime.class))
        );
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant != null ? OffsetDateTime.ofInstant(instant, ZoneOffset.UTC) : null;
    }

    private static Instant toInstant(OffsetDateTime odt) {
        return odt != null ? odt.toInstant() : null;
    }
}
