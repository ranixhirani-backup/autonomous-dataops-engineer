package com.rani.ai_agent.incident.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.incident.model.IncidentEvent;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.stereotype.Repository;

/**
 * Spring JDBC repository for append-only {@link IncidentEvent} timeline persistence.
 */
@Repository
public class IncidentEventRepository {

    private final JdbcClient jdbcClient;

    public IncidentEventRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public IncidentEvent insert(IncidentEvent event) {
        String sql = """
                INSERT INTO incident_event (
                    incident_id, event_type, actor, from_status, to_status,
                    message, metadata_json, created_at
                ) VALUES (
                    :incidentId, :eventType, :actor, :fromStatus, :toStatus,
                    :message, :metadataJson, :createdAt
                )
                """;
        KeyHolder keyHolder = new GeneratedKeyHolder();
        jdbcClient.sql(sql)
                .param("incidentId", event.incidentId())
                .param("eventType", event.eventType().name())
                .param("actor", event.actor())
                .param("fromStatus", event.fromStatus() != null ? event.fromStatus().name() : null, Types.VARCHAR)
                .param("toStatus", event.toStatus() != null ? event.toStatus().name() : null, Types.VARCHAR)
                .param("message", event.message())
                .param("metadataJson", event.metadataJson(), Types.VARCHAR)
                .param("createdAt", OffsetDateTime.ofInstant(event.createdAt(), ZoneOffset.UTC))
                .update(keyHolder, "id");

        Number key = keyHolder.getKey();
        Long generatedId = key != null ? key.longValue() : null;
        return new IncidentEvent(
                generatedId,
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

    public List<IncidentEvent> findByIncidentId(UUID incidentId) {
        String sql = """
                SELECT id, incident_id, event_type, actor, from_status, to_status,
                       message, metadata_json, created_at
                FROM incident_event
                WHERE incident_id = :incidentId
                ORDER BY id ASC
                """;
        return jdbcClient.sql(sql)
                .param("incidentId", incidentId)
                .query(IncidentEventRepository::mapRow)
                .list();
    }

    private static IncidentEvent mapRow(ResultSet rs, int rowNum) throws SQLException {
        String fromStatus = rs.getString("from_status");
        String toStatus = rs.getString("to_status");
        OffsetDateTime createdAt = rs.getObject("created_at", OffsetDateTime.class);
        return new IncidentEvent(
                rs.getLong("id"),
                rs.getObject("incident_id", UUID.class),
                IncidentEventType.valueOf(rs.getString("event_type")),
                rs.getString("actor"),
                fromStatus != null ? IncidentStatus.valueOf(fromStatus) : null,
                toStatus != null ? IncidentStatus.valueOf(toStatus) : null,
                rs.getString("message"),
                rs.getString("metadata_json"),
                createdAt != null ? createdAt.toInstant() : null
        );
    }
}
