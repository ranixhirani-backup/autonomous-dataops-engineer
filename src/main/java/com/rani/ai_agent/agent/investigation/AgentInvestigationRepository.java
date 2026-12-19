package com.rani.ai_agent.agent.investigation;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.rani.ai_agent.agent.AgentMode;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * Spring JDBC repository for {@link AgentInvestigation}.
 */
@Repository
public class AgentInvestigationRepository {

    private static final TypeReference<List<String>> STRING_LIST_TYPE = new TypeReference<>() {
    };

    private final JdbcClient jdbcClient;
    private final ObjectMapper objectMapper;

    public AgentInvestigationRepository(JdbcClient jdbcClient, ObjectMapper objectMapper) {
        this.jdbcClient = jdbcClient;
        this.objectMapper = objectMapper;
    }

    public void insert(AgentInvestigation investigation) {
        String sql = """
                INSERT INTO agent_investigation (
                    id, incident_id, mode, model_name, status,
                    observed_facts_json, probable_root_cause, confidence,
                    supporting_evidence_json, affected_scope, potential_impact,
                    alternative_explanations_json, recommended_next_steps_json,
                    raw_model_response, created_at
                ) VALUES (
                    :id, :incidentId, :mode, :modelName, :status,
                    :observedFactsJson, :probableRootCause, :confidence,
                    :supportingEvidenceJson, :affectedScope, :potentialImpact,
                    :alternativeExplanationsJson, :recommendedNextStepsJson,
                    :rawModelResponse, :createdAt
                )
                """;
        jdbcClient.sql(sql)
                .param("id", investigation.id())
                .param("incidentId", investigation.incidentId())
                .param("mode", investigation.mode().name())
                .param("modelName", investigation.modelName(), Types.VARCHAR)
                .param("status", investigation.status().name())
                .param("observedFactsJson", investigation.observedFactsJson())
                .param("probableRootCause", investigation.probableRootCause())
                .param("confidence", investigation.confidence().name())
                .param("supportingEvidenceJson", toJson(investigation.supportingEvidence()))
                .param("affectedScope", investigation.affectedScope(), Types.VARCHAR)
                .param("potentialImpact", investigation.potentialImpact(), Types.VARCHAR)
                .param("alternativeExplanationsJson", toJson(investigation.alternativeExplanations()), Types.VARCHAR)
                .param("recommendedNextStepsJson", toJson(investigation.recommendedNextSteps()), Types.VARCHAR)
                .param("rawModelResponse", investigation.rawModelResponse(), Types.VARCHAR)
                .param("createdAt", OffsetDateTime.ofInstant(investigation.createdAt(), ZoneOffset.UTC))
                .update();
    }

    public Optional<AgentInvestigation> findLatestByIncidentId(UUID incidentId) {
        String sql = """
                SELECT id, incident_id, mode, model_name, status,
                       observed_facts_json, probable_root_cause, confidence,
                       supporting_evidence_json, affected_scope, potential_impact,
                       alternative_explanations_json, recommended_next_steps_json,
                       raw_model_response, created_at
                FROM agent_investigation
                WHERE incident_id = :incidentId
                ORDER BY created_at DESC
                LIMIT 1
                """;
        return jdbcClient.sql(sql)
                .param("incidentId", incidentId)
                .query(this::mapRow)
                .optional();
    }

    public Optional<AgentInvestigation> findById(UUID id) {
        String sql = """
                SELECT id, incident_id, mode, model_name, status,
                       observed_facts_json, probable_root_cause, confidence,
                       supporting_evidence_json, affected_scope, potential_impact,
                       alternative_explanations_json, recommended_next_steps_json,
                       raw_model_response, created_at
                FROM agent_investigation
                WHERE id = :id
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(this::mapRow)
                .optional();
    }

    private AgentInvestigation mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime createdAt = rs.getObject("created_at", OffsetDateTime.class);
        return new AgentInvestigation(
                rs.getObject("id", UUID.class),
                rs.getObject("incident_id", UUID.class),
                AgentMode.valueOf(rs.getString("mode")),
                rs.getString("model_name"),
                InvestigationStatus.valueOf(rs.getString("status")),
                rs.getString("observed_facts_json"),
                rs.getString("probable_root_cause"),
                ConfidenceLevel.valueOf(rs.getString("confidence")),
                fromJsonList(rs.getString("supporting_evidence_json")),
                rs.getString("affected_scope"),
                rs.getString("potential_impact"),
                fromJsonList(rs.getString("alternative_explanations_json")),
                fromJsonList(rs.getString("recommended_next_steps_json")),
                rs.getString("raw_model_response"),
                createdAt != null ? createdAt.toInstant() : null
        );
    }

    private String toJson(List<String> items) {
        return objectMapper.writeValueAsString(items != null ? items : List.of());
    }

    private List<String> fromJsonList(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        return objectMapper.readValue(json, STRING_LIST_TYPE);
    }
}
