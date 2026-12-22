package com.rani.ai_agent.agent.planning;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * Spring JDBC repository for {@link RemediationPlan}.
 */
@Repository
public class RemediationPlanRepository {

    private static final TypeReference<Map<String, String>> STRING_MAP_TYPE = new TypeReference<>() {
    };

    private final JdbcClient jdbcClient;
    private final ObjectMapper objectMapper;

    public RemediationPlanRepository(JdbcClient jdbcClient, ObjectMapper objectMapper) {
        this.jdbcClient = jdbcClient;
        this.objectMapper = objectMapper;
    }

    public void insert(RemediationPlan plan) {
        String sql = """
                INSERT INTO remediation_plan (
                    id, incident_id, investigation_id, action_type, approval_status,
                    target_ingestion_run_id, target_transformation_run_id,
                    rationale, parameters_json, estimated_affected_rows, risk_level,
                    idempotency_key, approved_by, approved_at, rejection_reason,
                    approved_preview_id, approved_preview_version, approved_preview_fingerprint,
                    created_at, updated_at
                ) VALUES (
                    :id, :incidentId, :investigationId, :actionType, :approvalStatus,
                    :targetIngestionRunId, :targetTransformationRunId,
                    :rationale, :parametersJson, :estimatedAffectedRows, :riskLevel,
                    :idempotencyKey, :approvedBy, :approvedAt, :rejectionReason,
                    :approvedPreviewId, :approvedPreviewVersion, :approvedPreviewFingerprint,
                    :createdAt, :updatedAt
                )
                """;
        jdbcClient.sql(sql)
                .param("id", plan.id())
                .param("incidentId", plan.incidentId())
                .param("investigationId", plan.investigationId())
                .param("actionType", plan.actionType().name())
                .param("approvalStatus", plan.approvalStatus().name())
                .param("targetIngestionRunId", plan.targetIngestionRunId(), Types.OTHER)
                .param("targetTransformationRunId", plan.targetTransformationRunId(), Types.OTHER)
                .param("rationale", plan.rationale())
                .param("parametersJson", toJson(plan.parameters()), Types.VARCHAR)
                .param("estimatedAffectedRows", plan.estimatedAffectedRows())
                .param("riskLevel", plan.riskLevel().name())
                .param("idempotencyKey", plan.idempotencyKey())
                .param("approvedBy", plan.approvedBy(), Types.VARCHAR)
                .param("approvedAt", toOffsetDateTime(plan.approvedAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("rejectionReason", plan.rejectionReason(), Types.VARCHAR)
                .param("approvedPreviewId", plan.approvedPreviewId(), Types.OTHER)
                .param("approvedPreviewVersion", plan.approvedPreviewVersion(), Types.INTEGER)
                .param("approvedPreviewFingerprint", plan.approvedPreviewFingerprint(), Types.VARCHAR)
                .param("createdAt", toOffsetDateTime(plan.createdAt()))
                .param("updatedAt", toOffsetDateTime(plan.updatedAt()))
                .update();
    }

    public void updateApproval(
            UUID id,
            PlanApprovalStatus approvalStatus,
            String approvedBy,
            Instant approvedAt,
            String rejectionReason,
            Instant updatedAt
    ) {
        String sql = """
                UPDATE remediation_plan
                SET approval_status = :approvalStatus,
                    approved_by = :approvedBy,
                    approved_at = :approvedAt,
                    rejection_reason = :rejectionReason,
                    updated_at = :updatedAt
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("approvalStatus", approvalStatus.name())
                .param("approvedBy", approvedBy, Types.VARCHAR)
                .param("approvedAt", toOffsetDateTime(approvedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("rejectionReason", rejectionReason, Types.VARCHAR)
                .param("updatedAt", toOffsetDateTime(updatedAt))
                .update();
    }

    public void updateApprovalWithPreview(
            UUID id,
            PlanApprovalStatus approvalStatus,
            String approvedBy,
            Instant approvedAt,
            String rejectionReason,
            UUID approvedPreviewId,
            Integer approvedPreviewVersion,
            String approvedPreviewFingerprint,
            Instant updatedAt
    ) {
        String sql = """
                UPDATE remediation_plan
                SET approval_status = :approvalStatus,
                    approved_by = :approvedBy,
                    approved_at = :approvedAt,
                    rejection_reason = :rejectionReason,
                    approved_preview_id = :approvedPreviewId,
                    approved_preview_version = :approvedPreviewVersion,
                    approved_preview_fingerprint = :approvedPreviewFingerprint,
                    updated_at = :updatedAt
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("approvalStatus", approvalStatus.name())
                .param("approvedBy", approvedBy, Types.VARCHAR)
                .param("approvedAt", toOffsetDateTime(approvedAt), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("rejectionReason", rejectionReason, Types.VARCHAR)
                .param("approvedPreviewId", approvedPreviewId, Types.OTHER)
                .param("approvedPreviewVersion", approvedPreviewVersion, Types.INTEGER)
                .param("approvedPreviewFingerprint", approvedPreviewFingerprint, Types.VARCHAR)
                .param("updatedAt", toOffsetDateTime(updatedAt))
                .update();
    }

    public Optional<RemediationPlan> findById(UUID id) {
        String sql = """
                SELECT id, incident_id, investigation_id, action_type, approval_status,
                       target_ingestion_run_id, target_transformation_run_id,
                       rationale, parameters_json, estimated_affected_rows, risk_level,
                       idempotency_key, approved_by, approved_at, rejection_reason,
                       approved_preview_id, approved_preview_version, approved_preview_fingerprint,
                       created_at, updated_at
                FROM remediation_plan
                WHERE id = :id
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(this::mapRow)
                .optional();
    }

    public Optional<RemediationPlan> findByIdForUpdate(UUID id) {
        String sql = """
                SELECT id, incident_id, investigation_id, action_type, approval_status,
                       target_ingestion_run_id, target_transformation_run_id,
                       rationale, parameters_json, estimated_affected_rows, risk_level,
                       idempotency_key, approved_by, approved_at, rejection_reason,
                       approved_preview_id, approved_preview_version, approved_preview_fingerprint,
                       created_at, updated_at
                FROM remediation_plan
                WHERE id = :id
                FOR UPDATE
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(this::mapRow)
                .optional();
    }

    public Optional<RemediationPlan> findLatestByIncidentId(UUID incidentId) {
        String sql = """
                SELECT id, incident_id, investigation_id, action_type, approval_status,
                       target_ingestion_run_id, target_transformation_run_id,
                       rationale, parameters_json, estimated_affected_rows, risk_level,
                       idempotency_key, approved_by, approved_at, rejection_reason,
                       approved_preview_id, approved_preview_version, approved_preview_fingerprint,
                       created_at, updated_at
                FROM remediation_plan
                WHERE incident_id = :incidentId
                ORDER BY created_at DESC
                LIMIT 1
                """;
        return jdbcClient.sql(sql)
                .param("incidentId", incidentId)
                .query(this::mapRow)
                .optional();
    }

    public Optional<RemediationPlan> findPendingByIncidentId(UUID incidentId) {
        String sql = """
                SELECT id, incident_id, investigation_id, action_type, approval_status,
                       target_ingestion_run_id, target_transformation_run_id,
                       rationale, parameters_json, estimated_affected_rows, risk_level,
                       idempotency_key, approved_by, approved_at, rejection_reason,
                       approved_preview_id, approved_preview_version, approved_preview_fingerprint,
                       created_at, updated_at
                FROM remediation_plan
                WHERE incident_id = :incidentId AND approval_status = 'PENDING_APPROVAL'
                ORDER BY created_at DESC
                LIMIT 1
                """;
        return jdbcClient.sql(sql)
                .param("incidentId", incidentId)
                .query(this::mapRow)
                .optional();
    }

    private RemediationPlan mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new RemediationPlan(
                rs.getObject("id", UUID.class),
                rs.getObject("incident_id", UUID.class),
                rs.getObject("investigation_id", UUID.class),
                RemediationActionType.valueOf(rs.getString("action_type")),
                PlanApprovalStatus.valueOf(rs.getString("approval_status")),
                rs.getObject("target_ingestion_run_id", UUID.class),
                rs.getObject("target_transformation_run_id", UUID.class),
                rs.getString("rationale"),
                fromJsonMap(rs.getString("parameters_json")),
                rs.getLong("estimated_affected_rows"),
                RiskLevel.valueOf(rs.getString("risk_level")),
                rs.getString("idempotency_key"),
                rs.getString("approved_by"),
                toInstant(rs.getObject("approved_at", OffsetDateTime.class)),
                rs.getString("rejection_reason"),
                rs.getObject("approved_preview_id", UUID.class),
                rs.getObject("approved_preview_version", Integer.class),
                rs.getString("approved_preview_fingerprint"),
                toInstant(rs.getObject("created_at", OffsetDateTime.class)),
                toInstant(rs.getObject("updated_at", OffsetDateTime.class))
        );
    }

    private String toJson(Map<String, String> map) {
        return objectMapper.writeValueAsString(map != null ? map : Map.of());
    }

    private Map<String, String> fromJsonMap(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        return objectMapper.readValue(json, STRING_MAP_TYPE);
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant != null ? OffsetDateTime.ofInstant(instant, ZoneOffset.UTC) : null;
    }

    private static Instant toInstant(OffsetDateTime odt) {
        return odt != null ? odt.toInstant() : null;
    }
}
