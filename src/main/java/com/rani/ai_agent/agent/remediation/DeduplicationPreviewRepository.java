package com.rani.ai_agent.agent.remediation;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * Spring JDBC repository for {@link DeduplicationPreview}.
 */
@Repository
public class DeduplicationPreviewRepository {

    private static final TypeReference<List<String>> STRING_LIST_TYPE = new TypeReference<>() {
    };
    private static final TypeReference<List<Long>> LONG_LIST_TYPE = new TypeReference<>() {
    };
    private static final TypeReference<List<DeduplicationSamplePair>> SAMPLE_LIST_TYPE = new TypeReference<>() {
    };

    private final JdbcClient jdbcClient;
    private final ObjectMapper objectMapper;

    public DeduplicationPreviewRepository(JdbcClient jdbcClient, ObjectMapper objectMapper) {
        this.jdbcClient = jdbcClient;
        this.objectMapper = objectMapper;
    }

    public void insert(DeduplicationPreview preview) {
        String sql = """
                INSERT INTO remediation_dedup_preview (
                    id, plan_id, transformation_run_id, scope, business_key_definition,
                    preview_version, eligible_fingerprint, deletion_count, retained_count,
                    same_sheet_preserved_count, quantity_impact, line_total_impact,
                    affected_sheets_json, retained_ids_json, deleted_ids_json,
                    sample_pairs_json, created_at
                ) VALUES (
                    :id, :planId, :transformationRunId, :scope, :businessKeyDefinition,
                    :previewVersion, :eligibleFingerprint, :deletionCount, :retainedCount,
                    :sameSheetPreservedCount, :quantityImpact, :lineTotalImpact,
                    :affectedSheetsJson, :retainedIdsJson, :deletedIdsJson,
                    :samplePairsJson, :createdAt
                )
                """;
        jdbcClient.sql(sql)
                .param("id", preview.id())
                .param("planId", preview.planId())
                .param("transformationRunId", preview.transformationRunId())
                .param("scope", preview.scope().name())
                .param("businessKeyDefinition", preview.businessKeyDefinition())
                .param("previewVersion", preview.previewVersion())
                .param("eligibleFingerprint", preview.eligibleFingerprint())
                .param("deletionCount", preview.deletionCount())
                .param("retainedCount", preview.retainedCount())
                .param("sameSheetPreservedCount", preview.sameSheetPreservedCount())
                .param("quantityImpact", preview.quantityImpact())
                .param("lineTotalImpact", preview.lineTotalImpact())
                .param("affectedSheetsJson", objectMapper.writeValueAsString(preview.affectedSheets()))
                .param("retainedIdsJson", objectMapper.writeValueAsString(preview.retainedIds()))
                .param("deletedIdsJson", objectMapper.writeValueAsString(preview.deletedIds()))
                .param("samplePairsJson", objectMapper.writeValueAsString(preview.samplePairs()))
                .param("createdAt", OffsetDateTime.ofInstant(preview.createdAt(), ZoneOffset.UTC))
                .update();
    }

    public void updateForPlan(DeduplicationPreview preview) {
        String sql = """
                UPDATE remediation_dedup_preview
                SET id = :id,
                    preview_version = :previewVersion,
                    eligible_fingerprint = :eligibleFingerprint,
                    deletion_count = :deletionCount,
                    retained_count = :retainedCount,
                    same_sheet_preserved_count = :sameSheetPreservedCount,
                    quantity_impact = :quantityImpact,
                    line_total_impact = :lineTotalImpact,
                    affected_sheets_json = :affectedSheetsJson,
                    retained_ids_json = :retainedIdsJson,
                    deleted_ids_json = :deletedIdsJson,
                    sample_pairs_json = :samplePairsJson,
                    created_at = :createdAt
                WHERE plan_id = :planId
                """;
        jdbcClient.sql(sql)
                .param("id", preview.id())
                .param("planId", preview.planId())
                .param("previewVersion", preview.previewVersion())
                .param("eligibleFingerprint", preview.eligibleFingerprint())
                .param("deletionCount", preview.deletionCount())
                .param("retainedCount", preview.retainedCount())
                .param("sameSheetPreservedCount", preview.sameSheetPreservedCount())
                .param("quantityImpact", preview.quantityImpact())
                .param("lineTotalImpact", preview.lineTotalImpact())
                .param("affectedSheetsJson", objectMapper.writeValueAsString(preview.affectedSheets()))
                .param("retainedIdsJson", objectMapper.writeValueAsString(preview.retainedIds()))
                .param("deletedIdsJson", objectMapper.writeValueAsString(preview.deletedIds()))
                .param("samplePairsJson", objectMapper.writeValueAsString(preview.samplePairs()))
                .param("createdAt", OffsetDateTime.ofInstant(preview.createdAt(), ZoneOffset.UTC))
                .update();
    }

    public Optional<DeduplicationPreview> findByPlanId(UUID planId) {
        String sql = """
                SELECT id, plan_id, transformation_run_id, scope, business_key_definition,
                       preview_version, eligible_fingerprint, deletion_count, retained_count,
                       same_sheet_preserved_count, quantity_impact, line_total_impact,
                       affected_sheets_json, retained_ids_json, deleted_ids_json,
                       sample_pairs_json, created_at
                FROM remediation_dedup_preview
                WHERE plan_id = :planId
                """;
        return jdbcClient.sql(sql)
                .param("planId", planId)
                .query(this::mapRow)
                .optional();
    }

    public Optional<DeduplicationPreview> findById(UUID id) {
        String sql = """
                SELECT id, plan_id, transformation_run_id, scope, business_key_definition,
                       preview_version, eligible_fingerprint, deletion_count, retained_count,
                       same_sheet_preserved_count, quantity_impact, line_total_impact,
                       affected_sheets_json, retained_ids_json, deleted_ids_json,
                       sample_pairs_json, created_at
                FROM remediation_dedup_preview
                WHERE id = :id
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(this::mapRow)
                .optional();
    }

    private DeduplicationPreview mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime createdAt = rs.getObject("created_at", OffsetDateTime.class);
        BigDecimal qtyImpact = rs.getBigDecimal("quantity_impact");
        BigDecimal lineImpact = rs.getBigDecimal("line_total_impact");
        return new DeduplicationPreview(
                rs.getObject("id", UUID.class),
                rs.getObject("plan_id", UUID.class),
                rs.getObject("transformation_run_id", UUID.class),
                DeduplicationScope.valueOf(rs.getString("scope")),
                rs.getString("business_key_definition"),
                rs.getInt("preview_version"),
                rs.getString("eligible_fingerprint"),
                rs.getLong("deletion_count"),
                rs.getLong("retained_count"),
                rs.getLong("same_sheet_preserved_count"),
                (qtyImpact != null ? qtyImpact : BigDecimal.ZERO).setScale(4, RoundingMode.HALF_UP),
                (lineImpact != null ? lineImpact : BigDecimal.ZERO).setScale(4, RoundingMode.HALF_UP),
                readJson(rs.getString("affected_sheets_json"), STRING_LIST_TYPE),
                readJson(rs.getString("retained_ids_json"), LONG_LIST_TYPE),
                readJson(rs.getString("deleted_ids_json"), LONG_LIST_TYPE),
                readJson(rs.getString("sample_pairs_json"), SAMPLE_LIST_TYPE),
                createdAt != null ? createdAt.toInstant() : Instant.now()
        );
    }

    private <T> List<T> readJson(String json, TypeReference<List<T>> typeRef) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        return objectMapper.readValue(json, typeRef);
    }
}
