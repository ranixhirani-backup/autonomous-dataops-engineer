package com.rani.ai_agent.agent.remediation;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Spring JDBC repository for {@link DeduplicatedAuditRecord} batch inserts and audit queries.
 */
@Repository
public class DeduplicatedAuditRepository {

    private static final String INSERT_SQL = """
            INSERT INTO deduplicated_audit (
                execution_id, plan_id, preview_id, transformation_run_id,
                retained_curated_id, deleted_curated_id, raw_record_id,
                retained_sheet_name, deleted_sheet_name, business_key_hash,
                row_snapshot_json, deleted_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private final JdbcClient jdbcClient;

    public DeduplicatedAuditRepository(JdbcTemplate jdbcTemplate, JdbcClient jdbcClient) {
        this.jdbcTemplate = jdbcTemplate;
        this.jdbcClient = jdbcClient;
    }

    public int batchInsert(List<DeduplicatedAuditRecord> records, int batchSize) {
        if (records == null || records.isEmpty()) {
            return 0;
        }
        int effectiveBatchSize = Math.max(1, batchSize);
        int inserted = 0;
        for (int start = 0; start < records.size(); start += effectiveBatchSize) {
            int end = Math.min(start + effectiveBatchSize, records.size());
            List<DeduplicatedAuditRecord> chunk = records.subList(start, end);
            jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    DeduplicatedAuditRecord r = chunk.get(i);
                    ps.setObject(1, r.executionId());
                    ps.setObject(2, r.planId());
                    ps.setObject(3, r.previewId());
                    ps.setObject(4, r.transformationRunId());
                    ps.setLong(5, r.retainedCuratedId());
                    ps.setLong(6, r.deletedCuratedId());
                    ps.setLong(7, r.rawRecordId());
                    ps.setString(8, r.retainedSheetName());
                    ps.setString(9, r.deletedSheetName());
                    ps.setString(10, r.businessKeyHash());
                    ps.setString(11, r.rowSnapshotJson());
                    ps.setObject(12, OffsetDateTime.ofInstant(r.deletedAt(), ZoneOffset.UTC));
                }

                @Override
                public int getBatchSize() {
                    return chunk.size();
                }
            });
            inserted += chunk.size();
        }
        return inserted;
    }

    public List<DeduplicatedAuditRecord> findByPlanId(UUID planId) {
        String sql = """
                SELECT id, execution_id, plan_id, preview_id, transformation_run_id,
                       retained_curated_id, deleted_curated_id, raw_record_id,
                       retained_sheet_name, deleted_sheet_name, business_key_hash,
                       row_snapshot_json, deleted_at
                FROM deduplicated_audit
                WHERE plan_id = :planId
                ORDER BY id ASC
                """;
        return jdbcClient.sql(sql)
                .param("planId", planId)
                .query(DeduplicatedAuditRepository::mapRow)
                .list();
    }

    public long countByPlanId(UUID planId) {
        Long count = jdbcClient.sql("SELECT COUNT(*) FROM deduplicated_audit WHERE plan_id = :planId")
                .param("planId", planId)
                .query(Long.class)
                .single();
        return count != null ? count : 0L;
    }

    private static DeduplicatedAuditRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime deletedAt = rs.getObject("deleted_at", OffsetDateTime.class);
        return new DeduplicatedAuditRecord(
                rs.getLong("id"),
                rs.getObject("execution_id", UUID.class),
                rs.getObject("plan_id", UUID.class),
                rs.getObject("preview_id", UUID.class),
                rs.getObject("transformation_run_id", UUID.class),
                rs.getLong("retained_curated_id"),
                rs.getLong("deleted_curated_id"),
                rs.getLong("raw_record_id"),
                rs.getString("retained_sheet_name"),
                rs.getString("deleted_sheet_name"),
                rs.getString("business_key_hash"),
                rs.getString("row_snapshot_json"),
                deletedAt != null ? deletedAt.toInstant() : null
        );
    }
}
