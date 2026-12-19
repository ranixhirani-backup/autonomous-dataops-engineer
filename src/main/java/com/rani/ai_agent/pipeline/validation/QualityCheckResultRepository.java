package com.rani.ai_agent.pipeline.validation;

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
 * Spring JDBC repository for {@link QualityCheckResult}.
 */
@Repository
public class QualityCheckResultRepository {

    private static final String INSERT_SQL = """
            INSERT INTO quality_check_result (
                transformation_run_id, ingestion_run_id, check_name, status,
                affected_count, total_count, measured_rate, threshold, details, checked_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private final JdbcClient jdbcClient;

    public QualityCheckResultRepository(JdbcTemplate jdbcTemplate, JdbcClient jdbcClient) {
        this.jdbcTemplate = jdbcTemplate;
        this.jdbcClient = jdbcClient;
    }

    public void batchInsert(List<QualityCheckResult> results) {
        if (results.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                QualityCheckResult r = results.get(i);
                ps.setObject(1, r.transformationRunId());
                ps.setObject(2, r.ingestionRunId());
                ps.setString(3, r.checkName());
                ps.setString(4, r.status().name());
                ps.setLong(5, r.affectedCount());
                ps.setLong(6, r.totalCount());
                ps.setDouble(7, r.measuredRate());
                ps.setDouble(8, r.threshold());
                ps.setString(9, r.details());
                ps.setObject(10, OffsetDateTime.ofInstant(r.checkedAt(), ZoneOffset.UTC));
            }

            @Override
            public int getBatchSize() {
                return results.size();
            }
        });
    }

    public List<QualityCheckResult> findByTransformationRunId(UUID transformationRunId) {
        String sql = """
                SELECT id, transformation_run_id, ingestion_run_id, check_name, status,
                       affected_count, total_count, measured_rate, threshold, details, checked_at
                FROM quality_check_result
                WHERE transformation_run_id = :runId
                ORDER BY id
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .query(QualityCheckResultRepository::mapRow)
                .list();
    }

    private static QualityCheckResult mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime checkedAt = rs.getObject("checked_at", OffsetDateTime.class);
        return new QualityCheckResult(
                rs.getLong("id"),
                rs.getObject("transformation_run_id", UUID.class),
                rs.getObject("ingestion_run_id", UUID.class),
                rs.getString("check_name"),
                QualityCheckStatus.valueOf(rs.getString("status")),
                rs.getLong("affected_count"),
                rs.getLong("total_count"),
                rs.getDouble("measured_rate"),
                rs.getDouble("threshold"),
                rs.getString("details"),
                checkedAt != null ? checkedAt.toInstant() : null
        );
    }
}
