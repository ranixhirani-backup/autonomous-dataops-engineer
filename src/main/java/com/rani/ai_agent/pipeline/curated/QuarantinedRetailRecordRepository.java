package com.rani.ai_agent.pipeline.curated;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Spring JDBC repository for {@link QuarantinedRetailRecord}.
 */
@Repository
public class QuarantinedRetailRecordRepository {

    private static final String INSERT_SQL = """
            INSERT INTO quarantined_retail_record (
                transformation_run_id, raw_record_id, ingestion_run_id,
                rule_code, reason,
                raw_invoice, raw_stock_code, raw_quantity, raw_invoice_date, raw_price,
                quarantined_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private final JdbcClient jdbcClient;

    public QuarantinedRetailRecordRepository(JdbcTemplate jdbcTemplate, JdbcClient jdbcClient) {
        this.jdbcTemplate = jdbcTemplate;
        this.jdbcClient = jdbcClient;
    }

    public int batchInsert(List<QuarantinedRetailRecord> records, int batchSize) {
        if (records.isEmpty()) {
            return 0;
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        int totalInserted = 0;
        for (int start = 0; start < records.size(); start += batchSize) {
            int end = Math.min(start + batchSize, records.size());
            List<QuarantinedRetailRecord> chunk = records.subList(start, end);
            jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    bindInsertParameters(ps, chunk.get(i));
                }

                @Override
                public int getBatchSize() {
                    return chunk.size();
                }
            });
            totalInserted += chunk.size();
        }
        return totalInserted;
    }

    public long countByTransformationRunId(UUID transformationRunId) {
        return jdbcClient.sql("SELECT COUNT(*) FROM quarantined_retail_record WHERE transformation_run_id = :runId")
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
    }

    public List<QuarantinedRetailRecord> findByTransformationRunId(UUID transformationRunId, int limit, int offset) {
        String sql = """
                SELECT id, transformation_run_id, raw_record_id, ingestion_run_id,
                       rule_code, reason,
                       raw_invoice, raw_stock_code, raw_quantity, raw_invoice_date, raw_price,
                       quarantined_at
                FROM quarantined_retail_record
                WHERE transformation_run_id = :runId
                ORDER BY id
                LIMIT :limit OFFSET :offset
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .param("limit", limit)
                .param("offset", offset)
                .query(QuarantinedRetailRecordRepository::mapRow)
                .list();
    }

    public Map<String, Long> countByRuleCode(UUID transformationRunId) {
        String sql = """
                SELECT rule_code, COUNT(*) AS row_count
                FROM quarantined_retail_record
                WHERE transformation_run_id = :runId
                GROUP BY rule_code
                ORDER BY row_count DESC, rule_code ASC
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .query(rs -> {
                    Map<String, Long> counts = new LinkedHashMap<>();
                    while (rs.next()) {
                        counts.put(rs.getString("rule_code"), rs.getLong("row_count"));
                    }
                    return counts;
                });
    }

    public List<QuarantinedRetailRecord> findSamplesByRuleCode(UUID transformationRunId, String ruleCode, int limit) {
        String sql = """
                SELECT id, transformation_run_id, raw_record_id, ingestion_run_id,
                       rule_code, reason,
                       raw_invoice, raw_stock_code, raw_quantity, raw_invoice_date, raw_price,
                       quarantined_at
                FROM quarantined_retail_record
                WHERE transformation_run_id = :runId AND rule_code = :ruleCode
                ORDER BY id
                LIMIT :limit
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .param("ruleCode", ruleCode)
                .param("limit", limit)
                .query(QuarantinedRetailRecordRepository::mapRow)
                .list();
    }

    public List<QuarantinedRetailRecord> findAllByRuleCode(UUID transformationRunId, String ruleCode) {
        String sql = """
                SELECT id, transformation_run_id, raw_record_id, ingestion_run_id,
                       rule_code, reason,
                       raw_invoice, raw_stock_code, raw_quantity, raw_invoice_date, raw_price,
                       quarantined_at
                FROM quarantined_retail_record
                WHERE transformation_run_id = :runId AND rule_code = :ruleCode
                ORDER BY id
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .param("ruleCode", ruleCode)
                .query(QuarantinedRetailRecordRepository::mapRow)
                .list();
    }

    public int deleteByIds(List<Long> ids) {
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        return jdbcClient.sql("DELETE FROM quarantined_retail_record WHERE id IN (:ids)")
                .param("ids", ids)
                .update();
    }

    private static void bindInsertParameters(PreparedStatement ps, QuarantinedRetailRecord record) throws SQLException {
        ps.setObject(1, record.transformationRunId());
        ps.setLong(2, record.rawRecordId());
        ps.setObject(3, record.ingestionRunId());
        ps.setString(4, record.ruleCode());
        ps.setString(5, record.reason());
        setNullableString(ps, 6, record.rawInvoice());
        setNullableString(ps, 7, record.rawStockCode());
        setNullableString(ps, 8, record.rawQuantity());
        setNullableString(ps, 9, record.rawInvoiceDate());
        setNullableString(ps, 10, record.rawPrice());
        ps.setObject(11, OffsetDateTime.ofInstant(record.quarantinedAt(), ZoneOffset.UTC));
    }

    private static void setNullableString(PreparedStatement ps, int index, String value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, value);
        }
    }

    private static QuarantinedRetailRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime quarantinedAt = rs.getObject("quarantined_at", OffsetDateTime.class);
        return new QuarantinedRetailRecord(
                rs.getLong("id"),
                rs.getObject("transformation_run_id", UUID.class),
                rs.getLong("raw_record_id"),
                rs.getObject("ingestion_run_id", UUID.class),
                rs.getString("rule_code"),
                rs.getString("reason"),
                rs.getString("raw_invoice"),
                rs.getString("raw_stock_code"),
                rs.getString("raw_quantity"),
                rs.getString("raw_invoice_date"),
                rs.getString("raw_price"),
                quarantinedAt != null ? quarantinedAt.toInstant() : null
        );
    }
}
