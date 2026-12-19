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
 * Spring JDBC repository for {@link CuratedRetailTransaction} batch inserts and queries.
 */
@Repository
public class CuratedRetailTransactionRepository {

    private static final String INSERT_SQL = """
            INSERT INTO curated_retail_transaction (
                transformation_run_id, raw_record_id, ingestion_run_id,
                invoice, stock_code, description, quantity,
                invoice_timestamp, unit_price, line_total,
                customer_id, country, transaction_type, transformed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private final JdbcClient jdbcClient;

    public CuratedRetailTransactionRepository(JdbcTemplate jdbcTemplate, JdbcClient jdbcClient) {
        this.jdbcTemplate = jdbcTemplate;
        this.jdbcClient = jdbcClient;
    }

    public int batchInsert(List<CuratedRetailTransaction> records, int batchSize) {
        if (records.isEmpty()) {
            return 0;
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        int totalInserted = 0;
        for (int start = 0; start < records.size(); start += batchSize) {
            int end = Math.min(start + batchSize, records.size());
            List<CuratedRetailTransaction> chunk = records.subList(start, end);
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
        return jdbcClient.sql("SELECT COUNT(*) FROM curated_retail_transaction WHERE transformation_run_id = :runId")
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
    }

    public List<CuratedRetailTransaction> findByTransformationRunId(UUID transformationRunId, int limit, int offset) {
        String sql = """
                SELECT id, transformation_run_id, raw_record_id, ingestion_run_id,
                       invoice, stock_code, description, quantity,
                       invoice_timestamp, unit_price, line_total,
                       customer_id, country, transaction_type, transformed_at
                FROM curated_retail_transaction
                WHERE transformation_run_id = :runId
                ORDER BY id
                LIMIT :limit OFFSET :offset
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .param("limit", limit)
                .param("offset", offset)
                .query(CuratedRetailTransactionRepository::mapRow)
                .list();
    }

    public Map<String, Long> countByTransactionType(UUID transformationRunId) {
        String sql = """
                SELECT transaction_type, COUNT(*) AS row_count
                FROM curated_retail_transaction
                WHERE transformation_run_id = :runId
                GROUP BY transaction_type
                ORDER BY transaction_type
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .query(rs -> {
                    Map<String, Long> counts = new LinkedHashMap<>();
                    while (rs.next()) {
                        counts.put(rs.getString("transaction_type"), rs.getLong("row_count"));
                    }
                    return counts;
                });
    }

    public long countExactDuplicates(UUID transformationRunId) {
        String sql = """
                SELECT COALESCE(SUM(cnt - 1), 0)
                FROM (
                    SELECT COUNT(*) AS cnt
                    FROM curated_retail_transaction
                    WHERE transformation_run_id = :runId
                    GROUP BY invoice, stock_code, quantity, invoice_timestamp, unit_price, country
                    HAVING COUNT(*) > 1
                ) dup
                """;
        Long count = jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
        return count != null ? count : 0L;
    }

    public long countMissingCustomerId(UUID transformationRunId) {
        return jdbcClient.sql("SELECT COUNT(*) FROM curated_retail_transaction WHERE transformation_run_id = :runId AND customer_id IS NULL")
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
    }

    public long countMissingDescription(UUID transformationRunId) {
        return jdbcClient.sql("SELECT COUNT(*) FROM curated_retail_transaction WHERE transformation_run_id = :runId AND description IS NULL")
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
    }

    public long countCancellations(UUID transformationRunId) {
        return jdbcClient.sql("SELECT COUNT(*) FROM curated_retail_transaction WHERE transformation_run_id = :runId AND transaction_type = 'CANCELLATION'")
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
    }

    public int deleteExactDuplicates(UUID transformationRunId) {
        String sql = """
                DELETE FROM curated_retail_transaction
                WHERE transformation_run_id = :runId
                  AND id NOT IN (
                      SELECT MIN(id)
                      FROM curated_retail_transaction
                      WHERE transformation_run_id = :runId
                      GROUP BY invoice, stock_code, quantity, invoice_timestamp, unit_price, country
                  )
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .update();
    }

    public int backfillBlankDescriptionsFromStockCode(UUID transformationRunId) {
        String sql = """
                UPDATE curated_retail_transaction c
                SET description = (
                    SELECT MIN(c2.description)
                    FROM curated_retail_transaction c2
                    WHERE c2.transformation_run_id = :runId
                      AND c2.stock_code = c.stock_code
                      AND c2.description IS NOT NULL
                )
                WHERE c.transformation_run_id = :runId
                  AND c.description IS NULL
                  AND EXISTS (
                      SELECT 1
                      FROM curated_retail_transaction c2
                      WHERE c2.transformation_run_id = :runId
                        AND c2.stock_code = c.stock_code
                        AND c2.description IS NOT NULL
                  )
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .update();
    }

    public int deleteByIds(List<Long> ids) {
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        return jdbcClient.sql("DELETE FROM curated_retail_transaction WHERE id IN (:ids)")
                .param("ids", ids)
                .update();
    }

    private static void bindInsertParameters(PreparedStatement ps, CuratedRetailTransaction tx) throws SQLException {
        ps.setObject(1, tx.transformationRunId());
        ps.setLong(2, tx.rawRecordId());
        ps.setObject(3, tx.ingestionRunId());
        ps.setString(4, tx.invoice());
        ps.setString(5, tx.stockCode());
        setNullableString(ps, 6, tx.description());
        ps.setInt(7, tx.quantity());
        ps.setObject(8, OffsetDateTime.ofInstant(tx.invoiceTimestamp(), ZoneOffset.UTC));
        ps.setBigDecimal(9, tx.unitPrice());
        ps.setBigDecimal(10, tx.lineTotal());
        setNullableString(ps, 11, tx.customerId());
        ps.setString(12, tx.country());
        ps.setString(13, tx.transactionType().name());
        ps.setObject(14, OffsetDateTime.ofInstant(tx.transformedAt(), ZoneOffset.UTC));
    }

    private static void setNullableString(PreparedStatement ps, int index, String value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, value);
        }
    }

    private static CuratedRetailTransaction mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime invoiceTimestamp = rs.getObject("invoice_timestamp", OffsetDateTime.class);
        OffsetDateTime transformedAt = rs.getObject("transformed_at", OffsetDateTime.class);
        return new CuratedRetailTransaction(
                rs.getLong("id"),
                rs.getObject("transformation_run_id", UUID.class),
                rs.getLong("raw_record_id"),
                rs.getObject("ingestion_run_id", UUID.class),
                rs.getString("invoice"),
                rs.getString("stock_code"),
                rs.getString("description"),
                rs.getInt("quantity"),
                invoiceTimestamp != null ? invoiceTimestamp.toInstant() : null,
                rs.getBigDecimal("unit_price"),
                rs.getBigDecimal("line_total"),
                rs.getString("customer_id"),
                rs.getString("country"),
                TransactionType.valueOf(rs.getString("transaction_type")),
                transformedAt != null ? transformedAt.toInstant() : null
        );
    }
}
