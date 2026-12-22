package com.rani.ai_agent.pipeline.curated;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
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

    private static final int DELETE_BATCH_SIZE = 1000;

    public record CuratedRowWithSheet(CuratedRetailTransaction transaction, String sheetName) {
    }

    public record BatchTotals(long rowCount, long totalQuantity, BigDecimal totalLineAmount) {
    }

    private record NineAttributeBusinessKey(
            String invoice,
            String stockCode,
            String descriptionKey,
            int quantity,
            Instant invoiceTimestamp,
            BigDecimal normalizedUnitPrice,
            String customerIdKey,
            String country,
            TransactionType transactionType
    ) {
        static NineAttributeBusinessKey from(CuratedRetailTransaction tx) {
            return new NineAttributeBusinessKey(
                    tx.invoice(),
                    tx.stockCode(),
                    tx.description() != null ? tx.description() : "",
                    tx.quantity(),
                    tx.invoiceTimestamp(),
                    tx.unitPrice() != null ? tx.unitPrice().stripTrailingZeros() : BigDecimal.ZERO,
                    tx.customerId() != null ? tx.customerId() : "",
                    tx.country(),
                    tx.transactionType()
            );
        }
    }

    /**
     * Counts redundant cross-sheet duplicate rows under the 9-attribute business key and
     * {@code CROSS_SHEET_OVERLAP} scope (same-sheet repetitions and differing descriptions are excluded).
     */
    public long countExactDuplicates(UUID transformationRunId) {
        return countCrossSheetExactDuplicates(transformationRunId);
    }

    public long countCrossSheetExactDuplicates(UUID transformationRunId) {
        List<CuratedRowWithSheet> candidates = findCrossSheetOverlapCandidates(transformationRunId);
        if (candidates.isEmpty()) {
            return 0L;
        }
        long deleteCount = 0L;
        for (List<CuratedRowWithSheet> group : groupByNineAttributeKey(candidates).values()) {
            String canonicalSheet = group.get(0).sheetName();
            for (CuratedRowWithSheet row : group) {
                if (!canonicalSheet.equals(row.sheetName())) {
                    deleteCount++;
                }
            }
        }
        return deleteCount;
    }

    /**
     * Counts extra copies within the same source sheet (both single-sheet-only repeat groups
     * and canonical-sheet repetitions inside cross-sheet overlap groups) that must be preserved.
     */
    public long countSameSheetRepetitions(UUID transformationRunId) {
        String singleSheetSql = """
                SELECT COALESCE(SUM(cnt - 1), 0)
                FROM (
                    SELECT COUNT(*) AS cnt
                    FROM curated_retail_transaction c
                    JOIN raw_retail_record r ON r.id = c.raw_record_id
                    WHERE c.transformation_run_id = :runId
                    GROUP BY c.invoice,
                             c.stock_code,
                             COALESCE(c.description, ''),
                             c.quantity,
                             c.invoice_timestamp,
                             c.unit_price,
                             COALESCE(c.customer_id, ''),
                             c.country,
                             c.transaction_type
                    HAVING COUNT(*) > 1 AND MIN(r.sheet_name) = MAX(r.sheet_name)
                ) s
                """;
        Long singleSheetCount = jdbcClient.sql(singleSheetSql)
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
        long preserved = singleSheetCount != null ? singleSheetCount : 0L;

        List<CuratedRowWithSheet> candidates = findCrossSheetOverlapCandidates(transformationRunId);
        for (List<CuratedRowWithSheet> group : groupByNineAttributeKey(candidates).values()) {
            String canonicalSheet = group.get(0).sheetName();
            long canonicalCount = group.stream()
                    .filter(r -> canonicalSheet.equals(r.sheetName()))
                    .count();
            if (canonicalCount > 1) {
                preserved += (canonicalCount - 1);
            }
        }
        return preserved;
    }

    /**
     * Counts groups matching on all non-description attributes that differ in description.
     */
    public long countDifferingDescriptionGroups(UUID transformationRunId) {
        String sql = """
                SELECT COUNT(*)
                FROM (
                    SELECT 1
                    FROM curated_retail_transaction
                    WHERE transformation_run_id = :runId
                    GROUP BY invoice, stock_code, quantity, invoice_timestamp,
                             unit_price, COALESCE(customer_id, ''), country, transaction_type
                    HAVING MIN(COALESCE(description, '')) <> MAX(COALESCE(description, ''))
                ) diff
                """;
        Long count = jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .query(Long.class)
                .single();
        return count != null ? count : 0L;
    }

    /**
     * Returns all curated rows (joined with {@code raw_retail_record.sheet_name}, ordered by {@code c.id ASC})
     * belonging to 9-attribute business-key groups present in more than one source sheet.
     */
    public List<CuratedRowWithSheet> findCrossSheetOverlapCandidates(UUID transformationRunId) {
        String sql = """
                SELECT c.id, c.transformation_run_id, c.raw_record_id, c.ingestion_run_id,
                       c.invoice, c.stock_code, c.description, c.quantity,
                       c.invoice_timestamp, c.unit_price, c.line_total,
                       c.customer_id, c.country, c.transaction_type, c.transformed_at,
                       r.sheet_name
                FROM curated_retail_transaction c
                JOIN raw_retail_record r ON r.id = c.raw_record_id
                JOIN (
                    SELECT c2.invoice,
                           c2.stock_code,
                           COALESCE(c2.description, '') AS desc_key,
                           c2.quantity,
                           c2.invoice_timestamp,
                           c2.unit_price,
                           COALESCE(c2.customer_id, '') AS cust_key,
                           c2.country,
                           c2.transaction_type
                    FROM curated_retail_transaction c2
                    JOIN raw_retail_record r2 ON r2.id = c2.raw_record_id
                    WHERE c2.transformation_run_id = :runId
                    GROUP BY c2.invoice,
                             c2.stock_code,
                             COALESCE(c2.description, ''),
                             c2.quantity,
                             c2.invoice_timestamp,
                             c2.unit_price,
                             COALESCE(c2.customer_id, ''),
                             c2.country,
                             c2.transaction_type
                    HAVING MIN(r2.sheet_name) <> MAX(r2.sheet_name)
                ) dup
                  ON c.invoice = dup.invoice
                 AND c.stock_code = dup.stock_code
                 AND COALESCE(c.description, '') = dup.desc_key
                 AND c.quantity = dup.quantity
                 AND c.invoice_timestamp = dup.invoice_timestamp
                 AND c.unit_price = dup.unit_price
                 AND COALESCE(c.customer_id, '') = dup.cust_key
                 AND c.country = dup.country
                 AND c.transaction_type = dup.transaction_type
                WHERE c.transformation_run_id = :runId
                ORDER BY c.id ASC
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .query((rs, rowNum) -> new CuratedRowWithSheet(mapRow(rs, rowNum), rs.getString("sheet_name")))
                .list();
    }

    public BatchTotals summarizeTotals(UUID transformationRunId) {
        String sql = """
                SELECT COUNT(*) AS row_count,
                       COALESCE(SUM(quantity), 0) AS total_quantity,
                       COALESCE(SUM(line_total), 0) AS total_line_amount
                FROM curated_retail_transaction
                WHERE transformation_run_id = :runId
                """;
        return jdbcClient.sql(sql)
                .param("runId", transformationRunId)
                .query((rs, rowNum) -> {
                    BigDecimal lineSum = rs.getBigDecimal("total_line_amount");
                    return new BatchTotals(
                            rs.getLong("row_count"),
                            rs.getLong("total_quantity"),
                            (lineSum != null ? lineSum : BigDecimal.ZERO).setScale(4, RoundingMode.HALF_UP)
                    );
                })
                .single();
    }

    private static Map<NineAttributeBusinessKey, List<CuratedRowWithSheet>> groupByNineAttributeKey(
            List<CuratedRowWithSheet> rows
    ) {
        Map<NineAttributeBusinessKey, List<CuratedRowWithSheet>> grouped = new LinkedHashMap<>();
        for (CuratedRowWithSheet row : rows) {
            grouped.computeIfAbsent(NineAttributeBusinessKey.from(row.transaction()), k -> new ArrayList<>())
                    .add(row);
        }
        return grouped;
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

    /**
     * Deletes redundant cross-sheet overlap copies using the 9-attribute business key.
     */
    public int deleteExactDuplicates(UUID transformationRunId) {
        List<CuratedRowWithSheet> candidates = findCrossSheetOverlapCandidates(transformationRunId);
        if (candidates.isEmpty()) {
            return 0;
        }
        List<Long> idsToDelete = new ArrayList<>();
        for (List<CuratedRowWithSheet> group : groupByNineAttributeKey(candidates).values()) {
            String canonicalSheet = group.get(0).sheetName();
            for (CuratedRowWithSheet row : group) {
                if (!canonicalSheet.equals(row.sheetName())) {
                    idsToDelete.add(row.transaction().id());
                }
            }
        }
        return deleteByIds(idsToDelete);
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
        int totalDeleted = 0;
        for (int start = 0; start < ids.size(); start += DELETE_BATCH_SIZE) {
            int end = Math.min(start + DELETE_BATCH_SIZE, ids.size());
            List<Long> chunk = ids.subList(start, end);
            totalDeleted += jdbcClient.sql("DELETE FROM curated_retail_transaction WHERE id IN (:ids)")
                    .param("ids", chunk)
                    .update();
        }
        return totalDeleted;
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
