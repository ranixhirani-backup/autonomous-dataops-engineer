package com.rani.ai_agent.pipeline.raw;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Spring JDBC repository providing batch inserts and queries for {@link RawRetailRecord}.
 */
@Repository
public class RawRetailRecordRepository {

    private static final String INSERT_SQL = """
            INSERT INTO raw_retail_record (
                run_id, sheet_name, source_row_number,
                invoice, stock_code, description, quantity,
                invoice_date, price, customer_id, country,
                parse_error, ingested_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private final JdbcClient jdbcClient;

    public RawRetailRecordRepository(JdbcTemplate jdbcTemplate, JdbcClient jdbcClient) {
        this.jdbcTemplate = jdbcTemplate;
        this.jdbcClient = jdbcClient;
    }

    /**
     * Inserts raw records using JDBC batch updates with the configured batch size.
     *
     * @return number of rows submitted for persistence
     */
    public int batchInsert(List<RawRetailRecord> records, int batchSize) {
        if (records.isEmpty()) {
            return 0;
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        int totalInserted = 0;
        for (int start = 0; start < records.size(); start += batchSize) {
            int end = Math.min(start + batchSize, records.size());
            List<RawRetailRecord> chunk = records.subList(start, end);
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

    public long countByRunId(UUID runId) {
        return jdbcClient.sql("SELECT COUNT(*) FROM raw_retail_record WHERE run_id = :runId")
                .param("runId", runId)
                .query(Long.class)
                .single();
    }

    public Optional<RawRetailRecord> findById(long id) {
        String sql = """
                SELECT id, run_id, sheet_name, source_row_number,
                       invoice, stock_code, description, quantity,
                       invoice_date, price, customer_id, country,
                       parse_error, ingested_at
                FROM raw_retail_record
                WHERE id = :id
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(RawRetailRecordRepository::mapRow)
                .optional();
    }

    public List<RawRetailRecord> findByRunId(UUID runId, int limit, int offset) {
        String sql = """
                SELECT id, run_id, sheet_name, source_row_number,
                       invoice, stock_code, description, quantity,
                       invoice_date, price, customer_id, country,
                       parse_error, ingested_at
                FROM raw_retail_record
                WHERE run_id = :runId
                ORDER BY id
                LIMIT :limit OFFSET :offset
                """;
        return jdbcClient.sql(sql)
                .param("runId", runId)
                .param("limit", limit)
                .param("offset", offset)
                .query(RawRetailRecordRepository::mapRow)
                .list();
    }

    /**
     * Keyset-paginated read for efficient batch scanning across large raw ingestion runs.
     */
    public List<RawRetailRecord> findBatchAfterId(UUID runId, long afterId, int limit) {
        String sql = """
                SELECT id, run_id, sheet_name, source_row_number,
                       invoice, stock_code, description, quantity,
                       invoice_date, price, customer_id, country,
                       parse_error, ingested_at
                FROM raw_retail_record
                WHERE run_id = :runId AND id > :afterId
                ORDER BY id
                LIMIT :limit
                """;
        return jdbcClient.sql(sql)
                .param("runId", runId)
                .param("afterId", afterId)
                .param("limit", limit)
                .query(RawRetailRecordRepository::mapRow)
                .list();
    }

    public List<RawRetailRecord> findMalformedByRunId(UUID runId, int limit) {
        String sql = """
                SELECT id, run_id, sheet_name, source_row_number,
                       invoice, stock_code, description, quantity,
                       invoice_date, price, customer_id, country,
                       parse_error, ingested_at
                FROM raw_retail_record
                WHERE run_id = :runId AND parse_error IS NOT NULL
                ORDER BY id
                LIMIT :limit
                """;
        return jdbcClient.sql(sql)
                .param("runId", runId)
                .param("limit", limit)
                .query(RawRetailRecordRepository::mapRow)
                .list();
    }

    public long countMalformedByRunId(UUID runId) {
        return jdbcClient.sql("SELECT COUNT(*) FROM raw_retail_record WHERE run_id = :runId AND parse_error IS NOT NULL")
                .param("runId", runId)
                .query(Long.class)
                .single();
    }

    public Map<String, Long> countBySheetName(UUID runId) {
        String sql = """
                SELECT sheet_name, COUNT(*) AS row_count
                FROM raw_retail_record
                WHERE run_id = :runId
                GROUP BY sheet_name
                ORDER BY sheet_name
                """;
        return jdbcClient.sql(sql)
                .param("runId", runId)
                .query(rs -> {
                    Map<String, Long> counts = new LinkedHashMap<>();
                    while (rs.next()) {
                        counts.put(rs.getString("sheet_name"), rs.getLong("row_count"));
                    }
                    return counts;
                });
    }

    private static void bindInsertParameters(PreparedStatement ps, RawRetailRecord record) throws SQLException {
        ps.setObject(1, record.runId());
        ps.setString(2, record.sheetName());
        ps.setLong(3, record.sourceRowNumber());
        setNullableString(ps, 4, record.invoice());
        setNullableString(ps, 5, record.stockCode());
        setNullableString(ps, 6, record.description());
        setNullableString(ps, 7, record.quantity());
        setNullableString(ps, 8, record.invoiceDate());
        setNullableString(ps, 9, record.price());
        setNullableString(ps, 10, record.customerId());
        setNullableString(ps, 11, record.country());
        setNullableString(ps, 12, record.parseError());
        ps.setObject(13, OffsetDateTime.ofInstant(record.ingestedAt(), ZoneOffset.UTC));
    }

    private static void setNullableString(PreparedStatement ps, int index, String value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, value);
        }
    }

    private static RawRetailRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime ingestedAt = rs.getObject("ingested_at", OffsetDateTime.class);
        return new RawRetailRecord(
                rs.getLong("id"),
                rs.getObject("run_id", UUID.class),
                rs.getString("sheet_name"),
                rs.getLong("source_row_number"),
                rs.getString("invoice"),
                rs.getString("stock_code"),
                rs.getString("description"),
                rs.getString("quantity"),
                rs.getString("invoice_date"),
                rs.getString("price"),
                rs.getString("customer_id"),
                rs.getString("country"),
                rs.getString("parse_error"),
                ingestedAt != null ? ingestedAt.toInstant() : null
        );
    }
}
