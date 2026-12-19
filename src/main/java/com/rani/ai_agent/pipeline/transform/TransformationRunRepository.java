package com.rani.ai_agent.pipeline.transform;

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

/**
 * Spring JDBC repository for {@link TransformationRun}.
 */
@Repository
public class TransformationRunRepository {

    private final JdbcClient jdbcClient;

    public TransformationRunRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public void insert(TransformationRun run) {
        String sql = """
                INSERT INTO transformation_run (
                    id, ingestion_run_id, status,
                    total_raw_records, curated_count, quarantined_count,
                    missing_customer_id_count, missing_description_count, cancellation_count,
                    warning_count, failure_count, error_summary, started_at, finished_at
                ) VALUES (
                    :id, :ingestionRunId, :status,
                    :totalRawRecords, :curatedCount, :quarantinedCount,
                    :missingCustomerIdCount, :missingDescriptionCount, :cancellationCount,
                    :warningCount, :failureCount, :errorSummary, :startedAt, :finishedAt
                )
                """;
        jdbcClient.sql(sql)
                .param("id", run.id())
                .param("ingestionRunId", run.ingestionRunId())
                .param("status", run.status().name())
                .param("totalRawRecords", run.totalRawRecords())
                .param("curatedCount", run.curatedCount())
                .param("quarantinedCount", run.quarantinedCount())
                .param("missingCustomerIdCount", run.missingCustomerIdCount())
                .param("missingDescriptionCount", run.missingDescriptionCount())
                .param("cancellationCount", run.cancellationCount())
                .param("warningCount", run.warningCount())
                .param("failureCount", run.failureCount())
                .param("errorSummary", run.errorSummary())
                .param("startedAt", toOffsetDateTime(run.startedAt()))
                .param("finishedAt", toOffsetDateTime(run.finishedAt()))
                .update();
    }

    public void updateProgress(
            UUID id,
            long totalRawRecords,
            long curatedCount,
            long quarantinedCount,
            long missingCustomerIdCount,
            long missingDescriptionCount,
            long cancellationCount
    ) {
        String sql = """
                UPDATE transformation_run
                SET total_raw_records = :totalRawRecords,
                    curated_count = :curatedCount,
                    quarantined_count = :quarantinedCount,
                    missing_customer_id_count = :missingCustomerIdCount,
                    missing_description_count = :missingDescriptionCount,
                    cancellation_count = :cancellationCount
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("totalRawRecords", totalRawRecords)
                .param("curatedCount", curatedCount)
                .param("quarantinedCount", quarantinedCount)
                .param("missingCustomerIdCount", missingCustomerIdCount)
                .param("missingDescriptionCount", missingDescriptionCount)
                .param("cancellationCount", cancellationCount)
                .update();
    }

    public void complete(
            UUID id,
            TransformationRunStatus status,
            long totalRawRecords,
            long curatedCount,
            long quarantinedCount,
            long missingCustomerIdCount,
            long missingDescriptionCount,
            long cancellationCount,
            int warningCount,
            int failureCount,
            String errorSummary,
            Instant finishedAt
    ) {
        String sql = """
                UPDATE transformation_run
                SET status = :status,
                    total_raw_records = :totalRawRecords,
                    curated_count = :curatedCount,
                    quarantined_count = :quarantinedCount,
                    missing_customer_id_count = :missingCustomerIdCount,
                    missing_description_count = :missingDescriptionCount,
                    cancellation_count = :cancellationCount,
                    warning_count = :warningCount,
                    failure_count = :failureCount,
                    error_summary = :errorSummary,
                    finished_at = :finishedAt
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("status", status.name())
                .param("totalRawRecords", totalRawRecords)
                .param("curatedCount", curatedCount)
                .param("quarantinedCount", quarantinedCount)
                .param("missingCustomerIdCount", missingCustomerIdCount)
                .param("missingDescriptionCount", missingDescriptionCount)
                .param("cancellationCount", cancellationCount)
                .param("warningCount", warningCount)
                .param("failureCount", failureCount)
                .param("errorSummary", errorSummary)
                .param("finishedAt", toOffsetDateTime(finishedAt))
                .update();
    }

    public Optional<TransformationRun> findById(UUID id) {
        String sql = """
                SELECT id, ingestion_run_id, status,
                       total_raw_records, curated_count, quarantined_count,
                       missing_customer_id_count, missing_description_count, cancellation_count,
                       warning_count, failure_count, error_summary, started_at, finished_at
                FROM transformation_run
                WHERE id = :id
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(TransformationRunRepository::mapRow)
                .optional();
    }

    public List<TransformationRun> findByIngestionRunId(UUID ingestionRunId) {
        String sql = """
                SELECT id, ingestion_run_id, status,
                       total_raw_records, curated_count, quarantined_count,
                       missing_customer_id_count, missing_description_count, cancellation_count,
                       warning_count, failure_count, error_summary, started_at, finished_at
                FROM transformation_run
                WHERE ingestion_run_id = :ingestionRunId
                ORDER BY started_at DESC
                """;
        return jdbcClient.sql(sql)
                .param("ingestionRunId", ingestionRunId)
                .query(TransformationRunRepository::mapRow)
                .list();
    }

    public List<TransformationRun> findRecent(int limit) {
        String sql = """
                SELECT id, ingestion_run_id, status,
                       total_raw_records, curated_count, quarantined_count,
                       missing_customer_id_count, missing_description_count, cancellation_count,
                       warning_count, failure_count, error_summary, started_at, finished_at
                FROM transformation_run
                ORDER BY started_at DESC
                LIMIT :limit
                """;
        return jdbcClient.sql(sql)
                .param("limit", limit)
                .query(TransformationRunRepository::mapRow)
                .list();
    }

    private static TransformationRun mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime startedAt = rs.getObject("started_at", OffsetDateTime.class);
        OffsetDateTime finishedAt = rs.getObject("finished_at", OffsetDateTime.class);
        return new TransformationRun(
                rs.getObject("id", UUID.class),
                rs.getObject("ingestion_run_id", UUID.class),
                TransformationRunStatus.valueOf(rs.getString("status")),
                rs.getLong("total_raw_records"),
                rs.getLong("curated_count"),
                rs.getLong("quarantined_count"),
                rs.getLong("missing_customer_id_count"),
                rs.getLong("missing_description_count"),
                rs.getLong("cancellation_count"),
                rs.getInt("warning_count"),
                rs.getInt("failure_count"),
                rs.getString("error_summary"),
                startedAt != null ? startedAt.toInstant() : null,
                finishedAt != null ? finishedAt.toInstant() : null
        );
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant != null ? OffsetDateTime.ofInstant(instant, ZoneOffset.UTC) : null;
    }
}
