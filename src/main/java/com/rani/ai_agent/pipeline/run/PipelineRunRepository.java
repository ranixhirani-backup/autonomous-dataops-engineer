package com.rani.ai_agent.pipeline.run;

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
 * Spring JDBC repository for {@link PipelineRun} persistence.
 */
@Repository
public class PipelineRunRepository {

    private final JdbcClient jdbcClient;

    public PipelineRunRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public void insert(PipelineRun run) {
        String sql = """
                INSERT INTO pipeline_run (
                    id, source_file, status, total_rows_read, total_rows_persisted,
                    malformed_row_count, error_summary, started_at, finished_at
                ) VALUES (
                    :id, :sourceFile, :status, :totalRowsRead, :totalRowsPersisted,
                    :malformedRowCount, :errorSummary, :startedAt, :finishedAt
                )
                """;
        jdbcClient.sql(sql)
                .param("id", run.id())
                .param("sourceFile", run.sourceFile())
                .param("status", run.status().name())
                .param("totalRowsRead", run.totalRowsRead())
                .param("totalRowsPersisted", run.totalRowsPersisted())
                .param("malformedRowCount", run.malformedRowCount())
                .param("errorSummary", run.errorSummary())
                .param("startedAt", toOffsetDateTime(run.startedAt()))
                .param("finishedAt", toOffsetDateTime(run.finishedAt()))
                .update();
    }

    public void updateProgress(UUID id, long totalRowsRead, long totalRowsPersisted, long malformedRowCount) {
        String sql = """
                UPDATE pipeline_run
                SET total_rows_read = :totalRowsRead,
                    total_rows_persisted = :totalRowsPersisted,
                    malformed_row_count = :malformedRowCount
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("totalRowsRead", totalRowsRead)
                .param("totalRowsPersisted", totalRowsPersisted)
                .param("malformedRowCount", malformedRowCount)
                .update();
    }

    public void complete(
            UUID id,
            PipelineRunStatus status,
            long totalRowsRead,
            long totalRowsPersisted,
            long malformedRowCount,
            String errorSummary,
            Instant finishedAt
    ) {
        String sql = """
                UPDATE pipeline_run
                SET status = :status,
                    total_rows_read = :totalRowsRead,
                    total_rows_persisted = :totalRowsPersisted,
                    malformed_row_count = :malformedRowCount,
                    error_summary = :errorSummary,
                    finished_at = :finishedAt
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("status", status.name())
                .param("totalRowsRead", totalRowsRead)
                .param("totalRowsPersisted", totalRowsPersisted)
                .param("malformedRowCount", malformedRowCount)
                .param("errorSummary", errorSummary)
                .param("finishedAt", toOffsetDateTime(finishedAt))
                .update();
    }

    public Optional<PipelineRun> findById(UUID id) {
        String sql = """
                SELECT id, source_file, status, total_rows_read, total_rows_persisted,
                       malformed_row_count, error_summary, started_at, finished_at
                FROM pipeline_run
                WHERE id = :id
                """;
        return jdbcClient.sql(sql)
                .param("id", id)
                .query(PipelineRunRepository::mapRow)
                .optional();
    }

    public List<PipelineRun> findRecent(int limit) {
        String sql = """
                SELECT id, source_file, status, total_rows_read, total_rows_persisted,
                       malformed_row_count, error_summary, started_at, finished_at
                FROM pipeline_run
                ORDER BY started_at DESC
                LIMIT :limit
                """;
        return jdbcClient.sql(sql)
                .param("limit", limit)
                .query(PipelineRunRepository::mapRow)
                .list();
    }

    private static PipelineRun mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime startedAt = rs.getObject("started_at", OffsetDateTime.class);
        OffsetDateTime finishedAt = rs.getObject("finished_at", OffsetDateTime.class);
        return new PipelineRun(
                rs.getObject("id", UUID.class),
                rs.getString("source_file"),
                PipelineRunStatus.valueOf(rs.getString("status")),
                rs.getLong("total_rows_read"),
                rs.getLong("total_rows_persisted"),
                rs.getLong("malformed_row_count"),
                rs.getString("error_summary"),
                startedAt != null ? startedAt.toInstant() : null,
                finishedAt != null ? finishedAt.toInstant() : null
        );
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant != null ? OffsetDateTime.ofInstant(instant, ZoneOffset.UTC) : null;
    }
}
