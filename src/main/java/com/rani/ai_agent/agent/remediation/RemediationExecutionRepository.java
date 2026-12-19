package com.rani.ai_agent.agent.remediation;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.rani.ai_agent.agent.planning.RemediationActionType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Spring JDBC repository for {@link RemediationExecution}.
 */
@Repository
public class RemediationExecutionRepository {

    private final JdbcClient jdbcClient;

    public RemediationExecutionRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public void insert(RemediationExecution exec) {
        String sql = """
                INSERT INTO remediation_execution (
                    id, plan_id, incident_id, action_type, status, rows_affected,
                    result_ingestion_run_id, result_transformation_run_id,
                    before_metrics_json, after_metrics_json,
                    verification_passed, verification_summary,
                    executed_by, started_at, finished_at
                ) VALUES (
                    :id, :planId, :incidentId, :actionType, :status, :rowsAffected,
                    :resultIngestionRunId, :resultTransformationRunId,
                    :beforeMetricsJson, :afterMetricsJson,
                    :verificationPassed, :verificationSummary,
                    :executedBy, :startedAt, :finishedAt
                )
                """;
        jdbcClient.sql(sql)
                .param("id", exec.id())
                .param("planId", exec.planId())
                .param("incidentId", exec.incidentId())
                .param("actionType", exec.actionType().name())
                .param("status", exec.status().name())
                .param("rowsAffected", exec.rowsAffected())
                .param("resultIngestionRunId", exec.resultIngestionRunId(), Types.OTHER)
                .param("resultTransformationRunId", exec.resultTransformationRunId(), Types.OTHER)
                .param("beforeMetricsJson", exec.beforeMetricsJson(), Types.VARCHAR)
                .param("afterMetricsJson", exec.afterMetricsJson(), Types.VARCHAR)
                .param("verificationPassed", exec.verificationPassed(), Types.BOOLEAN)
                .param("verificationSummary", exec.verificationSummary(), Types.VARCHAR)
                .param("executedBy", exec.executedBy())
                .param("startedAt", toOffsetDateTime(exec.startedAt()))
                .param("finishedAt", toOffsetDateTime(exec.finishedAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                .update();
    }

    public void updateVerification(
            UUID id,
            String afterMetricsJson,
            boolean verificationPassed,
            String verificationSummary
    ) {
        String sql = """
                UPDATE remediation_execution
                SET after_metrics_json = :afterMetricsJson,
                    verification_passed = :verificationPassed,
                    verification_summary = :verificationSummary
                WHERE id = :id
                """;
        jdbcClient.sql(sql)
                .param("id", id)
                .param("afterMetricsJson", afterMetricsJson, Types.VARCHAR)
                .param("verificationPassed", verificationPassed)
                .param("verificationSummary", verificationSummary, Types.VARCHAR)
                .update();
    }

    public Optional<RemediationExecution> findByPlanId(UUID planId) {
        String sql = """
                SELECT id, plan_id, incident_id, action_type, status, rows_affected,
                       result_ingestion_run_id, result_transformation_run_id,
                       before_metrics_json, after_metrics_json,
                       verification_passed, verification_summary,
                       executed_by, started_at, finished_at
                FROM remediation_execution
                WHERE plan_id = :planId
                """;
        return jdbcClient.sql(sql)
                .param("planId", planId)
                .query(RemediationExecutionRepository::mapRow)
                .optional();
    }

    public List<RemediationExecution> findByIncidentId(UUID incidentId) {
        String sql = """
                SELECT id, plan_id, incident_id, action_type, status, rows_affected,
                       result_ingestion_run_id, result_transformation_run_id,
                       before_metrics_json, after_metrics_json,
                       verification_passed, verification_summary,
                       executed_by, started_at, finished_at
                FROM remediation_execution
                WHERE incident_id = :incidentId
                ORDER BY started_at DESC
                """;
        return jdbcClient.sql(sql)
                .param("incidentId", incidentId)
                .query(RemediationExecutionRepository::mapRow)
                .list();
    }

    private static RemediationExecution mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new RemediationExecution(
                rs.getObject("id", UUID.class),
                rs.getObject("plan_id", UUID.class),
                rs.getObject("incident_id", UUID.class),
                RemediationActionType.valueOf(rs.getString("action_type")),
                RemediationExecutionStatus.valueOf(rs.getString("status")),
                rs.getLong("rows_affected"),
                rs.getObject("result_ingestion_run_id", UUID.class),
                rs.getObject("result_transformation_run_id", UUID.class),
                rs.getString("before_metrics_json"),
                rs.getString("after_metrics_json"),
                (Boolean) rs.getObject("verification_passed"),
                rs.getString("verification_summary"),
                rs.getString("executed_by"),
                toInstant(rs.getObject("started_at", OffsetDateTime.class)),
                toInstant(rs.getObject("finished_at", OffsetDateTime.class))
        );
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant != null ? OffsetDateTime.ofInstant(instant, ZoneOffset.UTC) : null;
    }

    private static Instant toInstant(OffsetDateTime odt) {
        return odt != null ? odt.toInstant() : null;
    }
}
