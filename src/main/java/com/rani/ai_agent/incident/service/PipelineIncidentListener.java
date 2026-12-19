package com.rani.ai_agent.incident.service;

import java.util.List;

import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.pipeline.ingestion.IngestionRunCompletedEvent;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunStatus;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunCompletedEvent;
import com.rani.ai_agent.pipeline.transform.TransformationRunStatus;
import com.rani.ai_agent.pipeline.validation.QualityCheckResult;
import com.rani.ai_agent.pipeline.validation.QualityCheckStatus;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Listens for completed ingestion and transformation runs and opens incidents on failures or quality anomalies.
 */
@Component
public class PipelineIncidentListener {

    private static final String PIPELINE_ACTOR = "PIPELINE";

    private final IncidentService incidentService;

    public PipelineIncidentListener(IncidentService incidentService) {
        this.incidentService = incidentService;
    }

    @EventListener
    public void onIngestionCompleted(IngestionRunCompletedEvent event) {
        PipelineRun run = event.run();
        if (run.status() == PipelineRunStatus.FAILED) {
            incidentService.openIncident(
                    IncidentType.INGESTION_FAILURE,
                    IncidentSeverity.CRITICAL,
                    run.id(),
                    null,
                    null,
                    "Ingestion run failed for " + run.sourceFile(),
                    run.errorSummary() != null ? run.errorSummary() : "Ingestion run terminated with FAILED status.",
                    PIPELINE_ACTOR,
                    null
            );
        } else if (run.status() == PipelineRunStatus.COMPLETED_WITH_ERRORS) {
            incidentService.openIncident(
                    IncidentType.MALFORMED_RAW_ROWS,
                    IncidentSeverity.MEDIUM,
                    run.id(),
                    null,
                    null,
                    "Malformed raw rows detected during ingestion (" + run.malformedRowCount() + ")",
                    run.errorSummary() != null
                            ? run.errorSummary()
                            : run.malformedRowCount() + " malformed row(s) preserved during ingestion.",
                    PIPELINE_ACTOR,
                    null
            );
        }
    }

    @EventListener
    public void onTransformationCompleted(TransformationRunCompletedEvent event) {
        TransformationRun run = event.run();
        List<QualityCheckResult> checks = event.qualityChecks() != null ? event.qualityChecks() : List.of();

        boolean openedCheckFailure = false;
        for (QualityCheckResult check : checks) {
            if (check.status() == QualityCheckStatus.FAIL) {
                openedCheckFailure = true;
                IncidentSeverity severity = isCriticalCheck(check.checkName())
                        ? IncidentSeverity.CRITICAL
                        : IncidentSeverity.HIGH;
                incidentService.openIncident(
                        IncidentType.QUALITY_CHECK_FAILURE,
                        severity,
                        run.ingestionRunId(),
                        run.id(),
                        check.checkName(),
                        "Quality check FAILED: " + check.checkName(),
                        check.details(),
                        PIPELINE_ACTOR,
                        null
                );
            } else if (check.status() == QualityCheckStatus.WARN) {
                incidentService.openIncident(
                        IncidentType.QUALITY_CHECK_WARNING,
                        IncidentSeverity.MEDIUM,
                        run.ingestionRunId(),
                        run.id(),
                        check.checkName(),
                        "Quality check WARNING: " + check.checkName(),
                        check.details(),
                        PIPELINE_ACTOR,
                        null
                );
            }
        }

        if (run.status() == TransformationRunStatus.FAILED && !openedCheckFailure) {
            incidentService.openIncident(
                    IncidentType.TRANSFORMATION_FAILURE,
                    IncidentSeverity.CRITICAL,
                    run.ingestionRunId(),
                    run.id(),
                    null,
                    "Transformation run failed unexpectedly",
                    run.errorSummary() != null ? run.errorSummary() : "Transformation run terminated with FAILED status.",
                    PIPELINE_ACTOR,
                    null
            );
        }
    }

    private static boolean isCriticalCheck(String checkName) {
        return "EMPTY_BATCH".equals(checkName) || "NON_EMPTY_CURATED_OUTPUT".equals(checkName);
    }
}
