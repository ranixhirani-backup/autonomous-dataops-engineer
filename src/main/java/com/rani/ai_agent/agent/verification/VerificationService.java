package com.rani.ai_agent.agent.verification;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.remediation.RemediationExecution;
import com.rani.ai_agent.agent.remediation.RemediationExecutionRepository;
import com.rani.ai_agent.agent.remediation.RemediationExecutionStatus;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.run.PipelineRunStatus;
import com.rani.ai_agent.pipeline.validation.BatchQualityDetector;
import com.rani.ai_agent.pipeline.validation.BatchQualityDetector.BatchMetrics;
import com.rani.ai_agent.pipeline.validation.QualityCheckResult;
import com.rani.ai_agent.pipeline.validation.QualityCheckResultRepository;
import com.rani.ai_agent.pipeline.validation.QualityCheckStatus;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

/**
 * Independently re-evaluates pipeline data and quality checks after remediation execution, compares
 * before-and-after metrics, and resolves or escalates the incident.
 */
@Service
public class VerificationService {

    private static final String AGENT_ACTOR = "AGENT";

    private final IncidentService incidentService;
    private final PipelineRunRepository pipelineRunRepository;
    private final RawRetailRecordRepository rawRetailRecordRepository;
    private final CuratedRetailTransactionRepository curatedRepository;
    private final QuarantinedRetailRecordRepository quarantinedRepository;
    private final QualityCheckResultRepository qualityCheckRepository;
    private final BatchQualityDetector qualityDetector;
    private final RemediationExecutionRepository executionRepository;
    private final ObjectMapper objectMapper;

    public VerificationService(
            IncidentService incidentService,
            PipelineRunRepository pipelineRunRepository,
            RawRetailRecordRepository rawRetailRecordRepository,
            CuratedRetailTransactionRepository curatedRepository,
            QuarantinedRetailRecordRepository quarantinedRepository,
            QualityCheckResultRepository qualityCheckRepository,
            BatchQualityDetector qualityDetector,
            RemediationExecutionRepository executionRepository,
            ObjectMapper objectMapper
    ) {
        this.incidentService = incidentService;
        this.pipelineRunRepository = pipelineRunRepository;
        this.rawRetailRecordRepository = rawRetailRecordRepository;
        this.curatedRepository = curatedRepository;
        this.quarantinedRepository = quarantinedRepository;
        this.qualityCheckRepository = qualityCheckRepository;
        this.qualityDetector = qualityDetector;
        this.executionRepository = executionRepository;
        this.objectMapper = objectMapper;
    }

    public record VerificationOutcome(
            boolean passed,
            String summary,
            String afterMetricsJson
    ) {
    }

    public VerificationOutcome verify(
            Incident incident,
            RemediationPlan plan,
            RemediationExecution execution
    ) {
        if (incident.status() != IncidentStatus.VERIFYING) {
            throw new IllegalStateException(
                    "Incident " + incident.id() + " must be in VERIFYING status, was " + incident.status()
            );
        }

        if (execution.status() != RemediationExecutionStatus.SUCCEEDED) {
            String reason = "Remediation execution did not succeed (status=" + execution.status() + ").";
            return failAndEscalate(incident, execution, reason, Map.of("executionStatus", execution.status().name()));
        }

        UUID ingestionRunId = execution.resultIngestionRunId() != null
                ? execution.resultIngestionRunId()
                : plan.targetIngestionRunId();
        UUID transformRunId = execution.resultTransformationRunId() != null
                ? execution.resultTransformationRunId()
                : plan.targetTransformationRunId();

        Map<String, Object> afterMetrics = new LinkedHashMap<>();
        afterMetrics.put("verifiedAt", Instant.now().toString());
        if (ingestionRunId != null) {
            afterMetrics.put("ingestionRunId", ingestionRunId.toString());
        }
        if (transformRunId != null) {
            afterMetrics.put("transformationRunId", transformRunId.toString());
        }

        if (plan.actionType() == RemediationActionType.NO_ACTION_REQUIRED) {
            String summary = "Warning acknowledged with NO_ACTION_REQUIRED; incident verified and closed.";
            return passAndResolve(incident, execution, summary, afterMetrics);
        }

        if (transformRunId == null) {
            if (ingestionRunId != null) {
                PipelineRun run = pipelineRunRepository.findById(ingestionRunId).orElse(null);
                boolean ok = run != null && run.status() == PipelineRunStatus.COMPLETED && run.totalRowsPersisted() > 0;
                afterMetrics.put("ingestionStatus", run != null ? run.status().name() : "MISSING");
                if (ok) {
                    return passAndResolve(incident, execution,
                            "Replayed ingestion run " + ingestionRunId + " completed with " + run.totalRowsPersisted() + " rows.",
                            afterMetrics);
                }
                return failAndEscalate(incident, execution,
                        "Replayed ingestion run did not complete cleanly.", afterMetrics);
            }
            return failAndEscalate(incident, execution,
                    "No transformation or ingestion run available to verify post-remediation state.", afterMetrics);
        }

        long curatedCount = curatedRepository.countByTransformationRunId(transformRunId);
        long quarantinedCount = quarantinedRepository.countByTransformationRunId(transformRunId);
        long rawCount = ingestionRunId != null
                ? rawRetailRecordRepository.countByRunId(ingestionRunId)
                : (curatedCount + quarantinedCount);
        long missingCustomer = curatedRepository.countMissingCustomerId(transformRunId);
        long missingDescription = curatedRepository.countMissingDescription(transformRunId);
        long cancellations = curatedRepository.countCancellations(transformRunId);
        long exactDuplicates = curatedRepository.countExactDuplicates(transformRunId);

        BatchMetrics recalculated = new BatchMetrics(
                rawCount,
                curatedCount,
                quarantinedCount,
                missingCustomer,
                missingDescription,
                cancellations
        );
        List<QualityCheckResult> freshChecks = qualityDetector.evaluate(
                transformRunId,
                ingestionRunId,
                recalculated,
                Instant.now()
        );
        qualityCheckRepository.batchInsert(freshChecks);

        afterMetrics.put("rawCount", rawCount);
        afterMetrics.put("curatedCount", curatedCount);
        afterMetrics.put("quarantinedCount", quarantinedCount);
        afterMetrics.put("missingCustomerIdCount", missingCustomer);
        afterMetrics.put("missingDescriptionCount", missingDescription);
        afterMetrics.put("cancellationCount", cancellations);
        afterMetrics.put("exactDuplicateCount", exactDuplicates);
        afterMetrics.put("qualityChecks", freshChecks.stream().map(c -> Map.of(
                "checkName", c.checkName(),
                "status", c.status().name(),
                "details", c.details()
        )).toList());

        boolean anyFail = freshChecks.stream().anyMatch(c -> c.status() == QualityCheckStatus.FAIL);
        boolean conditionCleared = isOriginalConditionCleared(incident, plan.actionType(), freshChecks, exactDuplicates, anyFail);

        if (conditionCleared) {
            String summary = "Independent verification passed for " + plan.actionType()
                    + " (curated=" + curatedCount + ", quarantined=" + quarantinedCount
                    + ", duplicates=" + exactDuplicates + ").";
            return passAndResolve(incident, execution, summary, afterMetrics);
        }

        String summary = "Independent verification failed: original incident condition persists or quality checks still FAIL ("
                + freshChecks.stream()
                        .filter(c -> c.status() != QualityCheckStatus.PASS)
                        .map(c -> c.checkName() + "=" + c.status())
                        .toList()
                + ", duplicates=" + exactDuplicates + ").";
        return failAndEscalate(incident, execution, summary, afterMetrics);
    }

    private static boolean isOriginalConditionCleared(
            Incident incident,
            RemediationActionType actionType,
            List<QualityCheckResult> freshChecks,
            long exactDuplicates,
            boolean anyFail
    ) {
        if (anyFail) {
            return false;
        }
        if (actionType == RemediationActionType.DEDUPLICATE_BATCH && exactDuplicates > 0) {
            return false;
        }
        if (incident.incidentType() == IncidentType.QUALITY_CHECK_FAILURE
                || incident.incidentType() == IncidentType.QUALITY_CHECK_WARNING) {
            String checkName = incident.checkName();
            if (checkName != null && !checkName.isBlank()) {
                return freshChecks.stream()
                        .filter(c -> checkName.equals(c.checkName()))
                        .allMatch(c -> c.status() == QualityCheckStatus.PASS);
            }
        }
        return true;
    }

    private VerificationOutcome passAndResolve(
            Incident incident,
            RemediationExecution execution,
            String summary,
            Map<String, Object> afterMetrics
    ) {
        String afterJson = objectMapper.writeValueAsString(afterMetrics);
        executionRepository.updateVerification(execution.id(), afterJson, true, summary);
        incidentService.addEvent(
                incident.id(),
                IncidentEventType.VERIFICATION_RESULT,
                AGENT_ACTOR,
                "VERIFICATION PASSED: " + summary,
                afterJson
        );
        incidentService.transitionStatus(
                incident.id(),
                IncidentStatus.RESOLVED,
                AGENT_ACTOR,
                summary,
                null,
                summary
        );
        return new VerificationOutcome(true, summary, afterJson);
    }

    private VerificationOutcome failAndEscalate(
            Incident incident,
            RemediationExecution execution,
            String summary,
            Map<String, Object> afterMetrics
    ) {
        String afterJson = objectMapper.writeValueAsString(afterMetrics);
        executionRepository.updateVerification(execution.id(), afterJson, false, summary);
        incidentService.addEvent(
                incident.id(),
                IncidentEventType.VERIFICATION_RESULT,
                AGENT_ACTOR,
                "VERIFICATION FAILED: " + summary,
                afterJson
        );
        incidentService.transitionStatus(
                incident.id(),
                IncidentStatus.ESCALATED,
                AGENT_ACTOR,
                summary,
                null,
                null
        );
        return new VerificationOutcome(false, summary, afterJson);
    }
}
