package com.rani.ai_agent.agent.verification;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.remediation.DeduplicationPreview;
import com.rani.ai_agent.agent.remediation.DeduplicationPreviewRepository;
import com.rani.ai_agent.agent.remediation.RemediationExecution;
import com.rani.ai_agent.agent.remediation.RemediationExecutionRepository;
import com.rani.ai_agent.agent.remediation.RemediationExecutionStatus;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository.BatchTotals;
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
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * Independently re-evaluates pipeline data and quality checks after remediation execution, compares
 * before-and-after metrics, and resolves or escalates the incident.
 */
@Service
public class VerificationService {

    private static final String AGENT_ACTOR = "AGENT";
    private static final TypeReference<Map<String, Object>> OBJECT_MAP_TYPE = new TypeReference<>() {
    };

    private final IncidentService incidentService;
    private final PipelineRunRepository pipelineRunRepository;
    private final RawRetailRecordRepository rawRetailRecordRepository;
    private final CuratedRetailTransactionRepository curatedRepository;
    private final QuarantinedRetailRecordRepository quarantinedRepository;
    private final QualityCheckResultRepository qualityCheckRepository;
    private final BatchQualityDetector qualityDetector;
    private final RemediationExecutionRepository executionRepository;
    private final DeduplicationPreviewRepository previewRepository;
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
            DeduplicationPreviewRepository previewRepository,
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
        this.previewRepository = previewRepository;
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

        BatchTotals afterTotals = curatedRepository.summarizeTotals(transformRunId);
        long curatedCount = afterTotals.rowCount();
        long quarantinedCount = quarantinedRepository.countByTransformationRunId(transformRunId);
        long rawCount = ingestionRunId != null
                ? rawRetailRecordRepository.countByRunId(ingestionRunId)
                : (curatedCount + quarantinedCount);
        long missingCustomer = curatedRepository.countMissingCustomerId(transformRunId);
        long missingDescription = curatedRepository.countMissingDescription(transformRunId);
        long cancellations = curatedRepository.countCancellations(transformRunId);
        long crossSheetDuplicates = curatedRepository.countCrossSheetExactDuplicates(transformRunId);
        long sameSheetRepeats = curatedRepository.countSameSheetRepetitions(transformRunId);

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
        afterMetrics.put("totalQuantity", afterTotals.totalQuantity());
        afterMetrics.put("totalLineAmount", afterTotals.totalLineAmount().toPlainString());
        afterMetrics.put("quarantinedCount", quarantinedCount);
        afterMetrics.put("missingCustomerIdCount", missingCustomer);
        afterMetrics.put("missingDescriptionCount", missingDescription);
        afterMetrics.put("cancellationCount", cancellations);
        afterMetrics.put("exactDuplicateCount", crossSheetDuplicates);
        afterMetrics.put("crossSheetExactDuplicateCount", crossSheetDuplicates);
        afterMetrics.put("sameSheetRepeatCount", sameSheetRepeats);
        afterMetrics.put("qualityChecks", freshChecks.stream().map(c -> Map.of(
                "checkName", c.checkName(),
                "status", c.status().name(),
                "details", c.details()
        )).toList());

        List<String> dedupFailures = List.of();
        if (plan.actionType() == RemediationActionType.DEDUPLICATE_BATCH) {
            dedupFailures = verifyDeduplicationOutcome(
                    plan, execution, afterTotals, crossSheetDuplicates, sameSheetRepeats, rawCount, ingestionRunId, afterMetrics
            );
        }

        boolean anyFail = freshChecks.stream().anyMatch(c -> c.status() == QualityCheckStatus.FAIL);
        boolean conditionCleared = dedupFailures.isEmpty()
                && isOriginalConditionCleared(incident, plan.actionType(), freshChecks, crossSheetDuplicates, anyFail);

        if (conditionCleared) {
            String summary = "Independent verification passed for " + plan.actionType()
                    + " (curated=" + curatedCount + ", quarantined=" + quarantinedCount
                    + ", crossSheetDuplicates=" + crossSheetDuplicates
                    + ", sameSheetRepeats=" + sameSheetRepeats + ").";
            return passAndResolve(incident, execution, summary, afterMetrics);
        }

        String summary = "Independent verification failed: "
                + (!dedupFailures.isEmpty()
                        ? String.join("; ", dedupFailures)
                        : "original incident condition persists or quality checks still FAIL ("
                                + freshChecks.stream()
                                        .filter(c -> c.status() != QualityCheckStatus.PASS)
                                        .map(c -> c.checkName() + "=" + c.status())
                                        .toList()
                                + ", crossSheetDuplicates=" + crossSheetDuplicates + ").");
        return failAndEscalate(incident, execution, summary, afterMetrics);
    }

    private List<String> verifyDeduplicationOutcome(
            RemediationPlan plan,
            RemediationExecution execution,
            BatchTotals afterTotals,
            long afterCrossSheetDuplicates,
            long afterSameSheetRepeats,
            long afterRawCount,
            UUID ingestionRunId,
            Map<String, Object> afterMetrics
    ) {
        List<String> failures = new ArrayList<>();
        if (afterCrossSheetDuplicates > 0) {
            failures.add("crossSheetExactDuplicateCount=" + afterCrossSheetDuplicates + " (expected 0)");
        }

        Map<String, Object> before = parseJsonMap(execution.beforeMetricsJson());
        long beforeCuratedCount = asLong(before.get("curatedCount"));
        long beforeQty = asLong(before.get("totalQuantity"));
        BigDecimal beforeLineAmount = asBigDecimal(before.get("totalLineAmount"));
        long beforeSameSheetRepeats = asLong(before.get("sameSheetRepeatCount"));
        long beforeRawCount = before.containsKey("rawCount") ? asLong(before.get("rawCount")) : -1L;

        long curatedReduction = beforeCuratedCount - afterTotals.rowCount();
        BigDecimal qtyReduction = BigDecimal.valueOf(beforeQty - afterTotals.totalQuantity()).setScale(4, RoundingMode.HALF_UP);
        BigDecimal lineTotalReduction = beforeLineAmount.subtract(afterTotals.totalLineAmount()).setScale(4, RoundingMode.HALF_UP);

        afterMetrics.put("beforeCuratedCount", beforeCuratedCount);
        afterMetrics.put("beforeSameSheetRepeatCount", beforeSameSheetRepeats);
        afterMetrics.put("curatedReduction", curatedReduction);
        afterMetrics.put("quantityReduction", qtyReduction.toPlainString());
        afterMetrics.put("lineTotalReduction", lineTotalReduction.toPlainString());

        if (afterSameSheetRepeats != beforeSameSheetRepeats) {
            failures.add("same-sheet repetitions changed (before=" + beforeSameSheetRepeats
                    + ", after=" + afterSameSheetRepeats + ")");
        }
        if (curatedReduction != execution.rowsAffected()) {
            failures.add("curated reduction (" + curatedReduction + ") != rowsAffected (" + execution.rowsAffected() + ")");
        }
        if (ingestionRunId != null && beforeRawCount >= 0 && afterRawCount != beforeRawCount) {
            failures.add("raw_retail_record count changed (before=" + beforeRawCount + ", after=" + afterRawCount + ")");
        }

        Optional<DeduplicationPreview> previewOpt = previewRepository.findByPlanId(plan.id());
        if (previewOpt.isEmpty()) {
            failures.add("missing persisted deduplication preview");
        } else {
            DeduplicationPreview preview = previewOpt.get();
            afterMetrics.put("previewDeletionCount", preview.deletionCount());
            afterMetrics.put("previewQuantityImpact", preview.quantityImpact().toPlainString());
            afterMetrics.put("previewLineTotalImpact", preview.lineTotalImpact().toPlainString());
            if (curatedReduction != preview.deletionCount()) {
                failures.add("curated reduction (" + curatedReduction + ") != preview deletionCount (" + preview.deletionCount() + ")");
            }
            if (qtyReduction.compareTo(preview.quantityImpact()) != 0) {
                failures.add("quantity reduction (" + qtyReduction.toPlainString()
                        + ") != preview quantityImpact (" + preview.quantityImpact().toPlainString() + ")");
            }
            if (lineTotalReduction.compareTo(preview.lineTotalImpact()) != 0) {
                failures.add("line_total reduction (" + lineTotalReduction.toPlainString()
                        + ") != preview lineTotalImpact (" + preview.lineTotalImpact().toPlainString() + ")");
            }
        }
        return failures;
    }

    private Map<String, Object> parseJsonMap(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        return objectMapper.readValue(json, OBJECT_MAP_TYPE);
    }

    private static long asLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        if (val != null) {
            return Long.parseLong(val.toString());
        }
        return 0L;
    }

    private static BigDecimal asBigDecimal(Object val) {
        if (val == null) {
            return BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP);
        }
        return new BigDecimal(val.toString()).setScale(4, RoundingMode.HALF_UP);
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
