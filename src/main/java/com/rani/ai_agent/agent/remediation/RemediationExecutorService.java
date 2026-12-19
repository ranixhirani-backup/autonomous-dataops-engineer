package com.rani.ai_agent.agent.remediation;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import com.rani.ai_agent.agent.planning.PlanApprovalStatus;
import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanRepository;
import com.rani.ai_agent.config.AgentProperties;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecord;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.curated.TransactionType;
import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.run.PipelineRunStatus;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunRepository;
import com.rani.ai_agent.pipeline.transform.TransformationService;
import com.rani.ai_agent.pipeline.validation.RecordValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/**
 * Deterministic, guardrail-enforced Java remediation executor.
 *
 * <p>Enforces human approval, idempotency, allowlisted actions, blast-radius limits, and transactional
 * safety without ever mutating {@code raw_retail_record} or executing LLM-generated code/SQL.
 */
@Service
public class RemediationExecutorService {

    private static final Logger log = LoggerFactory.getLogger(RemediationExecutorService.class);
    private static final String AGENT_ACTOR = "AGENT";
    private static final List<DateTimeFormatter> DATE_FORMATS = List.of(
            DateTimeFormatter.ofPattern("M/d/yy H:mm", Locale.ROOT),
            DateTimeFormatter.ofPattern("M/d/yyyy H:mm", Locale.ROOT),
            DateTimeFormatter.ofPattern("M/d/yy H:mm:ss", Locale.ROOT),
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT),
            DateTimeFormatter.ISO_LOCAL_DATE_TIME
    );

    private final AgentProperties agentProperties;
    private final IncidentService incidentService;
    private final RemediationPlanRepository planRepository;
    private final RemediationExecutionRepository executionRepository;
    private final PipelineRunRepository pipelineRunRepository;
    private final RawRetailRecordRepository rawRetailRecordRepository;
    private final TransformationRunRepository transformationRunRepository;
    private final CuratedRetailTransactionRepository curatedRepository;
    private final QuarantinedRetailRecordRepository quarantinedRepository;
    private final RecordValidator recordValidator;
    private final IngestionService ingestionService;
    private final TransformationService transformationService;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;

    public RemediationExecutorService(
            AgentProperties agentProperties,
            IncidentService incidentService,
            RemediationPlanRepository planRepository,
            RemediationExecutionRepository executionRepository,
            PipelineRunRepository pipelineRunRepository,
            RawRetailRecordRepository rawRetailRecordRepository,
            TransformationRunRepository transformationRunRepository,
            CuratedRetailTransactionRepository curatedRepository,
            QuarantinedRetailRecordRepository quarantinedRepository,
            RecordValidator recordValidator,
            IngestionService ingestionService,
            TransformationService transformationService,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper
    ) {
        this.agentProperties = agentProperties;
        this.incidentService = incidentService;
        this.planRepository = planRepository;
        this.executionRepository = executionRepository;
        this.pipelineRunRepository = pipelineRunRepository;
        this.rawRetailRecordRepository = rawRetailRecordRepository;
        this.transformationRunRepository = transformationRunRepository;
        this.curatedRepository = curatedRepository;
        this.quarantinedRepository = quarantinedRepository;
        this.recordValidator = recordValidator;
        this.ingestionService = ingestionService;
        this.transformationService = transformationService;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
    }

    public RemediationExecution executeApprovedPlan(UUID planId, String executedBy) {
        RemediationPlan plan = planRepository.findById(planId)
                .orElseThrow(() -> new IllegalArgumentException("Remediation plan not found: " + planId));

        // Idempotency / duplicate-execution check
        Optional<RemediationExecution> existing = executionRepository.findByPlanId(planId);
        if (existing.isPresent()) {
            log.info("Returning existing RemediationExecution {} for plan {} (idempotent guard)",
                    existing.get().id(), planId);
            return existing.get();
        }

        if (plan.approvalStatus() != PlanApprovalStatus.APPROVED) {
            throw new IllegalStateException(
                    "Plan " + planId + " cannot execute without APPROVED status (current=" + plan.approvalStatus() + ")"
            );
        }

        Incident incident = incidentService.getIncident(plan.incidentId());
        if (incident.status() != IncidentStatus.REMEDIATING) {
            throw new IllegalStateException(
                    "Incident " + incident.id() + " must be in REMEDIATING status to execute plan (current=" + incident.status() + ")"
            );
        }

        Instant startedAt = Instant.now();
        String beforeJson = captureBeforeMetrics(plan);

        String guardrailError = checkGuardrails(plan);
        if (guardrailError != null) {
            return recordEscalation(plan, incident, guardrailError, beforeJson, executedBy, startedAt);
        }

        try {
            ExecutionOutcome outcome = switch (plan.actionType()) {
                case MARK_CANCELLATION_TYPE -> executeMarkCancellationType(plan);
                case DEDUPLICATE_BATCH -> executeDeduplicateBatch(plan);
                case NORMALIZE_FIELDS -> executeNormalizeFields(plan);
                case QUARANTINE_INVALID_ROWS -> executeQuarantineInvalidRows(plan);
                case RETRY_TRANSFORMATION -> executeRetryTransformation(plan);
                case REPLAY_BATCH -> executeReplayBatch(plan);
                case NO_ACTION_REQUIRED -> new ExecutionOutcome(0L, null, null, "No data mutation required.");
                case ESCALATE_TO_HUMAN -> throw new IllegalStateException("ESCALATE_TO_HUMAN cannot be executed as a mutation.");
            };

            Instant finishedAt = Instant.now();
            RemediationExecution execution = new RemediationExecution(
                    UUID.randomUUID(),
                    plan.id(),
                    incident.id(),
                    plan.actionType(),
                    RemediationExecutionStatus.SUCCEEDED,
                    outcome.rowsAffected(),
                    outcome.resultIngestionRunId(),
                    outcome.resultTransformationRunId(),
                    beforeJson,
                    null,
                    null,
                    outcome.summary(),
                    executedBy,
                    startedAt,
                    finishedAt
            );
            executionRepository.insert(execution);
            planRepository.updateApproval(
                    plan.id(),
                    PlanApprovalStatus.EXECUTED,
                    plan.approvedBy(),
                    plan.approvedAt(),
                    null,
                    finishedAt
            );

            incidentService.addEvent(
                    incident.id(),
                    IncidentEventType.REMEDIATION_EXECUTED,
                    executedBy,
                    "Executed " + plan.actionType() + " (rowsAffected=" + outcome.rowsAffected() + "): " + outcome.summary(),
                    objectMapper.writeValueAsString(Map.of(
                            "executionId", execution.id().toString(),
                            "planId", plan.id().toString(),
                            "actionType", plan.actionType().name(),
                            "rowsAffected", outcome.rowsAffected()
                    ))
            );
            incidentService.transitionStatus(
                    incident.id(),
                    IncidentStatus.VERIFYING,
                    AGENT_ACTOR,
                    "Remediation executed; starting independent verification.",
                    null,
                    null
            );
            return execution;
        } catch (RuntimeException ex) {
            String message = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            log.error("Remediation execution failed for plan {}: {}", plan.id(), message, ex);
            Instant finishedAt = Instant.now();
            RemediationExecution failed = new RemediationExecution(
                    UUID.randomUUID(),
                    plan.id(),
                    incident.id(),
                    plan.actionType(),
                    RemediationExecutionStatus.FAILED,
                    0L,
                    null,
                    null,
                    beforeJson,
                    null,
                    false,
                    message,
                    executedBy,
                    startedAt,
                    finishedAt
            );
            executionRepository.insert(failed);
            planRepository.updateApproval(
                    plan.id(),
                    PlanApprovalStatus.FAILED,
                    plan.approvedBy(),
                    plan.approvedAt(),
                    message,
                    finishedAt
            );
            incidentService.addEvent(
                    incident.id(),
                    IncidentEventType.REMEDIATION_EXECUTED,
                    executedBy,
                    "Remediation FAILED: " + message,
                    null
            );
            incidentService.transitionStatus(
                    incident.id(),
                    IncidentStatus.ESCALATED,
                    AGENT_ACTOR,
                    "Remediation failed (" + message + "); escalated to human.",
                    null,
                    null
            );
            return failed;
        }
    }

    private String checkGuardrails(RemediationPlan plan) {
        if (plan.actionType() == RemediationActionType.ESCALATE_TO_HUMAN) {
            return "Action ESCALATE_TO_HUMAN cannot be executed automatically.";
        }
        if (plan.estimatedAffectedRows() > agentProperties.getMaxBlastRadiusRows()) {
            return "Estimated affected rows (" + plan.estimatedAffectedRows()
                    + ") exceeds maxBlastRadiusRows (" + agentProperties.getMaxBlastRadiusRows() + ").";
        }

        if (plan.targetTransformationRunId() != null) {
            Optional<TransformationRun> tr = transformationRunRepository.findById(plan.targetTransformationRunId());
            if (tr.isEmpty()) {
                return "Target transformation run not found: " + plan.targetTransformationRunId();
            }
            long total = tr.get().totalRawRecords();
            if (total >= 10 && plan.estimatedAffectedRows() > 0) {
                double rate = (double) plan.estimatedAffectedRows() / total;
                if (rate > agentProperties.getMaxBlastRadiusRate()) {
                    return String.format(
                            Locale.ROOT,
                            "Estimated blast radius rate %.2f%% exceeds maxBlastRadiusRate %.2f%%.",
                            rate * 100.0,
                            agentProperties.getMaxBlastRadiusRate() * 100.0
                    );
                }
            }
        }
        return null;
    }

    private ExecutionOutcome executeMarkCancellationType(RemediationPlan plan) {
        UUID transformRunId = requireTransformRunId(plan);
        return transactionTemplate.execute(status -> {
            List<QuarantinedRetailRecord> candidates = quarantinedRepository.findAllByRuleCode(
                    transformRunId, "NEGATIVE_SALE_QUANTITY"
            );
            if (candidates.isEmpty()) {
                return new ExecutionOutcome(0L, null, transformRunId, "No NEGATIVE_SALE_QUANTITY rows found in quarantine.");
            }

            List<CuratedRetailTransaction> toPromote = new ArrayList<>();
            List<Long> quarantineIdsToDelete = new ArrayList<>();
            Instant now = Instant.now();

            for (QuarantinedRetailRecord q : candidates) {
                RawRetailRecord raw = rawRetailRecordRepository.findById(q.rawRecordId()).orElse(null);
                if (raw == null) {
                    continue;
                }
                Integer qty = parseInteger(raw.quantity());
                BigDecimal price = parseDecimal(raw.price());
                Instant ts = parseTimestamp(raw.invoiceDate());
                if (qty == null || qty >= 0 || price == null || price.compareTo(BigDecimal.ZERO) <= 0 || ts == null) {
                    continue;
                }
                if (isBlank(raw.invoice()) || isBlank(raw.stockCode()) || isBlank(raw.country())) {
                    continue;
                }
                if (recordValidator.validate(TransactionType.CANCELLATION, qty, price).isPresent()) {
                    continue;
                }

                BigDecimal scaledPrice = price.setScale(4, RoundingMode.HALF_UP);
                BigDecimal lineTotal = scaledPrice.multiply(BigDecimal.valueOf(qty)).setScale(4, RoundingMode.HALF_UP);
                toPromote.add(new CuratedRetailTransaction(
                        null,
                        transformRunId,
                        raw.id(),
                        raw.runId(),
                        raw.invoice().trim(),
                        raw.stockCode().trim(),
                        raw.description() != null && !raw.description().isBlank() ? raw.description().trim() : null,
                        qty,
                        ts,
                        scaledPrice,
                        lineTotal,
                        raw.customerId() != null && !raw.customerId().isBlank() ? raw.customerId().trim() : null,
                        raw.country().trim(),
                        TransactionType.CANCELLATION,
                        now
                ));
                quarantineIdsToDelete.add(q.id());
            }

            if (toPromote.isEmpty()) {
                throw new IllegalStateException("No eligible NEGATIVE_SALE_QUANTITY rows passed safe cancellation preconditions.");
            }

            curatedRepository.batchInsert(toPromote, 500);
            quarantinedRepository.deleteByIds(quarantineIdsToDelete);
            return new ExecutionOutcome(
                    toPromote.size(),
                    null,
                    transformRunId,
                    "Reclassified " + toPromote.size() + " negative-quantity row(s) as CANCELLATION."
            );
        });
    }

    private ExecutionOutcome executeDeduplicateBatch(RemediationPlan plan) {
        UUID transformRunId = requireTransformRunId(plan);
        Integer deleted = transactionTemplate.execute(status -> curatedRepository.deleteExactDuplicates(transformRunId));
        long count = deleted != null ? deleted : 0L;
        return new ExecutionOutcome(count, null, transformRunId, "Removed " + count + " exact duplicate curated row(s).");
    }

    private ExecutionOutcome executeNormalizeFields(RemediationPlan plan) {
        UUID transformRunId = requireTransformRunId(plan);
        Integer updated = transactionTemplate.execute(
                status -> curatedRepository.backfillBlankDescriptionsFromStockCode(transformRunId)
        );
        long count = updated != null ? updated : 0L;
        return new ExecutionOutcome(count, null, transformRunId,
                "Backfilled " + count + " blank description(s) from matching stock_code records.");
    }

    private ExecutionOutcome executeQuarantineInvalidRows(RemediationPlan plan) {
        UUID transformRunId = requireTransformRunId(plan);
        return transactionTemplate.execute(status -> {
            List<CuratedRetailTransaction> rows = curatedRepository.findByTransformationRunId(transformRunId, 10_000, 0);
            List<QuarantinedRetailRecord> toQuarantine = new ArrayList<>();
            List<Long> idsToDelete = new ArrayList<>();
            Instant now = Instant.now();

            for (CuratedRetailTransaction tx : rows) {
                var failure = recordValidator.validate(tx.transactionType(), tx.quantity(), tx.unitPrice());
                if (failure.isPresent()) {
                    toQuarantine.add(new QuarantinedRetailRecord(
                            null,
                            transformRunId,
                            tx.rawRecordId(),
                            tx.ingestionRunId(),
                            failure.get().ruleCode(),
                            failure.get().reason(),
                            tx.invoice(),
                            tx.stockCode(),
                            String.valueOf(tx.quantity()),
                            tx.invoiceTimestamp() != null ? tx.invoiceTimestamp().toString() : null,
                            tx.unitPrice().toPlainString(),
                            now
                    ));
                    idsToDelete.add(tx.id());
                }
            }
            if (!toQuarantine.isEmpty()) {
                quarantinedRepository.batchInsert(toQuarantine, 500);
                curatedRepository.deleteByIds(idsToDelete);
            }
            return new ExecutionOutcome(
                    toQuarantine.size(),
                    null,
                    transformRunId,
                    "Quarantined " + toQuarantine.size() + " invalid curated row(s)."
            );
        });
    }

    private ExecutionOutcome executeRetryTransformation(RemediationPlan plan) {
        UUID ingestionRunId = plan.targetIngestionRunId();
        if (ingestionRunId == null) {
            throw new IllegalStateException("RETRY_TRANSFORMATION requires targetIngestionRunId.");
        }
        TransformationRun replayed = transformationService.transformSync(ingestionRunId);
        return new ExecutionOutcome(
                replayed.curatedCount(),
                ingestionRunId,
                replayed.id(),
                "Re-ran transformation run " + replayed.id() + " (status=" + replayed.status() + ")."
        );
    }

    private ExecutionOutcome executeReplayBatch(RemediationPlan plan) {
        UUID ingestionRunId = plan.targetIngestionRunId();
        if (ingestionRunId == null) {
            throw new IllegalStateException("REPLAY_BATCH requires targetIngestionRunId.");
        }
        PipelineRun original = pipelineRunRepository.findById(ingestionRunId)
                .orElseThrow(() -> new IllegalStateException("Original ingestion run not found: " + ingestionRunId));
        Path sourcePath = Path.of(original.sourceFile());
        if (!Files.exists(sourcePath) || !Files.isRegularFile(sourcePath)) {
            throw new IllegalStateException("Source dataset file still missing for replay: " + sourcePath);
        }
        PipelineRun replayedIngestion = ingestionService.ingestSync(sourcePath);
        if (replayedIngestion.status() == PipelineRunStatus.FAILED) {
            throw new IllegalStateException("Replayed ingestion failed: " + replayedIngestion.errorSummary());
        }
        TransformationRun replayedTransform = transformationService.transformSync(replayedIngestion.id());
        return new ExecutionOutcome(
                replayedIngestion.totalRowsPersisted(),
                replayedIngestion.id(),
                replayedTransform.id(),
                "Replayed ingestion " + replayedIngestion.id() + " and transformation " + replayedTransform.id()
        );
    }

    private RemediationExecution recordEscalation(
            RemediationPlan plan,
            Incident incident,
            String reason,
            String beforeJson,
            String executedBy,
            Instant startedAt
    ) {
        Instant finishedAt = Instant.now();
        RemediationExecution exec = new RemediationExecution(
                UUID.randomUUID(),
                plan.id(),
                incident.id(),
                plan.actionType(),
                RemediationExecutionStatus.ESCALATED,
                0L,
                null,
                null,
                beforeJson,
                null,
                false,
                reason,
                executedBy,
                startedAt,
                finishedAt
        );
        executionRepository.insert(exec);
        planRepository.updateApproval(plan.id(), PlanApprovalStatus.REJECTED, plan.approvedBy(), plan.approvedAt(), reason, finishedAt);
        incidentService.addEvent(incident.id(), IncidentEventType.REMEDIATION_EXECUTED, executedBy, "Guardrail blocked execution: " + reason, null);
        incidentService.transitionStatus(incident.id(), IncidentStatus.ESCALATED, AGENT_ACTOR, reason, null, null);
        return exec;
    }

    private String captureBeforeMetrics(RemediationPlan plan) {
        Map<String, Object> metrics = new LinkedHashMap<>();
        if (plan.targetTransformationRunId() != null) {
            UUID trId = plan.targetTransformationRunId();
            metrics.put("curatedCount", curatedRepository.countByTransformationRunId(trId));
            metrics.put("quarantinedCount", quarantinedRepository.countByTransformationRunId(trId));
            metrics.put("exactDuplicateCount", curatedRepository.countExactDuplicates(trId));
            metrics.put("missingDescriptionCount", curatedRepository.countMissingDescription(trId));
        } else if (plan.targetIngestionRunId() != null) {
            metrics.put("rawCount", rawRetailRecordRepository.countByRunId(plan.targetIngestionRunId()));
        }
        return objectMapper.writeValueAsString(metrics);
    }

    private static UUID requireTransformRunId(RemediationPlan plan) {
        if (plan.targetTransformationRunId() == null) {
            throw new IllegalStateException(plan.actionType() + " requires targetTransformationRunId.");
        }
        return plan.targetTransformationRunId();
    }

    private static Integer parseInteger(String s) {
        try {
            return s != null ? Integer.parseInt(s.trim()) : null;
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private static BigDecimal parseDecimal(String s) {
        try {
            return s != null ? new BigDecimal(s.trim()) : null;
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private static Instant parseTimestamp(String s) {
        if (s == null || s.isBlank()) {
            return null;
        }
        String trimmed = s.trim();
        for (DateTimeFormatter fmt : DATE_FORMATS) {
            try {
                return LocalDateTime.parse(trimmed, fmt).toInstant(ZoneOffset.UTC);
            } catch (Exception ignored) {
                // next format
            }
        }
        try {
            return Instant.parse(trimmed);
        } catch (Exception ex) {
            return null;
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private record ExecutionOutcome(
            long rowsAffected,
            UUID resultIngestionRunId,
            UUID resultTransformationRunId,
            String summary
    ) {
    }
}
