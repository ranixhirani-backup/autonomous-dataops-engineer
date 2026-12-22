package com.rani.ai_agent.agent.planning;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.agent.AgentLlmClient;
import com.rani.ai_agent.agent.AgentMode;
import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.InvestigationStatus;
import com.rani.ai_agent.agent.remediation.DeduplicationPreview;
import com.rani.ai_agent.agent.remediation.DeduplicationScope;
import com.rani.ai_agent.agent.remediation.DeduplicationService;
import com.rani.ai_agent.agent.tools.DataOpsInvestigationTools;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/**
 * Generates, validates, and persists typed {@link RemediationPlan} instances and transitions incidents
 * into {@code PLANNED} (awaiting human approval) or {@code ESCALATED}.
 */
@Service
public class RemediationPlanningService {

    private static final Logger log = LoggerFactory.getLogger(RemediationPlanningService.class);
    private static final String AGENT_ACTOR = "AGENT";

    private static final String SYSTEM_PROMPT = """
            You are an autonomous DataOps Engineer proposing a safe remediation plan for an investigated incident.
            Choose ONLY one actionType from:
            QUARANTINE_INVALID_ROWS, DEDUPLICATE_BATCH, NORMALIZE_FIELDS, REPLAY_BATCH,
            RETRY_TRANSFORMATION, MARK_CANCELLATION_TYPE, ESCALATE_TO_HUMAN, NO_ACTION_REQUIRED.
            Only propose DEDUPLICATE_BATCH when crossSheetExactDuplicateCount > 0 (CROSS_SHEET_OVERLAP scope under the 9-attribute key).
            Never include SQL statements, Java code, or shell commands in rationale or parameters.
            When data cannot be safely inferred (e.g. missing prices or missing source files), choose ESCALATE_TO_HUMAN.
            """;

    private final IncidentService incidentService;
    private final RemediationPlanRepository planRepository;
    private final RemediationPlanValidator validator;
    private final TransformationRunRepository transformationRunRepository;
    private final DataOpsInvestigationTools tools;
    private final AgentLlmClient llmClient;
    private final MockRemediationPlanner mockPlanner;
    private final DeduplicationService deduplicationService;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;

    public RemediationPlanningService(
            IncidentService incidentService,
            RemediationPlanRepository planRepository,
            RemediationPlanValidator validator,
            TransformationRunRepository transformationRunRepository,
            DataOpsInvestigationTools tools,
            AgentLlmClient llmClient,
            MockRemediationPlanner mockPlanner,
            DeduplicationService deduplicationService,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper
    ) {
        this.incidentService = incidentService;
        this.planRepository = planRepository;
        this.validator = validator;
        this.transformationRunRepository = transformationRunRepository;
        this.tools = tools;
        this.llmClient = llmClient;
        this.mockPlanner = mockPlanner;
        this.deduplicationService = deduplicationService;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
    }

    public RemediationPlan createPlan(Incident incident, AgentInvestigation investigation) {
        if (incident.status() != IncidentStatus.INVESTIGATING) {
            throw new IllegalStateException(
                    "Incident " + incident.id() + " must be in INVESTIGATING status before planning, was " + incident.status()
            );
        }
        if (investigation.status() != InvestigationStatus.COMPLETED) {
            throw new IllegalStateException("Cannot plan remediation without a COMPLETED investigation.");
        }

        UUID targetIngestionId = incident.ingestionRunId();
        UUID targetTransformId = resolveTransformationRunId(incident);

        ModelPlanDraft draft;
        try {
            if (llmClient.mode() == AgentMode.GEMINI) {
                String prompt = "Incident: " + incident.id()
                        + "\nRoot cause: " + investigation.probableRootCause()
                        + "\nObserved facts: " + investigation.observedFactsJson();
                draft = llmClient.callStructured(SYSTEM_PROMPT, prompt, ModelPlanDraft.class, List.of(tools))
                        .structuredOutput();
            } else {
                draft = mockPlanner.plan(incident, investigation);
            }
            validator.validate(draft, targetIngestionId, targetTransformId);
        } catch (RuntimeException ex) {
            String reason = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            log.warn("Invalid or failed remediation plan for incident {}; falling back to ESCALATE_TO_HUMAN: {}",
                    incident.id(), reason);
            draft = new ModelPlanDraft(
                    RemediationActionType.ESCALATE_TO_HUMAN,
                    "Proposed plan rejected by safety validator (" + reason + "); escalating to human.",
                    Map.of(),
                    0L,
                    RiskLevel.HIGH
            );
        }

        Instant now = Instant.now();
        boolean isDedupPlan = draft.actionType() == RemediationActionType.DEDUPLICATE_BATCH;
        DeduplicationService.CrossSheetComputation dedupComputation = null;
        if (isDedupPlan) {
            dedupComputation = deduplicationService.computeCrossSheetOverlap(targetTransformId);
            if (dedupComputation.deletedIds().isEmpty()) {
                draft = new ModelPlanDraft(
                        RemediationActionType.ESCALATE_TO_HUMAN,
                        "DEDUPLICATE_BATCH skipped because 0 CROSS_SHEET_OVERLAP duplicates exist under the 9-attribute business key.",
                        Map.of("scope", DeduplicationScope.CROSS_SHEET_OVERLAP.name()),
                        0L,
                        RiskLevel.LOW
                );
                isDedupPlan = false;
            }
        }

        boolean escalateImmediate = draft.actionType() == RemediationActionType.ESCALATE_TO_HUMAN;
        PlanApprovalStatus initialApproval = escalateImmediate
                ? PlanApprovalStatus.REJECTED
                : PlanApprovalStatus.PENDING_APPROVAL;

        Map<String, String> planParams = new LinkedHashMap<>();
        if (draft.parameters() != null) {
            planParams.putAll(draft.parameters());
        }
        long estimatedRows = draft.estimatedAffectedRows();
        if (isDedupPlan && dedupComputation != null) {
            estimatedRows = dedupComputation.deletedIds().size();
            planParams.put("scope", DeduplicationScope.CROSS_SHEET_OVERLAP.name());
            planParams.put("businessKey", DeduplicationService.BUSINESS_KEY_DEFINITION);
            planParams.put("eligibleFingerprint", dedupComputation.eligibleFingerprint());
            planParams.put("quantityImpact", dedupComputation.quantityImpact().toPlainString());
            planParams.put("lineTotalImpact", dedupComputation.lineTotalImpact().toPlainString());
            planParams.put("sameSheetPreservedCount", Long.toString(dedupComputation.sameSheetPreservedCount()));
        }

        UUID planId = UUID.randomUUID();
        RemediationPlan initialPlan = new RemediationPlan(
                planId,
                incident.id(),
                investigation.id(),
                draft.actionType(),
                initialApproval,
                targetIngestionId,
                targetTransformId,
                draft.rationale().trim(),
                planParams,
                estimatedRows,
                draft.riskLevel() != null ? draft.riskLevel() : RiskLevel.MEDIUM,
                incident.id() + ":" + investigation.id() + ":" + draft.actionType().name(),
                null,
                null,
                escalateImmediate ? draft.rationale().trim() : null,
                now,
                now
        );

        boolean generatePreview = isDedupPlan && !escalateImmediate;
        DeduplicationPreview preview = transactionTemplate.execute(status -> {
            planRepository.insert(initialPlan);
            if (generatePreview) {
                return deduplicationService.generatePreview(planId, targetTransformId);
            }
            return null;
        });

        Map<String, Object> eventMetadata = new LinkedHashMap<>();
        eventMetadata.put("planId", initialPlan.id().toString());
        eventMetadata.put("actionType", initialPlan.actionType().name());
        eventMetadata.put("approvalStatus", initialPlan.approvalStatus().name());
        eventMetadata.put("riskLevel", initialPlan.riskLevel().name());
        eventMetadata.put("estimatedAffectedRows", initialPlan.estimatedAffectedRows());
        if (preview != null) {
            eventMetadata.put("scope", preview.scope().name());
            eventMetadata.put("previewId", preview.id().toString());
            eventMetadata.put("previewVersion", preview.previewVersion());
            eventMetadata.put("eligibleFingerprint", preview.eligibleFingerprint());
            eventMetadata.put("quantityImpact", preview.quantityImpact().toPlainString());
            eventMetadata.put("lineTotalImpact", preview.lineTotalImpact().toPlainString());
        }
        String metadataJson = objectMapper.writeValueAsString(eventMetadata);
        incidentService.addEvent(
                incident.id(),
                IncidentEventType.PLAN_PROPOSED,
                AGENT_ACTOR,
                "Proposed " + initialPlan.actionType() + " (risk=" + initialPlan.riskLevel() + "): " + initialPlan.rationale(),
                metadataJson
        );

        if (escalateImmediate) {
            incidentService.transitionStatus(
                    incident.id(),
                    IncidentStatus.ESCALATED,
                    AGENT_ACTOR,
                    "Escalated to human: " + initialPlan.rationale(),
                    investigation.probableRootCause(),
                    null
            );
        } else {
            incidentService.transitionStatus(
                    incident.id(),
                    IncidentStatus.PLANNED,
                    AGENT_ACTOR,
                    "Remediation plan awaiting human approval via POST /api/incidents/" + incident.id() + "/transition.",
                    investigation.probableRootCause(),
                    null
            );
        }

        return initialPlan;
    }

    private UUID resolveTransformationRunId(Incident incident) {
        if (incident.transformationRunId() != null) {
            return incident.transformationRunId();
        }
        if (incident.ingestionRunId() != null) {
            List<TransformationRun> runs = transformationRunRepository.findByIngestionRunId(incident.ingestionRunId());
            if (!runs.isEmpty()) {
                return runs.get(0).id();
            }
        }
        return null;
    }
}
