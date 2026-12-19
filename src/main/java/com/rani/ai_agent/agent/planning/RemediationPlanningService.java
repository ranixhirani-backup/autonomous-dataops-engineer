package com.rani.ai_agent.agent.planning;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.agent.AgentLlmClient;
import com.rani.ai_agent.agent.AgentMode;
import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.InvestigationStatus;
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
    private final ObjectMapper objectMapper;

    public RemediationPlanningService(
            IncidentService incidentService,
            RemediationPlanRepository planRepository,
            RemediationPlanValidator validator,
            TransformationRunRepository transformationRunRepository,
            DataOpsInvestigationTools tools,
            AgentLlmClient llmClient,
            MockRemediationPlanner mockPlanner,
            ObjectMapper objectMapper
    ) {
        this.incidentService = incidentService;
        this.planRepository = planRepository;
        this.validator = validator;
        this.transformationRunRepository = transformationRunRepository;
        this.tools = tools;
        this.llmClient = llmClient;
        this.mockPlanner = mockPlanner;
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
        boolean escalateImmediate = draft.actionType() == RemediationActionType.ESCALATE_TO_HUMAN;
        PlanApprovalStatus initialApproval = escalateImmediate
                ? PlanApprovalStatus.REJECTED
                : PlanApprovalStatus.PENDING_APPROVAL;

        RemediationPlan plan = new RemediationPlan(
                UUID.randomUUID(),
                incident.id(),
                investigation.id(),
                draft.actionType(),
                initialApproval,
                targetIngestionId,
                targetTransformId,
                draft.rationale().trim(),
                draft.parameters() != null ? draft.parameters() : Map.of(),
                draft.estimatedAffectedRows(),
                draft.riskLevel() != null ? draft.riskLevel() : RiskLevel.MEDIUM,
                incident.id() + ":" + investigation.id() + ":" + draft.actionType().name(),
                null,
                null,
                escalateImmediate ? draft.rationale().trim() : null,
                now,
                now
        );
        planRepository.insert(plan);

        String metadataJson = objectMapper.writeValueAsString(Map.of(
                "planId", plan.id().toString(),
                "actionType", plan.actionType().name(),
                "approvalStatus", plan.approvalStatus().name(),
                "riskLevel", plan.riskLevel().name(),
                "estimatedAffectedRows", plan.estimatedAffectedRows()
        ));
        incidentService.addEvent(
                incident.id(),
                IncidentEventType.PLAN_PROPOSED,
                AGENT_ACTOR,
                "Proposed " + plan.actionType() + " (risk=" + plan.riskLevel() + "): " + plan.rationale(),
                metadataJson
        );

        if (escalateImmediate) {
            incidentService.transitionStatus(
                    incident.id(),
                    IncidentStatus.ESCALATED,
                    AGENT_ACTOR,
                    "Escalated to human: " + plan.rationale(),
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

        return plan;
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
