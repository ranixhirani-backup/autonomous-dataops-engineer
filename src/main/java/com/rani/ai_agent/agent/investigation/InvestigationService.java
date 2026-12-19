package com.rani.ai_agent.agent.investigation;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.agent.AgentLlmClient;
import com.rani.ai_agent.agent.AgentMode;
import com.rani.ai_agent.agent.AgentModelException;
import com.rani.ai_agent.agent.tools.DataOpsInvestigationTools;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.service.IncidentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

/**
 * Investigates incidents by collecting deterministic PostgreSQL evidence, invoking Gemini (with read-only
 * {@code @Tool}s) or deterministic mock analysis, validating findings, and updating incident history.
 */
@Service
public class InvestigationService {

    private static final Logger log = LoggerFactory.getLogger(InvestigationService.class);
    private static final String AGENT_ACTOR = "AGENT";

    private static final String SYSTEM_PROMPT = """
            You are an autonomous DataOps Engineer investigating a retail pipeline incident.
            Use the provided read-only investigation tools to verify facts before forming conclusions.
            Correlate evidence across ingestion runs, raw records, transformation runs, quality checks,
            quarantined rows, curated stats, and historical incidents.
            Be concise, cite specific observed counts and rule codes in supportingEvidence,
            and never fabricate metrics you did not observe.
            """;

    private final IncidentService incidentService;
    private final DataOpsInvestigationTools tools;
    private final AgentInvestigationRepository investigationRepository;
    private final AgentLlmClient llmClient;
    private final MockInvestigationAnalyzer mockAnalyzer;
    private final ObjectMapper objectMapper;

    public InvestigationService(
            IncidentService incidentService,
            DataOpsInvestigationTools tools,
            AgentInvestigationRepository investigationRepository,
            AgentLlmClient llmClient,
            MockInvestigationAnalyzer mockAnalyzer,
            ObjectMapper objectMapper
    ) {
        this.incidentService = incidentService;
        this.tools = tools;
        this.investigationRepository = investigationRepository;
        this.llmClient = llmClient;
        this.mockAnalyzer = mockAnalyzer;
        this.objectMapper = objectMapper;
    }

    public AgentInvestigation investigate(UUID incidentId) {
        Incident incident = incidentService.getIncident(incidentId);
        if (incident.status() == IncidentStatus.OPEN || incident.status() == IncidentStatus.ESCALATED) {
            incident = incidentService.transitionStatus(
                    incidentId,
                    IncidentStatus.INVESTIGATING,
                    AGENT_ACTOR,
                    "Agent started automated root-cause investigation.",
                    null,
                    null
            );
        } else if (incident.status() != IncidentStatus.INVESTIGATING) {
            throw new IllegalStateException(
                    "Incident " + incidentId + " cannot be investigated in status " + incident.status()
            );
        }

        ObservedEvidence evidence = gatherEvidence(incident);
        String factsJson = objectMapper.writeValueAsString(evidence.toFactsMap());

        if (!evidence.hasSufficientEvidence()) {
            AgentInvestigation insufficient = persistAndRecord(
                    incidentId,
                    llmClient.mode(),
                    llmClient.modelName(),
                    InvestigationStatus.INSUFFICIENT_EVIDENCE,
                    factsJson,
                    "Insufficient pipeline or run telemetry to determine root cause automatically.",
                    ConfidenceLevel.LOW,
                    List.of("Incident has no linked ingestion_run_id or transformation_run_id telemetry."),
                    "Unknown scope",
                    "Cannot safely plan automated remediation without verifiable run metrics.",
                    List.of("Manual incident opened without pipeline run reference."),
                    List.of("Link affected run ID or inspect manually before remediation."),
                    null
            );
            incidentService.transitionStatus(
                    incidentId,
                    IncidentStatus.ESCALATED,
                    AGENT_ACTOR,
                    "Escalated due to insufficient pipeline evidence.",
                    insufficient.probableRootCause(),
                    null
            );
            return insufficient;
        }

        try {
            AgentMode mode = llmClient.mode();
            String modelName = llmClient.modelName();
            ModelInvestigationDraft draft;
            String rawResponse = null;

            if (mode == AgentMode.GEMINI) {
                String userPrompt = "Investigate incident " + incidentId + ".\n\nObserved facts:\n" + factsJson;
                AgentLlmClient.ModelCallResult<ModelInvestigationDraft> result = llmClient.callStructured(
                        SYSTEM_PROMPT,
                        userPrompt,
                        ModelInvestigationDraft.class,
                        List.of(tools)
                );
                draft = validateDraft(result.structuredOutput());
                rawResponse = result.rawText();
            } else {
                draft = validateDraft(mockAnalyzer.analyze(evidence));
            }

            return persistAndRecord(
                    incidentId,
                    mode,
                    modelName,
                    InvestigationStatus.COMPLETED,
                    factsJson,
                    draft.probableRootCause(),
                    draft.confidence(),
                    draft.supportingEvidence(),
                    draft.affectedScope(),
                    draft.potentialImpact(),
                    draft.alternativeExplanations(),
                    draft.recommendedNextSteps(),
                    rawResponse
            );
        } catch (RuntimeException ex) {
            String errMsg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            log.error("Investigation failed for incident {}: {}", incidentId, errMsg, ex);
            AgentInvestigation failed = persistAndRecord(
                    incidentId,
                    llmClient.mode(),
                    llmClient.modelName(),
                    InvestigationStatus.FAILED,
                    factsJson,
                    "Investigation model call failed: " + errMsg,
                    ConfidenceLevel.LOW,
                    List.of("Model invocation error prevented root-cause synthesis."),
                    "Incident " + incidentId,
                    "Requires manual review or retry once LLM service recovers.",
                    List.of(),
                    List.of("Retry investigation or inspect observedFactsJson directly."),
                    null
            );
            incidentService.transitionStatus(
                    incidentId,
                    IncidentStatus.ESCALATED,
                    AGENT_ACTOR,
                    "Investigation failed (" + errMsg + "); escalated to human.",
                    failed.probableRootCause(),
                    null
            );
            return failed;
        }
    }

    private ObservedEvidence gatherEvidence(Incident incident) {
        UUID ingestionRunId = incident.ingestionRunId();
        UUID transformationRunId = incident.transformationRunId();

        Map<String, Object> ingestionSummary = ingestionRunId != null
                ? tools.getIngestionRunSummary(ingestionRunId.toString())
                : null;
        Map<String, Object> rawStats = ingestionRunId != null
                ? tools.getRawDatasetStats(ingestionRunId.toString())
                : null;

        if (transformationRunId == null && ingestionRunId != null) {
            List<Map<String, Object>> runs = tools.getTransformationRunsForIngestion(ingestionRunId.toString());
            if (!runs.isEmpty() && runs.get(0).get("id") != null) {
                transformationRunId = UUID.fromString(runs.get(0).get("id").toString());
            }
        }

        Map<String, Object> transformSummary = transformationRunId != null
                ? tools.getTransformationRunSummary(transformationRunId.toString())
                : null;
        List<Map<String, Object>> qualityChecks = transformationRunId != null
                ? tools.getQualityCheckResults(transformationRunId.toString())
                : List.of();
        Map<String, Object> quarantinedSummary = transformationRunId != null
                ? tools.getQuarantinedSummaryAndSamples(transformationRunId.toString())
                : null;
        Map<String, Object> curatedStats = transformationRunId != null
                ? tools.getCuratedTransactionStats(transformationRunId.toString())
                : null;
        List<Map<String, Object>> historical = tools.findHistoricalSimilarIncidents(incident.id().toString());

        return new ObservedEvidence(
                incident,
                ingestionRunId,
                transformationRunId,
                ingestionSummary,
                rawStats,
                transformSummary,
                qualityChecks,
                quarantinedSummary,
                curatedStats,
                historical
        );
    }

    private static ModelInvestigationDraft validateDraft(ModelInvestigationDraft draft) {
        if (draft == null || draft.probableRootCause() == null || draft.probableRootCause().isBlank()) {
            throw new AgentModelException("Investigation output missing probableRootCause.", false);
        }
        ConfidenceLevel confidence = draft.confidence() != null ? draft.confidence() : ConfidenceLevel.MEDIUM;
        List<String> evidence = draft.supportingEvidence() != null ? draft.supportingEvidence() : List.of();
        List<String> alternatives = draft.alternativeExplanations() != null ? draft.alternativeExplanations() : List.of();
        List<String> nextSteps = draft.recommendedNextSteps() != null ? draft.recommendedNextSteps() : List.of();
        return new ModelInvestigationDraft(
                draft.probableRootCause().trim(),
                confidence,
                evidence,
                draft.affectedScope(),
                draft.potentialImpact(),
                alternatives,
                nextSteps
        );
    }

    private AgentInvestigation persistAndRecord(
            UUID incidentId,
            AgentMode mode,
            String modelName,
            InvestigationStatus status,
            String observedFactsJson,
            String probableRootCause,
            ConfidenceLevel confidence,
            List<String> supportingEvidence,
            String affectedScope,
            String potentialImpact,
            List<String> alternativeExplanations,
            List<String> recommendedNextSteps,
            String rawModelResponse
    ) {
        AgentInvestigation investigation = new AgentInvestigation(
                UUID.randomUUID(),
                incidentId,
                mode,
                modelName,
                status,
                observedFactsJson,
                probableRootCause,
                confidence,
                supportingEvidence,
                affectedScope,
                potentialImpact,
                alternativeExplanations,
                recommendedNextSteps,
                rawModelResponse,
                Instant.now()
        );
        investigationRepository.insert(investigation);

        String metadataJson = objectMapper.writeValueAsString(Map.of(
                "investigationId", investigation.id().toString(),
                "mode", mode.name(),
                "status", status.name(),
                "confidence", confidence.name(),
                "probableRootCause", probableRootCause,
                "supportingEvidence", supportingEvidence
        ));
        incidentService.addEvent(
                incidentId,
                IncidentEventType.INVESTIGATION_NOTE,
                AGENT_ACTOR,
                "[" + status + " | confidence=" + confidence + "] " + probableRootCause,
                metadataJson
        );
        return investigation;
    }
}
