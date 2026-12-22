package com.rani.ai_agent.agent;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.AgentInvestigationRepository;
import com.rani.ai_agent.agent.investigation.InvestigationService;
import com.rani.ai_agent.agent.investigation.InvestigationStatus;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanRepository;
import com.rani.ai_agent.agent.planning.RemediationPlanningService;
import com.rani.ai_agent.agent.remediation.DeduplicatedAuditRecord;
import com.rani.ai_agent.agent.remediation.DeduplicatedAuditRepository;
import com.rani.ai_agent.agent.remediation.DeduplicationPreview;
import com.rani.ai_agent.agent.remediation.DeduplicationPreviewRepository;
import com.rani.ai_agent.agent.remediation.DeduplicationService;
import com.rani.ai_agent.agent.remediation.RemediationExecution;
import com.rani.ai_agent.agent.remediation.RemediationExecutionRepository;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.service.IncidentService;
import org.springframework.stereotype.Service;

/**
 * Coordinates the autonomous DataOps workflow:
 * OPEN -> INVESTIGATION -> ROOT-CAUSE ANALYSIS -> TYPED PLAN (PLANNED / awaiting human approval),
 * with execution and verification driven through the existing incident approval transition.
 */
@Service
public class DataOpsAgentOrchestrator {

    private final IncidentService incidentService;
    private final InvestigationService investigationService;
    private final RemediationPlanningService planningService;
    private final AgentInvestigationRepository investigationRepository;
    private final RemediationPlanRepository planRepository;
    private final RemediationExecutionRepository executionRepository;
    private final DeduplicationPreviewRepository previewRepository;
    private final DeduplicatedAuditRepository auditRepository;
    private final DeduplicationService deduplicationService;

    public DataOpsAgentOrchestrator(
            IncidentService incidentService,
            InvestigationService investigationService,
            RemediationPlanningService planningService,
            AgentInvestigationRepository investigationRepository,
            RemediationPlanRepository planRepository,
            RemediationExecutionRepository executionRepository,
            DeduplicationPreviewRepository previewRepository,
            DeduplicatedAuditRepository auditRepository,
            DeduplicationService deduplicationService
    ) {
        this.incidentService = incidentService;
        this.investigationService = investigationService;
        this.planningService = planningService;
        this.investigationRepository = investigationRepository;
        this.planRepository = planRepository;
        this.executionRepository = executionRepository;
        this.previewRepository = previewRepository;
        this.auditRepository = auditRepository;
        this.deduplicationService = deduplicationService;
    }

    public record AgentRunSummary(
            Incident incident,
            AgentInvestigation investigation,
            RemediationPlan plan,
            List<RemediationExecution> executions
    ) {
    }

    public List<AgentRunSummary> triageOpenIncidents(int limit) {
        int clamped = Math.clamp(limit, 1, 50);
        List<Incident> openIncidents = incidentService.listIncidents(IncidentStatus.OPEN, null, clamped);
        List<AgentRunSummary> summaries = new ArrayList<>(openIncidents.size());
        for (Incident open : openIncidents) {
            summaries.add(investigateAndPlan(open.id()));
        }
        return summaries;
    }

    public AgentRunSummary investigateAndPlan(UUID incidentId) {
        AgentInvestigation investigation = investigationService.investigate(incidentId);
        Incident current = incidentService.getIncident(incidentId);

        RemediationPlan plan = null;
        if (investigation.status() == InvestigationStatus.COMPLETED
                && current.status() == IncidentStatus.INVESTIGATING) {
            plan = planningService.createPlan(current, investigation);
            current = incidentService.getIncident(incidentId);
        }

        List<RemediationExecution> executions = executionRepository.findByIncidentId(incidentId);
        return new AgentRunSummary(current, investigation, plan, executions);
    }

    public AgentRunSummary getAgentState(UUID incidentId) {
        Incident incident = incidentService.getIncident(incidentId);
        AgentInvestigation investigation = investigationRepository.findLatestByIncidentId(incidentId).orElse(null);
        RemediationPlan plan = planRepository.findLatestByIncidentId(incidentId).orElse(null);
        List<RemediationExecution> executions = executionRepository.findByIncidentId(incidentId);
        return new AgentRunSummary(incident, investigation, plan, executions);
    }

    public DeduplicationPreview getDeduplicationPreview(UUID planId) {
        return previewRepository.findByPlanId(planId)
                .orElseThrow(() -> new NoSuchElementException("Deduplication preview not found for plan: " + planId));
    }

    public DeduplicationPreview refreshDeduplicationPreview(UUID planId) {
        return deduplicationService.refreshPreview(planId);
    }

    public List<DeduplicatedAuditRecord> getDeduplicationAudits(UUID planId) {
        if (planRepository.findById(planId).isEmpty()) {
            throw new NoSuchElementException("Remediation plan not found: " + planId);
        }
        return auditRepository.findByPlanId(planId);
    }
}
