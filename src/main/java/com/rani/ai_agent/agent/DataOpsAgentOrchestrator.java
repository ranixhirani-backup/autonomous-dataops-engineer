package com.rani.ai_agent.agent;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.AgentInvestigationRepository;
import com.rani.ai_agent.agent.investigation.InvestigationService;
import com.rani.ai_agent.agent.investigation.InvestigationStatus;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanRepository;
import com.rani.ai_agent.agent.planning.RemediationPlanningService;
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

    public DataOpsAgentOrchestrator(
            IncidentService incidentService,
            InvestigationService investigationService,
            RemediationPlanningService planningService,
            AgentInvestigationRepository investigationRepository,
            RemediationPlanRepository planRepository,
            RemediationExecutionRepository executionRepository
    ) {
        this.incidentService = incidentService;
        this.investigationService = investigationService;
        this.planningService = planningService;
        this.investigationRepository = investigationRepository;
        this.planRepository = planRepository;
        this.executionRepository = executionRepository;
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
}
