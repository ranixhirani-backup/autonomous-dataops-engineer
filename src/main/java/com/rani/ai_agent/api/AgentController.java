package com.rani.ai_agent.api;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import com.rani.ai_agent.agent.DataOpsAgentOrchestrator;
import com.rani.ai_agent.agent.DataOpsAgentOrchestrator.AgentRunSummary;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * REST endpoints for triggering autonomous incident investigation/planning and inspecting agent outputs.
 *
 * <p>Human approval and rejection use the existing {@code POST /api/incidents/{incidentId}/transition} endpoint.
 */
@RestController
@RequestMapping("/api/agent")
public class AgentController {

    private final DataOpsAgentOrchestrator orchestrator;

    public AgentController(DataOpsAgentOrchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    @PostMapping("/triage-open")
    public List<AgentRunSummary> triageOpenIncidents(@RequestParam(defaultValue = "10") int limit) {
        return orchestrator.triageOpenIncidents(limit);
    }

    @PostMapping("/incidents/{incidentId}/investigate")
    public AgentRunSummary investigateAndPlan(@PathVariable UUID incidentId) {
        try {
            return orchestrator.investigateAndPlan(incidentId);
        } catch (NoSuchElementException ex) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, ex.getMessage());
        } catch (IllegalStateException ex) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, ex.getMessage());
        }
    }

    @GetMapping("/incidents/{incidentId}")
    public AgentRunSummary getAgentState(@PathVariable UUID incidentId) {
        try {
            return orchestrator.getAgentState(incidentId);
        } catch (NoSuchElementException ex) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, ex.getMessage());
        }
    }
}
