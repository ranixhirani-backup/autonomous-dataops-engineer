package com.rani.ai_agent.api;

import java.net.URI;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanRepository;
import com.rani.ai_agent.agent.remediation.DeduplicationPreview;
import com.rani.ai_agent.agent.remediation.DeduplicationPreviewRepository;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEvent;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.service.IncidentService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * REST endpoints to inspect incident history, manage lifecycle transitions, and append timeline events.
 */
@RestController
@RequestMapping("/api/incidents")
public class IncidentController {

    private final IncidentService incidentService;
    private final RemediationPlanRepository planRepository;
    private final DeduplicationPreviewRepository previewRepository;

    public IncidentController(
            IncidentService incidentService,
            RemediationPlanRepository planRepository,
            DeduplicationPreviewRepository previewRepository
    ) {
        this.incidentService = incidentService;
        this.planRepository = planRepository;
        this.previewRepository = previewRepository;
    }

    @GetMapping
    public List<IncidentResponse> listIncidents(
            @RequestParam(required = false) IncidentStatus status,
            @RequestParam(required = false) IncidentSeverity severity,
            @RequestParam(defaultValue = "50") int limit
    ) {
        return incidentService.listIncidents(status, severity, limit).stream()
                .map(IncidentResponse::from)
                .toList();
    }

    @GetMapping("/{incidentId}")
    public IncidentResponse getIncident(@PathVariable UUID incidentId) {
        try {
            return IncidentResponse.from(incidentService.getIncident(incidentId));
        } catch (NoSuchElementException ex) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, ex.getMessage());
        }
    }

    @GetMapping("/{incidentId}/events")
    public List<IncidentEventResponse> getIncidentTimeline(@PathVariable UUID incidentId) {
        try {
            return incidentService.getTimeline(incidentId).stream()
                    .map(IncidentEventResponse::from)
                    .toList();
        } catch (NoSuchElementException ex) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, ex.getMessage());
        }
    }

    @PostMapping
    public ResponseEntity<IncidentResponse> createIncident(@RequestBody CreateIncidentRequest request) {
        if (request == null || isBlank(request.title()) || isBlank(request.summary())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "title and summary are required.");
        }
        IncidentType type = request.incidentType() != null ? request.incidentType() : IncidentType.MANUAL;
        IncidentSeverity severity = request.severity() != null ? request.severity() : IncidentSeverity.MEDIUM;
        String actor = !isBlank(request.actor()) ? request.actor() : "OPERATOR";

        Incident created = incidentService.openIncident(
                type,
                severity,
                request.ingestionRunId(),
                request.transformationRunId(),
                request.checkName(),
                request.title().trim(),
                request.summary().trim(),
                actor,
                null
        );
        URI location = URI.create("/api/incidents/" + created.id());
        return ResponseEntity.created(location).body(IncidentResponse.from(created));
    }

    @PostMapping("/{incidentId}/transition")
    public IncidentResponse transitionIncident(
            @PathVariable UUID incidentId,
            @RequestBody TransitionIncidentRequest request
    ) {
        if (request == null || request.targetStatus() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "targetStatus is required.");
        }
        try {
            if (request.targetStatus() == IncidentStatus.REMEDIATING) {
                validatePreviewBindingOnApproval(incidentId, request);
            }
            Incident updated = incidentService.transitionStatus(
                    incidentId,
                    request.targetStatus(),
                    !isBlank(request.actor()) ? request.actor() : "OPERATOR",
                    request.message(),
                    request.rootCause(),
                    request.resolutionNotes()
            );
            return IncidentResponse.from(updated);
        } catch (NoSuchElementException ex) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, ex.getMessage());
        } catch (IllegalStateException ex) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, ex.getMessage());
        }
    }

    private void validatePreviewBindingOnApproval(UUID incidentId, TransitionIncidentRequest request) {
        RemediationPlan pending = planRepository.findPendingByIncidentId(incidentId).orElse(null);
        if (pending == null || pending.actionType() != RemediationActionType.DEDUPLICATE_BATCH) {
            return;
        }
        DeduplicationPreview preview = previewRepository.findByPlanId(pending.id())
                .orElseThrow(() -> new IllegalStateException(
                        "Cannot approve DEDUPLICATE_BATCH plan " + pending.id() + " without a persisted dry-run preview."
                ));
        if (request.previewId() != null && !request.previewId().equals(preview.id())) {
            throw new IllegalStateException(
                    "Stale or mismatched previewId for plan " + pending.id()
                            + " (submitted=" + request.previewId() + ", current=" + preview.id() + ")."
            );
        }
        if (request.previewVersion() != null && !request.previewVersion().equals(preview.previewVersion())) {
            throw new IllegalStateException(
                    "Stale previewVersion for plan " + pending.id()
                            + " (submitted=" + request.previewVersion() + ", current=" + preview.previewVersion() + ")."
            );
        }
    }

    @PostMapping("/{incidentId}/events")
    public ResponseEntity<IncidentEventResponse> addIncidentEvent(
            @PathVariable UUID incidentId,
            @RequestBody AddIncidentEventRequest request
    ) {
        if (request == null || isBlank(request.message())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "message is required.");
        }
        IncidentEventType eventType = request.eventType() != null ? request.eventType() : IncidentEventType.COMMENT;
        String actor = !isBlank(request.actor()) ? request.actor() : "OPERATOR";
        try {
            IncidentEvent created = incidentService.addEvent(
                    incidentId,
                    eventType,
                    actor,
                    request.message().trim(),
                    request.metadataJson()
            );
            return ResponseEntity.status(HttpStatus.CREATED).body(IncidentEventResponse.from(created));
        } catch (NoSuchElementException ex) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, ex.getMessage());
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
