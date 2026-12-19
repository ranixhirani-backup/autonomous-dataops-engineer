package com.rani.ai_agent.incident.service;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEvent;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.repository.IncidentEventRepository;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Manages incident creation, state transitions, and append-only audit timelines.
 */
@Service
public class IncidentService {

    private final IncidentRepository incidentRepository;
    private final IncidentEventRepository eventRepository;
    private final ApplicationEventPublisher eventPublisher;

    public IncidentService(
            IncidentRepository incidentRepository,
            IncidentEventRepository eventRepository
    ) {
        this(incidentRepository, eventRepository, null);
    }

    @Autowired
    public IncidentService(
            IncidentRepository incidentRepository,
            IncidentEventRepository eventRepository,
            ApplicationEventPublisher eventPublisher
    ) {
        this.incidentRepository = incidentRepository;
        this.eventRepository = eventRepository;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    public Incident openIncident(
            IncidentType incidentType,
            IncidentSeverity severity,
            UUID ingestionRunId,
            UUID transformationRunId,
            String checkName,
            String title,
            String summary,
            String actor,
            String metadataJson
    ) {
        Instant now = Instant.now();
        UUID incidentId = UUID.randomUUID();
        Incident incident = new Incident(
                incidentId,
                incidentType,
                severity,
                IncidentStatus.OPEN,
                ingestionRunId,
                transformationRunId,
                checkName,
                title,
                summary,
                null,
                null,
                now,
                now,
                null
        );
        incidentRepository.insert(incident);

        eventRepository.insert(new IncidentEvent(
                null,
                incidentId,
                IncidentEventType.DETECTED,
                normalizeActor(actor),
                null,
                IncidentStatus.OPEN,
                summary,
                metadataJson,
                now
        ));

        return incident;
    }

    @Transactional
    public Incident transitionStatus(
            UUID incidentId,
            IncidentStatus targetStatus,
            String actor,
            String message,
            String rootCause,
            String resolutionNotes
    ) {
        Incident current = getIncident(incidentId);
        if (!current.status().canTransitionTo(targetStatus)) {
            throw new IllegalStateException(
                    "Invalid incident status transition from " + current.status() + " to " + targetStatus
                            + " (allowed: " + current.status().allowedTransitions() + ")"
            );
        }

        Instant now = Instant.now();
        Instant resolvedAt = targetStatus == IncidentStatus.RESOLVED ? now : current.resolvedAt();
        String updatedRootCause = rootCause != null ? rootCause : current.rootCause();
        String updatedResolutionNotes = resolutionNotes != null ? resolutionNotes : current.resolutionNotes();

        incidentRepository.updateLifecycle(
                incidentId,
                targetStatus,
                updatedRootCause,
                updatedResolutionNotes,
                now,
                resolvedAt
        );

        IncidentEventType eventType = switch (targetStatus) {
            case RESOLVED -> IncidentEventType.RESOLVED;
            case ESCALATED -> IncidentEventType.ESCALATED;
            default -> IncidentEventType.STATUS_CHANGED;
        };
        String eventMessage = (message != null && !message.isBlank())
                ? message
                : "Status changed from " + current.status() + " to " + targetStatus;

        eventRepository.insert(new IncidentEvent(
                null,
                incidentId,
                eventType,
                normalizeActor(actor),
                current.status(),
                targetStatus,
                eventMessage,
                null,
                now
        ));

        Incident updated = new Incident(
                current.id(),
                current.incidentType(),
                current.severity(),
                targetStatus,
                current.ingestionRunId(),
                current.transformationRunId(),
                current.checkName(),
                current.title(),
                current.summary(),
                updatedRootCause,
                updatedResolutionNotes,
                current.detectedAt(),
                now,
                resolvedAt
        );
        if (eventPublisher != null) {
            eventPublisher.publishEvent(new IncidentTransitionedEvent(current, updated, normalizeActor(actor), eventMessage));
        }
        return updated;
    }

    @Transactional
    public IncidentEvent addEvent(
            UUID incidentId,
            IncidentEventType eventType,
            String actor,
            String message,
            String metadataJson
    ) {
        Incident current = getIncident(incidentId);
        return eventRepository.insert(new IncidentEvent(
                null,
                current.id(),
                eventType,
                normalizeActor(actor),
                current.status(),
                current.status(),
                message,
                metadataJson,
                Instant.now()
        ));
    }

    public Incident getIncident(UUID incidentId) {
        return incidentRepository.findById(incidentId)
                .orElseThrow(() -> new NoSuchElementException("Incident not found: " + incidentId));
    }

    public List<Incident> listIncidents(IncidentStatus status, IncidentSeverity severity, int limit) {
        int clampedLimit = Math.clamp(limit, 1, 200);
        return incidentRepository.findFiltered(status, severity, clampedLimit);
    }

    public List<IncidentEvent> getTimeline(UUID incidentId) {
        getIncident(incidentId);
        return eventRepository.findByIncidentId(incidentId);
    }

    private static String normalizeActor(String actor) {
        return (actor == null || actor.isBlank()) ? "SYSTEM" : actor.trim();
    }
}
