package com.rani.ai_agent.agent.remediation;

import java.time.Instant;
import java.util.Optional;

import com.rani.ai_agent.agent.planning.PlanApprovalStatus;
import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanRepository;
import com.rani.ai_agent.agent.verification.VerificationService;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.incident.service.IncidentTransitionedEvent;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Connects the existing human approval API ({@code POST /api/incidents/{id}/transition}) to deterministic
 * plan approval/rejection, remediation execution, and independent verification.
 */
@Component
public class ApprovalWorkflowListener {

    private final RemediationPlanRepository planRepository;
    private final DeduplicationPreviewRepository previewRepository;
    private final RemediationExecutorService executorService;
    private final VerificationService verificationService;
    private final IncidentService incidentService;

    public ApprovalWorkflowListener(
            RemediationPlanRepository planRepository,
            DeduplicationPreviewRepository previewRepository,
            RemediationExecutorService executorService,
            VerificationService verificationService,
            IncidentService incidentService
    ) {
        this.planRepository = planRepository;
        this.previewRepository = previewRepository;
        this.executorService = executorService;
        this.verificationService = verificationService;
        this.incidentService = incidentService;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onIncidentTransitioned(IncidentTransitionedEvent event) {
        if (event.previous().status() != IncidentStatus.PLANNED) {
            return;
        }

        Optional<RemediationPlan> pendingOpt = planRepository.findPendingByIncidentId(event.updated().id());
        if (pendingOpt.isEmpty()) {
            return;
        }

        RemediationPlan pending = pendingOpt.get();
        Instant now = Instant.now();

        if (event.updated().status() == IncidentStatus.REMEDIATING) {
            if (pending.actionType() == RemediationActionType.DEDUPLICATE_BATCH) {
                Optional<DeduplicationPreview> previewOpt = previewRepository.findByPlanId(pending.id());
                if (previewOpt.isEmpty()) {
                    String reason = "DEDUPLICATE_BATCH plan " + pending.id() + " is missing a persisted dry-run preview.";
                    planRepository.updateApproval(pending.id(), PlanApprovalStatus.REJECTED, event.actor(), now, reason, now);
                    incidentService.transitionStatus(event.updated().id(), IncidentStatus.ESCALATED, "AGENT", reason, null, null);
                    return;
                }
                DeduplicationPreview preview = previewOpt.get();
                planRepository.updateApprovalWithPreview(
                        pending.id(),
                        PlanApprovalStatus.APPROVED,
                        event.actor(),
                        now,
                        null,
                        preview.id(),
                        preview.previewVersion(),
                        preview.eligibleFingerprint(),
                        now
                );
            } else {
                planRepository.updateApproval(
                        pending.id(),
                        PlanApprovalStatus.APPROVED,
                        event.actor(),
                        now,
                        null,
                        now
                );
            }
            RemediationExecution execution = executorService.executeApprovedPlan(pending.id(), event.actor());
            Incident latestIncident = incidentService.getIncident(event.updated().id());
            if (latestIncident.status() == IncidentStatus.VERIFYING) {
                RemediationPlan updatedPlan = planRepository.findById(pending.id()).orElse(pending);
                verificationService.verify(latestIncident, updatedPlan, execution);
            }
        } else if (event.updated().status() == IncidentStatus.ESCALATED) {
            String rejectionReason = event.message() != null ? event.message() : "Rejected by operator.";
            planRepository.updateApproval(
                    pending.id(),
                    PlanApprovalStatus.REJECTED,
                    event.actor(),
                    now,
                    rejectionReason,
                    now
            );
        } else if (event.updated().status() == IncidentStatus.RESOLVED) {
            if (pending.actionType() == RemediationActionType.NO_ACTION_REQUIRED) {
                planRepository.updateApproval(
                        pending.id(),
                        PlanApprovalStatus.NO_ACTION_REQUIRED,
                        event.actor(),
                        now,
                        null,
                        now
                );
            } else {
                planRepository.updateApproval(
                        pending.id(),
                        PlanApprovalStatus.REJECTED,
                        event.actor(),
                        now,
                        "Closed manually without executing proposed plan.",
                        now
                );
            }
        }
    }
}
