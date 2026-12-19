package com.rani.ai_agent.incident.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IncidentStatusTest {

    @Test
    void allowsHappyPathAutonomousLifecycle() {
        assertThat(IncidentStatus.OPEN.canTransitionTo(IncidentStatus.INVESTIGATING)).isTrue();
        assertThat(IncidentStatus.INVESTIGATING.canTransitionTo(IncidentStatus.PLANNED)).isTrue();
        assertThat(IncidentStatus.PLANNED.canTransitionTo(IncidentStatus.REMEDIATING)).isTrue();
        assertThat(IncidentStatus.REMEDIATING.canTransitionTo(IncidentStatus.VERIFYING)).isTrue();
        assertThat(IncidentStatus.VERIFYING.canTransitionTo(IncidentStatus.RESOLVED)).isTrue();
    }

    @Test
    void allowsEscalationAndReInvestigationFromVerification() {
        assertThat(IncidentStatus.INVESTIGATING.canTransitionTo(IncidentStatus.ESCALATED)).isTrue();
        assertThat(IncidentStatus.VERIFYING.canTransitionTo(IncidentStatus.INVESTIGATING)).isTrue();
        assertThat(IncidentStatus.ESCALATED.canTransitionTo(IncidentStatus.INVESTIGATING)).isTrue();
        assertThat(IncidentStatus.ESCALATED.canTransitionTo(IncidentStatus.RESOLVED)).isTrue();
    }

    @Test
    void rejectsIllegalAndTerminalTransitions() {
        assertThat(IncidentStatus.OPEN.canTransitionTo(IncidentStatus.REMEDIATING)).isFalse();
        assertThat(IncidentStatus.OPEN.canTransitionTo(IncidentStatus.VERIFYING)).isFalse();
        assertThat(IncidentStatus.RESOLVED.canTransitionTo(IncidentStatus.OPEN)).isFalse();
        assertThat(IncidentStatus.RESOLVED.canTransitionTo(IncidentStatus.INVESTIGATING)).isFalse();
        assertThat(IncidentStatus.OPEN.canTransitionTo(null)).isFalse();
    }
}
