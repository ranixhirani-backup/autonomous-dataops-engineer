CREATE TABLE agent_investigation (
    id UUID PRIMARY KEY,
    incident_id UUID NOT NULL REFERENCES incident (id),
    mode VARCHAR(16) NOT NULL,
    model_name VARCHAR(128),
    status VARCHAR(32) NOT NULL,
    observed_facts_json TEXT NOT NULL,
    probable_root_cause TEXT NOT NULL,
    confidence VARCHAR(16) NOT NULL,
    supporting_evidence_json TEXT NOT NULL,
    affected_scope TEXT,
    potential_impact TEXT,
    alternative_explanations_json TEXT,
    recommended_next_steps_json TEXT,
    raw_model_response TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_agent_investigation_incident ON agent_investigation (incident_id, created_at DESC);

CREATE TABLE remediation_plan (
    id UUID PRIMARY KEY,
    incident_id UUID NOT NULL REFERENCES incident (id),
    investigation_id UUID NOT NULL REFERENCES agent_investigation (id),
    action_type VARCHAR(64) NOT NULL,
    approval_status VARCHAR(32) NOT NULL,
    target_ingestion_run_id UUID REFERENCES pipeline_run (id),
    target_transformation_run_id UUID REFERENCES transformation_run (id),
    rationale TEXT NOT NULL,
    parameters_json TEXT,
    estimated_affected_rows BIGINT NOT NULL DEFAULT 0,
    risk_level VARCHAR(16) NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    approved_by VARCHAR(64),
    approved_at TIMESTAMP WITH TIME ZONE,
    rejection_reason TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_remediation_plan_incident ON remediation_plan (incident_id, created_at DESC);
CREATE INDEX idx_remediation_plan_status ON remediation_plan (approval_status);

CREATE TABLE remediation_execution (
    id UUID PRIMARY KEY,
    plan_id UUID NOT NULL UNIQUE REFERENCES remediation_plan (id),
    incident_id UUID NOT NULL REFERENCES incident (id),
    action_type VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    rows_affected BIGINT NOT NULL DEFAULT 0,
    result_ingestion_run_id UUID REFERENCES pipeline_run (id),
    result_transformation_run_id UUID REFERENCES transformation_run (id),
    before_metrics_json TEXT,
    after_metrics_json TEXT,
    verification_passed BOOLEAN,
    verification_summary TEXT,
    executed_by VARCHAR(64) NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL,
    finished_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_remediation_execution_incident ON remediation_execution (incident_id, started_at DESC);
