package com.rani.ai_agent.pipeline.validation;

/**
 * Deterministic record-level validation failure reason.
 */
public record ValidationFailure(String ruleCode, String reason) {
}
