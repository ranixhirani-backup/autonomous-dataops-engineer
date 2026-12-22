package com.rani.ai_agent.agent.remediation;

/**
 * Thrown when an approved deduplication preview is stale or underlying curated records have changed.
 */
public class StaleDeduplicationPreviewException extends IllegalStateException {

    public StaleDeduplicationPreviewException(String message) {
        super(message);
    }
}
