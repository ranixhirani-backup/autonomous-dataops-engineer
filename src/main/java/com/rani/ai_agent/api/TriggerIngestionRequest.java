package com.rani.ai_agent.api;

/**
 * Optional request payload for triggering a dataset ingestion run.
 */
public record TriggerIngestionRequest(String sourcePath) {
}
