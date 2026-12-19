package com.rani.ai_agent.pipeline.ingestion;

/**
 * Thrown when an ingestion run fails due to missing files, missing worksheets, or unrecoverable read/persistence errors.
 */
public class IngestionException extends RuntimeException {

    public IngestionException(String message) {
        super(message);
    }

    public IngestionException(String message, Throwable cause) {
        super(message, cause);
    }
}
