package com.rani.ai_agent.agent;

/**
 * Thrown when the AI model client fails due to API errors, timeouts, rate limits, or malformed structured output.
 */
public class AgentModelException extends RuntimeException {

    private final boolean retryable;

    public AgentModelException(String message, boolean retryable) {
        super(message);
        this.retryable = retryable;
    }

    public AgentModelException(String message, Throwable cause, boolean retryable) {
        super(message, cause);
        this.retryable = retryable;
    }

    public boolean isRetryable() {
        return retryable;
    }
}
