package com.rani.ai_agent.agent;

import java.util.List;

/**
 * Abstraction over Spring AI Gemini and deterministic offline mock model execution.
 */
public interface AgentLlmClient {

    record ModelCallResult<T>(
            T structuredOutput,
            String rawText,
            AgentMode mode,
            String modelName
    ) {
    }

    AgentMode mode();

    String modelName();

    /**
     * Calls the configured model with optional Spring AI {@code @Tool} objects and parses a structured response.
     */
    <T> ModelCallResult<T> callStructured(
            String systemPrompt,
            String userPrompt,
            Class<T> responseType,
            List<Object> tools
    );
}
