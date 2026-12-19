package com.rani.ai_agent.agent;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.rani.ai_agent.config.AgentProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

/**
 * Resilient Spring AI {@link ChatClient} adapter for Google Gemini with timeouts, retries, and strict
 * {@link BeanOutputConverter} structured output parsing.
 */
@Component
public class GeminiAgentLlmClient implements AgentLlmClient {

    private static final Logger log = LoggerFactory.getLogger(GeminiAgentLlmClient.class);

    private final AgentProperties properties;
    private final ChatClient chatClient;

    public GeminiAgentLlmClient(AgentProperties properties, ObjectProvider<ChatModel> chatModelProvider) {
        this.properties = properties;
        ChatModel chatModel = chatModelProvider.getIfAvailable();
        this.chatClient = chatModel != null ? ChatClient.builder(chatModel).build() : null;
    }

    @Override
    public AgentMode mode() {
        return isLiveGeminiReady() ? AgentMode.GEMINI : AgentMode.MOCK;
    }

    @Override
    public String modelName() {
        return isLiveGeminiReady() ? properties.getModelName() : "deterministic-mock";
    }

    public boolean isLiveGeminiReady() {
        return properties.getMode() == AgentMode.GEMINI && chatClient != null;
    }

    @Override
    public <T> ModelCallResult<T> callStructured(
            String systemPrompt,
            String userPrompt,
            Class<T> responseType,
            List<Object> tools
    ) {
        if (!isLiveGeminiReady()) {
            throw new AgentModelException(
                    "Live Gemini ChatClient is not active (app.agent.mode=" + properties.getMode() + ").",
                    false
            );
        }

        BeanOutputConverter<T> converter = new BeanOutputConverter<>(responseType);
        String combinedSystem = systemPrompt + "\n\nRespond ONLY matching this schema:\n" + converter.getFormat();

        int maxAttempts = Math.max(1, properties.getMaxRetries() + 1);
        AgentModelException lastError = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                String rawContent = executeWithTimeout(combinedSystem, userPrompt, tools);
                if (rawContent == null || rawContent.isBlank()) {
                    throw new AgentModelException("Gemini returned empty response.", false);
                }
                T parsed;
                try {
                    parsed = converter.convert(rawContent);
                } catch (RuntimeException parseEx) {
                    throw new AgentModelException(
                            "Gemini returned malformed structured response: " + parseEx.getMessage(),
                            parseEx,
                            false
                    );
                }
                if (parsed == null) {
                    throw new AgentModelException("Gemini structured response parsed to null.", false);
                }
                return new ModelCallResult<>(parsed, rawContent, AgentMode.GEMINI, properties.getModelName());
            } catch (AgentModelException ex) {
                lastError = ex;
                if (!ex.isRetryable() || attempt >= maxAttempts) {
                    throw ex;
                }
                long backoffMs = 250L * attempt;
                log.warn("Transient Gemini failure on attempt {}/{}, retrying in {}ms: {}",
                        attempt, maxAttempts, backoffMs, ex.getMessage());
                sleepQuietly(backoffMs);
            }
        }
        throw lastError != null ? lastError : new AgentModelException("Gemini call failed.", false);
    }

    private String executeWithTimeout(String systemPrompt, String userPrompt, List<Object> tools) {
        CompletableFuture<String> future = CompletableFuture.supplyAsync(() -> {
            ChatClient.ChatClientRequestSpec spec = chatClient.prompt()
                    .system(systemPrompt)
                    .user(userPrompt);
            if (tools != null && !tools.isEmpty()) {
                spec = spec.tools(tools.toArray());
            }
            return spec.call().content();
        });

        try {
            return future.get(Math.max(1, properties.getRequestTimeoutSeconds()), TimeUnit.SECONDS);
        } catch (TimeoutException ex) {
            future.cancel(true);
            throw new AgentModelException(
                    "Gemini request timed out after " + properties.getRequestTimeoutSeconds() + "s",
                    ex,
                    true
            );
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AgentModelException("Gemini request interrupted", ex, false);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            boolean retryable = isRetryableException(cause);
            throw new AgentModelException(
                    "Gemini API call failed: " + formatCauseChain(cause),
                    cause,
                    retryable
            );
        }
    }

    private static boolean isRetryableException(Throwable cause) {
        Throwable cursor = cause;
        while (cursor != null) {
            String msg = cursor.getMessage() != null ? cursor.getMessage().toLowerCase(Locale.ROOT) : "";
            if (msg.contains("429")
                    || msg.contains("rate limit")
                    || msg.contains("resource_exhausted")
                    || msg.contains("timeout")
                    || msg.contains("503")
                    || msg.contains("unavailable")) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private static String formatCauseChain(Throwable cause) {
        StringBuilder sb = new StringBuilder();
        Throwable cursor = cause;
        int depth = 0;
        while (cursor != null && depth < 5) {
            String msg = cursor.getMessage();
            if (msg != null && !msg.isBlank()) {
                if (sb.length() > 0) {
                    sb.append(" -> ");
                }
                sb.append(cursor.getClass().getSimpleName()).append(": ").append(msg);
            }
            cursor = cursor.getCause();
            depth++;
        }
        return sb.length() > 0 ? sb.toString() : cause.getClass().getSimpleName();
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
