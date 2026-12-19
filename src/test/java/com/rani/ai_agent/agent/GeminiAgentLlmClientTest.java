package com.rani.ai_agent.agent;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.rani.ai_agent.config.AgentProperties;
import org.junit.jupiter.api.Test;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.model.Generation;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.beans.factory.ObjectProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class GeminiAgentLlmClientTest {

    record SampleDto(String rootCause, String confidence) {
    }

    @Test
    void parsesStructuredResponseFromChatClientWhenGeminiModeEnabled() {
        ChatModel chatModel = new ChatModel() {
            @Override
            public ChatResponse call(Prompt prompt) {
                return new ChatResponse(List.of(new Generation(
                        new AssistantMessage("{\"rootCause\":\"Zero price rows\",\"confidence\":\"HIGH\"}")
                )));
            }
        };
        GeminiAgentLlmClient client = clientFor(AgentMode.GEMINI, 1, chatModel);

        var result = client.callStructured("system", "user", SampleDto.class, List.of());

        assertThat(result.mode()).isEqualTo(AgentMode.GEMINI);
        assertThat(result.structuredOutput().rootCause()).isEqualTo("Zero price rows");
        assertThat(result.structuredOutput().confidence()).isEqualTo("HIGH");
    }

    @Test
    void retriesTransientRateLimitErrorAndSucceeds() {
        AtomicInteger attempts = new AtomicInteger();
        ChatModel flakyModel = new ChatModel() {
            @Override
            public ChatResponse call(Prompt prompt) {
                if (attempts.incrementAndGet() == 1) {
                    throw new RuntimeException(
                            "Failed to generate content",
                            new RuntimeException("429 RESOURCE_EXHAUSTED rate limit exceeded")
                    );
                }
                return new ChatResponse(List.of(new Generation(
                        new AssistantMessage("{\"rootCause\":\"Recovered\",\"confidence\":\"MEDIUM\"}")
                )));
            }
        };
        GeminiAgentLlmClient client = clientFor(AgentMode.GEMINI, 1, flakyModel);

        var result = client.callStructured("system", "user", SampleDto.class, List.of());

        assertThat(attempts.get()).isEqualTo(2);
        assertThat(result.structuredOutput().rootCause()).isEqualTo("Recovered");
    }

    @Test
    void throwsAgentModelExceptionOnMalformedModelOutput() {
        ChatModel badJsonModel = new ChatModel() {
            @Override
            public ChatResponse call(Prompt prompt) {
                return new ChatResponse(List.of(new Generation(new AssistantMessage("not-valid-json"))));
            }
        };
        GeminiAgentLlmClient client = clientFor(AgentMode.GEMINI, 0, badJsonModel);

        assertThatThrownBy(() -> client.callStructured("system", "user", SampleDto.class, List.of()))
                .isInstanceOf(AgentModelException.class)
                .hasMessageContaining("malformed structured response");
    }

    @Test
    void reportsMockModeWhenGeminiDisabled() {
        GeminiAgentLlmClient client = clientFor(AgentMode.MOCK, 0, null);

        assertThat(client.mode()).isEqualTo(AgentMode.MOCK);
        assertThat(client.isLiveGeminiReady()).isFalse();
        assertThatThrownBy(() -> client.callStructured("system", "user", SampleDto.class, List.of()))
                .isInstanceOf(AgentModelException.class);
    }

    @SuppressWarnings("unchecked")
    private static GeminiAgentLlmClient clientFor(AgentMode mode, int maxRetries, ChatModel chatModel) {
        AgentProperties props = new AgentProperties();
        props.setMode(mode);
        props.setMaxRetries(maxRetries);
        props.setRequestTimeoutSeconds(5);

        ObjectProvider<ChatModel> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(chatModel);
        return new GeminiAgentLlmClient(props, provider);
    }
}
