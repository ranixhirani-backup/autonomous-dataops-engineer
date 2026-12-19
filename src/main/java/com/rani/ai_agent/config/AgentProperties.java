package com.rani.ai_agent.config;

import com.rani.ai_agent.agent.AgentMode;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized configuration for the autonomous DataOps agent and remediation guardrails.
 */
@ConfigurationProperties(prefix = "app.agent")
public class AgentProperties {

    private AgentMode mode = AgentMode.MOCK;
    private String modelName = "gemini-3.5-flash-lite";
    private int requestTimeoutSeconds = 30;
    private int maxRetries = 2;
    private int maxSampleRows = 10;
    private long maxBlastRadiusRows = 100_000L;
    private double maxBlastRadiusRate = 0.25;

    public AgentMode getMode() {
        return mode;
    }

    public void setMode(AgentMode mode) {
        this.mode = mode;
    }

    public String getModelName() {
        return modelName;
    }

    public void setModelName(String modelName) {
        this.modelName = modelName;
    }

    public int getRequestTimeoutSeconds() {
        return requestTimeoutSeconds;
    }

    public void setRequestTimeoutSeconds(int requestTimeoutSeconds) {
        this.requestTimeoutSeconds = requestTimeoutSeconds;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public int getMaxSampleRows() {
        return maxSampleRows;
    }

    public void setMaxSampleRows(int maxSampleRows) {
        this.maxSampleRows = maxSampleRows;
    }

    public long getMaxBlastRadiusRows() {
        return maxBlastRadiusRows;
    }

    public void setMaxBlastRadiusRows(long maxBlastRadiusRows) {
        this.maxBlastRadiusRows = maxBlastRadiusRows;
    }

    public double getMaxBlastRadiusRate() {
        return maxBlastRadiusRate;
    }

    public void setMaxBlastRadiusRate(double maxBlastRadiusRate) {
        this.maxBlastRadiusRate = maxBlastRadiusRate;
    }
}
