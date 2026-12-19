package com.rani.ai_agent.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Thresholds and batch settings for transformation and batch data quality detection.
 */
@ConfigurationProperties(prefix = "app.quality")
public class QualityProperties {

    private int batchSize = 1000;
    private double quarantineWarnRate = 0.05;
    private double quarantineFailRate = 0.20;
    private double missingCustomerWarnRate = 0.30;
    private double missingCustomerFailRate = 0.50;
    private double missingDescriptionWarnRate = 0.02;
    private double missingDescriptionFailRate = 0.10;
    private double cancellationWarnRate = 0.05;
    private double cancellationFailRate = 0.15;

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public double getQuarantineWarnRate() {
        return quarantineWarnRate;
    }

    public void setQuarantineWarnRate(double quarantineWarnRate) {
        this.quarantineWarnRate = quarantineWarnRate;
    }

    public double getQuarantineFailRate() {
        return quarantineFailRate;
    }

    public void setQuarantineFailRate(double quarantineFailRate) {
        this.quarantineFailRate = quarantineFailRate;
    }

    public double getMissingCustomerWarnRate() {
        return missingCustomerWarnRate;
    }

    public void setMissingCustomerWarnRate(double missingCustomerWarnRate) {
        this.missingCustomerWarnRate = missingCustomerWarnRate;
    }

    public double getMissingCustomerFailRate() {
        return missingCustomerFailRate;
    }

    public void setMissingCustomerFailRate(double missingCustomerFailRate) {
        this.missingCustomerFailRate = missingCustomerFailRate;
    }

    public double getMissingDescriptionWarnRate() {
        return missingDescriptionWarnRate;
    }

    public void setMissingDescriptionWarnRate(double missingDescriptionWarnRate) {
        this.missingDescriptionWarnRate = missingDescriptionWarnRate;
    }

    public double getMissingDescriptionFailRate() {
        return missingDescriptionFailRate;
    }

    public void setMissingDescriptionFailRate(double missingDescriptionFailRate) {
        this.missingDescriptionFailRate = missingDescriptionFailRate;
    }

    public double getCancellationWarnRate() {
        return cancellationWarnRate;
    }

    public void setCancellationWarnRate(double cancellationWarnRate) {
        this.cancellationWarnRate = cancellationWarnRate;
    }

    public double getCancellationFailRate() {
        return cancellationFailRate;
    }

    public void setCancellationFailRate(double cancellationFailRate) {
        this.cancellationFailRate = cancellationFailRate;
    }
}
