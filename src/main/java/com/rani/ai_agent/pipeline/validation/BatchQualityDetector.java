package com.rani.ai_agent.pipeline.validation;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

import com.rani.ai_agent.config.QualityProperties;
import org.springframework.stereotype.Component;

/**
 * Evaluates batch-level data quality rules and anomaly thresholds for a transformation run.
 */
@Component
public class BatchQualityDetector {

    private final QualityProperties properties;

    public BatchQualityDetector(QualityProperties properties) {
        this.properties = properties;
    }

    public record BatchMetrics(
            long totalRawRecords,
            long curatedCount,
            long quarantinedCount,
            long missingCustomerIdCount,
            long missingDescriptionCount,
            long cancellationCount
    ) {
    }

    public List<QualityCheckResult> evaluate(
            UUID transformationRunId,
            UUID ingestionRunId,
            BatchMetrics metrics,
            Instant checkedAt
    ) {
        List<QualityCheckResult> results = new ArrayList<>();
        long total = metrics.totalRawRecords();

        if (total == 0) {
            results.add(new QualityCheckResult(
                    null,
                    transformationRunId,
                    ingestionRunId,
                    "EMPTY_BATCH",
                    QualityCheckStatus.FAIL,
                    0L,
                    0L,
                    0.0,
                    1.0,
                    "No raw records found for ingestion run.",
                    checkedAt
            ));
            return results;
        }

        results.add(new QualityCheckResult(
                null,
                transformationRunId,
                ingestionRunId,
                "NON_EMPTY_CURATED_OUTPUT",
                metrics.curatedCount() > 0 ? QualityCheckStatus.PASS : QualityCheckStatus.FAIL,
                metrics.curatedCount(),
                total,
                (double) metrics.curatedCount() / total,
                1.0,
                metrics.curatedCount() > 0
                        ? "Curated output produced " + metrics.curatedCount() + " valid transaction(s)."
                        : "Zero curated records produced out of " + total + " raw record(s).",
                checkedAt
        ));

        results.add(evaluateRateCheck(
                transformationRunId,
                ingestionRunId,
                "QUARANTINE_RATE",
                metrics.quarantinedCount(),
                total,
                properties.getQuarantineWarnRate(),
                properties.getQuarantineFailRate(),
                "quarantined record(s)",
                checkedAt
        ));

        long curatedDenominator = Math.max(metrics.curatedCount(), 1L);
        results.add(evaluateRateCheck(
                transformationRunId,
                ingestionRunId,
                "MISSING_CUSTOMER_ID_RATE",
                metrics.missingCustomerIdCount(),
                curatedDenominator,
                properties.getMissingCustomerWarnRate(),
                properties.getMissingCustomerFailRate(),
                "curated record(s) missing customer_id",
                checkedAt
        ));

        results.add(evaluateRateCheck(
                transformationRunId,
                ingestionRunId,
                "MISSING_DESCRIPTION_RATE",
                metrics.missingDescriptionCount(),
                curatedDenominator,
                properties.getMissingDescriptionWarnRate(),
                properties.getMissingDescriptionFailRate(),
                "curated record(s) missing description",
                checkedAt
        ));

        results.add(evaluateRateCheck(
                transformationRunId,
                ingestionRunId,
                "CANCELLATION_RATE",
                metrics.cancellationCount(),
                curatedDenominator,
                properties.getCancellationWarnRate(),
                properties.getCancellationFailRate(),
                "cancellation record(s)",
                checkedAt
        ));

        return results;
    }

    private static QualityCheckResult evaluateRateCheck(
            UUID transformationRunId,
            UUID ingestionRunId,
            String checkName,
            long affectedCount,
            long totalCount,
            double warnThreshold,
            double failThreshold,
            String subject,
            Instant checkedAt
    ) {
        double rate = totalCount == 0 ? 0.0 : (double) affectedCount / totalCount;
        QualityCheckStatus status;
        double appliedThreshold;
        if (rate >= failThreshold) {
            status = QualityCheckStatus.FAIL;
            appliedThreshold = failThreshold;
        } else if (rate >= warnThreshold) {
            status = QualityCheckStatus.WARN;
            appliedThreshold = warnThreshold;
        } else {
            status = QualityCheckStatus.PASS;
            appliedThreshold = warnThreshold;
        }

        String details = String.format(
                Locale.ROOT,
                "%d / %d %s (%.2f%%; warn=%.2f%%, fail=%.2f%%)",
                affectedCount,
                totalCount,
                subject,
                rate * 100.0,
                warnThreshold * 100.0,
                failThreshold * 100.0
        );

        return new QualityCheckResult(
                null,
                transformationRunId,
                ingestionRunId,
                checkName,
                status,
                affectedCount,
                totalCount,
                rate,
                appliedThreshold,
                details,
                checkedAt
        );
    }
}
