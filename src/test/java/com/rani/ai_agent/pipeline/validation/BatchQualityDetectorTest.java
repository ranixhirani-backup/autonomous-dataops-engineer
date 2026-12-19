package com.rani.ai_agent.pipeline.validation;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.config.QualityProperties;
import com.rani.ai_agent.pipeline.validation.BatchQualityDetector.BatchMetrics;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class BatchQualityDetectorTest {

    private final BatchQualityDetector detector = new BatchQualityDetector(new QualityProperties());
    private final UUID transformRunId = UUID.randomUUID();
    private final UUID ingestionRunId = UUID.randomUUID();
    private final Instant now = Instant.parse("2026-12-10T10:00:00Z");

    @Test
    void passesWhenMetricsAreWithinHealthyThresholds() {
        BatchMetrics healthy = new BatchMetrics(1000, 980, 20, 200, 5, 15);

        List<QualityCheckResult> results = detector.evaluate(transformRunId, ingestionRunId, healthy, now);

        assertThat(results).allMatch(r -> r.status() == QualityCheckStatus.PASS);
    }

    @Test
    void warnsAndFailsWhenAnomaliesCrossThresholds() {
        // 25% quarantine (FAIL >= 20%), 35% missing customer (WARN >= 30%), 12% missing description (FAIL >= 10%)
        BatchMetrics degraded = new BatchMetrics(100, 75, 25, 27, 9, 1);

        List<QualityCheckResult> results = detector.evaluate(transformRunId, ingestionRunId, degraded, now);

        assertThat(findCheck(results, "QUARANTINE_RATE").status()).isEqualTo(QualityCheckStatus.FAIL);
        assertThat(findCheck(results, "MISSING_CUSTOMER_ID_RATE").status()).isEqualTo(QualityCheckStatus.WARN);
        assertThat(findCheck(results, "MISSING_DESCRIPTION_RATE").status()).isEqualTo(QualityCheckStatus.FAIL);
        assertThat(findCheck(results, "CANCELLATION_RATE").status()).isEqualTo(QualityCheckStatus.PASS);
    }

    @Test
    void failsEmptyBatchImmediately() {
        BatchMetrics empty = new BatchMetrics(0, 0, 0, 0, 0, 0);

        List<QualityCheckResult> results = detector.evaluate(transformRunId, ingestionRunId, empty, now);

        assertThat(results).hasSize(1);
        assertThat(results.get(0).checkName()).isEqualTo("EMPTY_BATCH");
        assertThat(results.get(0).status()).isEqualTo(QualityCheckStatus.FAIL);
    }

    private static QualityCheckResult findCheck(List<QualityCheckResult> results, String name) {
        return results.stream()
                .filter(r -> r.checkName().equals(name))
                .findFirst()
                .orElseThrow();
    }
}
