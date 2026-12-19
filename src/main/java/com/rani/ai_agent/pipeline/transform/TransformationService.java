package com.rani.ai_agent.pipeline.transform;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.Executor;

import com.rani.ai_agent.config.QualityProperties;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecord;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.curated.TransactionType;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.validation.BatchQualityDetector;
import com.rani.ai_agent.pipeline.validation.BatchQualityDetector.BatchMetrics;
import com.rani.ai_agent.pipeline.validation.QualityCheckResult;
import com.rani.ai_agent.pipeline.validation.QualityCheckResultRepository;
import com.rani.ai_agent.pipeline.validation.QualityCheckStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;

/**
 * Streams raw records for an ingestion run in keyset-paginated batches, transforms and validates each record,
 * persists curated and quarantined outputs, and runs batch-level data quality detection.
 */
@Service
public class TransformationService {

    private static final Logger log = LoggerFactory.getLogger(TransformationService.class);

    private final QualityProperties properties;
    private final PipelineRunRepository pipelineRunRepository;
    private final RawRetailRecordRepository rawRetailRecordRepository;
    private final TransformationRunRepository transformationRunRepository;
    private final CuratedRetailTransactionRepository curatedRepository;
    private final QuarantinedRetailRecordRepository quarantinedRepository;
    private final QualityCheckResultRepository qualityCheckRepository;
    private final RetailRecordTransformer transformer;
    private final BatchQualityDetector qualityDetector;
    private final Executor transformationExecutor;
    private final ApplicationEventPublisher eventPublisher;

    public TransformationService(
            QualityProperties properties,
            PipelineRunRepository pipelineRunRepository,
            RawRetailRecordRepository rawRetailRecordRepository,
            TransformationRunRepository transformationRunRepository,
            CuratedRetailTransactionRepository curatedRepository,
            QuarantinedRetailRecordRepository quarantinedRepository,
            QualityCheckResultRepository qualityCheckRepository,
            RetailRecordTransformer transformer,
            BatchQualityDetector qualityDetector,
            @Qualifier("transformationExecutor") Executor transformationExecutor,
            ApplicationEventPublisher eventPublisher
    ) {
        this.properties = properties;
        this.pipelineRunRepository = pipelineRunRepository;
        this.rawRetailRecordRepository = rawRetailRecordRepository;
        this.transformationRunRepository = transformationRunRepository;
        this.curatedRepository = curatedRepository;
        this.quarantinedRepository = quarantinedRepository;
        this.qualityCheckRepository = qualityCheckRepository;
        this.transformer = transformer;
        this.qualityDetector = qualityDetector;
        this.transformationExecutor = transformationExecutor;
        this.eventPublisher = eventPublisher;
    }

    public TransformationRun triggerAsync(UUID ingestionRunId) {
        verifyIngestionRunExists(ingestionRunId);
        TransformationRun started = createStartedRun(ingestionRunId);
        transformationExecutor.execute(() -> executeRun(started));
        return started;
    }

    public TransformationRun transformSync(UUID ingestionRunId) {
        verifyIngestionRunExists(ingestionRunId);
        TransformationRun started = createStartedRun(ingestionRunId);
        return executeRun(started);
    }

    private void verifyIngestionRunExists(UUID ingestionRunId) {
        if (pipelineRunRepository.findById(ingestionRunId).isEmpty()) {
            throw new NoSuchElementException("Ingestion run not found: " + ingestionRunId);
        }
    }

    private TransformationRun createStartedRun(UUID ingestionRunId) {
        UUID runId = UUID.randomUUID();
        TransformationRun run = TransformationRun.started(runId, ingestionRunId, Instant.now());
        transformationRunRepository.insert(run);
        return run;
    }

    private TransformationRun executeRun(TransformationRun initialRun) {
        UUID runId = initialRun.id();
        UUID ingestionRunId = initialRun.ingestionRunId();
        int batchSize = properties.getBatchSize();
        if (batchSize <= 0) {
            throw new IllegalArgumentException("app.quality.batch-size must be positive, got: " + batchSize);
        }

        long totalRaw = 0L;
        long curatedCount = 0L;
        long quarantinedCount = 0L;
        long missingCustomerCount = 0L;
        long missingDescCount = 0L;
        long cancellationCount = 0L;

        log.info("Starting transformation run {} for ingestionRunId={} (batchSize={})", runId, ingestionRunId, batchSize);

        try {
            long lastId = 0L;
            List<RawRetailRecord> batch;
            while (!(batch = rawRetailRecordRepository.findBatchAfterId(ingestionRunId, lastId, batchSize)).isEmpty()) {
                List<CuratedRetailTransaction> curatedBatch = new ArrayList<>(batch.size());
                List<QuarantinedRetailRecord> quarantinedBatch = new ArrayList<>();
                Instant now = Instant.now();

                for (RawRetailRecord raw : batch) {
                    totalRaw++;
                    lastId = raw.id();
                    TransformOutcome outcome = transformer.transform(raw, runId, now);
                    if (outcome.isCurated()) {
                        CuratedRetailTransaction tx = outcome.curated();
                        curatedBatch.add(tx);
                        curatedCount++;
                        if (tx.customerId() == null) {
                            missingCustomerCount++;
                        }
                        if (tx.description() == null) {
                            missingDescCount++;
                        }
                        if (tx.transactionType() == TransactionType.CANCELLATION) {
                            cancellationCount++;
                        }
                    } else {
                        quarantinedBatch.add(outcome.quarantined());
                        quarantinedCount++;
                    }
                }

                if (!curatedBatch.isEmpty()) {
                    curatedRepository.batchInsert(curatedBatch, batchSize);
                }
                if (!quarantinedBatch.isEmpty()) {
                    quarantinedRepository.batchInsert(quarantinedBatch, batchSize);
                }

                transformationRunRepository.updateProgress(
                        runId,
                        totalRaw,
                        curatedCount,
                        quarantinedCount,
                        missingCustomerCount,
                        missingDescCount,
                        cancellationCount
                );
            }

            Instant finishedAt = Instant.now();
            BatchMetrics metrics = new BatchMetrics(
                    totalRaw,
                    curatedCount,
                    quarantinedCount,
                    missingCustomerCount,
                    missingDescCount,
                    cancellationCount
            );
            List<QualityCheckResult> checks = qualityDetector.evaluate(runId, ingestionRunId, metrics, finishedAt);
            qualityCheckRepository.batchInsert(checks);

            int warnings = (int) checks.stream().filter(c -> c.status() == QualityCheckStatus.WARN).count();
            int failures = (int) checks.stream().filter(c -> c.status() == QualityCheckStatus.FAIL).count();

            TransformationRunStatus finalStatus;
            String errorSummary = null;
            if (failures > 0) {
                finalStatus = TransformationRunStatus.FAILED;
                errorSummary = buildQualitySummary(checks, QualityCheckStatus.FAIL);
            } else if (warnings > 0) {
                finalStatus = TransformationRunStatus.COMPLETED_WITH_WARNINGS;
                errorSummary = buildQualitySummary(checks, QualityCheckStatus.WARN);
            } else {
                finalStatus = TransformationRunStatus.COMPLETED;
            }

            transformationRunRepository.complete(
                    runId,
                    finalStatus,
                    totalRaw,
                    curatedCount,
                    quarantinedCount,
                    missingCustomerCount,
                    missingDescCount,
                    cancellationCount,
                    warnings,
                    failures,
                    errorSummary,
                    finishedAt
            );

            log.info(
                    "Finished transformation run {} with status={} (raw={}, curated={}, quarantined={}, warnings={}, failures={})",
                    runId, finalStatus, totalRaw, curatedCount, quarantinedCount, warnings, failures
            );

            TransformationRun completed = new TransformationRun(
                    runId,
                    ingestionRunId,
                    finalStatus,
                    totalRaw,
                    curatedCount,
                    quarantinedCount,
                    missingCustomerCount,
                    missingDescCount,
                    cancellationCount,
                    warnings,
                    failures,
                    errorSummary,
                    initialRun.startedAt(),
                    finishedAt
            );
            eventPublisher.publishEvent(new TransformationRunCompletedEvent(completed, checks));
            return completed;
        } catch (RuntimeException ex) {
            Instant finishedAt = Instant.now();
            String failureMessage = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            transformationRunRepository.complete(
                    runId,
                    TransformationRunStatus.FAILED,
                    totalRaw,
                    curatedCount,
                    quarantinedCount,
                    missingCustomerCount,
                    missingDescCount,
                    cancellationCount,
                    0,
                    1,
                    failureMessage,
                    finishedAt
            );
            log.error("Transformation run {} failed: {}", runId, failureMessage, ex);
            TransformationRun failed = new TransformationRun(
                    runId,
                    ingestionRunId,
                    TransformationRunStatus.FAILED,
                    totalRaw,
                    curatedCount,
                    quarantinedCount,
                    missingCustomerCount,
                    missingDescCount,
                    cancellationCount,
                    0,
                    1,
                    failureMessage,
                    initialRun.startedAt(),
                    finishedAt
            );
            eventPublisher.publishEvent(new TransformationRunCompletedEvent(failed, List.of()));
            return failed;
        }
    }

    private static String buildQualitySummary(List<QualityCheckResult> checks, QualityCheckStatus status) {
        List<String> items = checks.stream()
                .filter(c -> c.status() == status)
                .map(c -> c.checkName() + ": " + c.details())
                .toList();
        return String.join(" | ", items);
    }
}
