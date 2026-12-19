package com.rani.ai_agent.pipeline.ingestion;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executor;

import com.rani.ai_agent.config.IngestionProperties;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.run.PipelineRunStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;

/**
 * Coordinates streaming XLSX ingestion into {@code pipeline_run} and {@code raw_retail_record}.
 */
@Service
public class IngestionService {

    private static final Logger log = LoggerFactory.getLogger(IngestionService.class);
    private static final int MAX_ERROR_SAMPLES = 10;

    private final IngestionProperties properties;
    private final StreamingXlsxReader xlsxReader;
    private final PipelineRunRepository pipelineRunRepository;
    private final RawRetailRecordRepository rawRetailRecordRepository;
    private final Executor ingestionExecutor;
    private final ApplicationEventPublisher eventPublisher;

    public IngestionService(
            IngestionProperties properties,
            StreamingXlsxReader xlsxReader,
            PipelineRunRepository pipelineRunRepository,
            RawRetailRecordRepository rawRetailRecordRepository,
            @Qualifier("ingestionExecutor") Executor ingestionExecutor,
            ApplicationEventPublisher eventPublisher
    ) {
        this.properties = properties;
        this.xlsxReader = xlsxReader;
        this.pipelineRunRepository = pipelineRunRepository;
        this.rawRetailRecordRepository = rawRetailRecordRepository;
        this.ingestionExecutor = ingestionExecutor;
        this.eventPublisher = eventPublisher;
    }

    /**
     * Starts an asynchronous ingestion run using the configured dataset path or an optional override.
     */
    public PipelineRun triggerAsync(Path overrideSourcePath) {
        Path sourcePath = resolveSourcePath(overrideSourcePath);
        PipelineRun initialRun = createStartedRun(sourcePath);
        ingestionExecutor.execute(() -> executeRun(initialRun, sourcePath));
        return initialRun;
    }

    /**
     * Executes a synchronous ingestion run and returns the completed {@link PipelineRun}.
     */
    public PipelineRun ingestSync(Path overrideSourcePath) {
        Path sourcePath = resolveSourcePath(overrideSourcePath);
        PipelineRun initialRun = createStartedRun(sourcePath);
        return executeRun(initialRun, sourcePath);
    }

    private PipelineRun createStartedRun(Path sourcePath) {
        UUID runId = UUID.randomUUID();
        PipelineRun run = PipelineRun.started(runId, sourcePath.toString(), Instant.now());
        pipelineRunRepository.insert(run);
        return run;
    }

    private PipelineRun executeRun(PipelineRun initialRun, Path sourcePath) {
        UUID runId = initialRun.id();
        int batchSize = properties.getBatchSize();
        if (batchSize <= 0) {
            throw new IllegalArgumentException("app.ingestion.batch-size must be positive, got: " + batchSize);
        }

        List<RawRetailRecord> buffer = new ArrayList<>(batchSize);
        List<String> errorSamples = new ArrayList<>(MAX_ERROR_SAMPLES);
        long[] counters = new long[3]; // [0]=read, [1]=persisted, [2]=malformed

        log.info("Starting ingestion run {} for file {} (batchSize={})", runId, sourcePath, batchSize);

        try {
            xlsxReader.readWorksheets(sourcePath, properties.getWorksheets(), row -> {
                counters[0]++;
                if (row.hasParseError()) {
                    counters[2]++;
                    if (errorSamples.size() < MAX_ERROR_SAMPLES) {
                        errorSamples.add(row.sheetName() + " row " + row.sourceRowNumber() + ": " + row.parseError());
                    }
                }
                buffer.add(toRawRecord(runId, row, Instant.now()));
                if (buffer.size() >= batchSize) {
                    int inserted = rawRetailRecordRepository.batchInsert(buffer, batchSize);
                    counters[1] += inserted;
                    buffer.clear();
                    pipelineRunRepository.updateProgress(runId, counters[0], counters[1], counters[2]);
                }
            });

            if (!buffer.isEmpty()) {
                int inserted = rawRetailRecordRepository.batchInsert(buffer, batchSize);
                counters[1] += inserted;
                buffer.clear();
            }

            PipelineRunStatus finalStatus = counters[2] > 0
                    ? PipelineRunStatus.COMPLETED_WITH_ERRORS
                    : PipelineRunStatus.COMPLETED;
            String errorSummary = counters[2] > 0
                    ? buildErrorSummary(counters[2], errorSamples)
                    : null;
            Instant finishedAt = Instant.now();

            pipelineRunRepository.complete(
                    runId,
                    finalStatus,
                    counters[0],
                    counters[1],
                    counters[2],
                    errorSummary,
                    finishedAt
            );

            log.info(
                    "Finished ingestion run {} with status={} (read={}, persisted={}, malformed={})",
                    runId, finalStatus, counters[0], counters[1], counters[2]
            );

            PipelineRun completed = new PipelineRun(
                    runId,
                    initialRun.sourceFile(),
                    finalStatus,
                    counters[0],
                    counters[1],
                    counters[2],
                    errorSummary,
                    initialRun.startedAt(),
                    finishedAt
            );
            eventPublisher.publishEvent(new IngestionRunCompletedEvent(completed));
            return completed;
        } catch (RuntimeException ex) {
            Instant finishedAt = Instant.now();
            String failureMessage = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            pipelineRunRepository.complete(
                    runId,
                    PipelineRunStatus.FAILED,
                    counters[0],
                    counters[1],
                    counters[2],
                    failureMessage,
                    finishedAt
            );
            log.error("Ingestion run {} failed: {}", runId, failureMessage, ex);
            PipelineRun failed = new PipelineRun(
                    runId,
                    initialRun.sourceFile(),
                    PipelineRunStatus.FAILED,
                    counters[0],
                    counters[1],
                    counters[2],
                    failureMessage,
                    initialRun.startedAt(),
                    finishedAt
            );
            eventPublisher.publishEvent(new IngestionRunCompletedEvent(failed));
            return failed;
        }
    }

    private Path resolveSourcePath(Path overrideSourcePath) {
        return overrideSourcePath != null ? overrideSourcePath : properties.getDatasetPath();
    }

    private static RawRetailRecord toRawRecord(UUID runId, ParsedRawRow row, Instant ingestedAt) {
        return new RawRetailRecord(
                null,
                runId,
                row.sheetName(),
                row.sourceRowNumber(),
                row.invoice(),
                row.stockCode(),
                row.description(),
                row.quantity(),
                row.invoiceDate(),
                row.price(),
                row.customerId(),
                row.country(),
                row.parseError(),
                ingestedAt
        );
    }

    private static String buildErrorSummary(long malformedCount, List<String> samples) {
        return malformedCount + " malformed row(s) preserved with parse_error. Samples: " + String.join(" | ", samples);
    }
}
