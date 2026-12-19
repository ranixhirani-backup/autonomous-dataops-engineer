package com.rani.ai_agent.pipeline.ingestion;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

import com.rani.ai_agent.config.IngestionProperties;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.run.PipelineRunStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IngestionServiceTest {

    @Mock
    private StreamingXlsxReader xlsxReader;

    @Mock
    private PipelineRunRepository pipelineRunRepository;

    @Mock
    private RawRetailRecordRepository rawRetailRecordRepository;

    @Mock
    private ApplicationEventPublisher eventPublisher;

    private IngestionProperties properties;
    private IngestionService ingestionService;

    @BeforeEach
    void setUp() {
        properties = new IngestionProperties();
        properties.setDatasetPath(Path.of("data/raw/online_retail_II.xlsx"));
        properties.setBatchSize(2);
        properties.setWorksheets(List.of("Year 2009-2010", "Year 2010-2011"));

        Executor directExecutor = Runnable::run;
        ingestionService = new IngestionService(
                properties,
                xlsxReader,
                pipelineRunRepository,
                rawRetailRecordRepository,
                directExecutor,
                eventPublisher
        );
    }

    @Test
    void flushesConfiguredBatchesAndCompletesCleanly() {
        doAnswer(invocation -> {
            Consumer<ParsedRawRow> consumer = invocation.getArgument(2);
            for (int i = 1; i <= 5; i++) {
                consumer.accept(new ParsedRawRow(
                        "Year 2009-2010",
                        i + 1L,
                        "48943" + i,
                        "85048",
                        "ITEM " + i,
                        "1",
                        "2009-12-01 07:45:00",
                        "2.50",
                        "13085",
                        "United Kingdom",
                        null
                ));
            }
            return null;
        }).when(xlsxReader).readWorksheets(any(), anyList(), any());

        when(rawRetailRecordRepository.batchInsert(anyList(), eq(2)))
                .thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());

        PipelineRun result = ingestionService.ingestSync(null);

        assertThat(result.status()).isEqualTo(PipelineRunStatus.COMPLETED);
        assertThat(result.totalRowsRead()).isEqualTo(5L);
        assertThat(result.totalRowsPersisted()).isEqualTo(5L);
        assertThat(result.malformedRowCount()).isZero();
        assertThat(result.errorSummary()).isNull();

        verify(pipelineRunRepository).insert(any());
        // 5 rows with batchSize=2 -> 2 full flushes + 1 trailing flush
        verify(rawRetailRecordRepository, times(3)).batchInsert(anyList(), eq(2));
        verify(pipelineRunRepository, times(2)).updateProgress(eq(result.id()), anyLong(), anyLong(), eq(0L));
        verify(pipelineRunRepository).complete(
                eq(result.id()),
                eq(PipelineRunStatus.COMPLETED),
                eq(5L),
                eq(5L),
                eq(0L),
                eq(null),
                any()
        );
    }

    @Test
    void preservesMalformedRowsAndMarksRunCompletedWithErrors() {
        doAnswer(invocation -> {
            Consumer<ParsedRawRow> consumer = invocation.getArgument(2);
            consumer.accept(new ParsedRawRow(
                    "Year 2009-2010", 2L, "489434", "85048", "ITEM", "1", "2009-12-01", "2.50", "13085", "UK", null
            ));
            consumer.accept(new ParsedRawRow(
                    "Year 2010-2011", 3L, "536365", null, "BAD", "1", "2010-12-01", "2.50", "17850", "UK", "StockCode is blank"
            ));
            return null;
        }).when(xlsxReader).readWorksheets(any(), anyList(), any());

        when(rawRetailRecordRepository.batchInsert(anyList(), anyInt()))
                .thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());

        PipelineRun result = ingestionService.ingestSync(null);

        assertThat(result.status()).isEqualTo(PipelineRunStatus.COMPLETED_WITH_ERRORS);
        assertThat(result.totalRowsRead()).isEqualTo(2L);
        assertThat(result.totalRowsPersisted()).isEqualTo(2L);
        assertThat(result.malformedRowCount()).isEqualTo(1L);
        assertThat(result.errorSummary()).contains("1 malformed row(s)").contains("StockCode is blank");
    }

    @Test
    void marksRunFailedWhenReaderThrows() {
        doThrow(new IngestionException("Missing worksheet Year 2010-2011"))
                .when(xlsxReader).readWorksheets(any(), anyList(), any());

        PipelineRun result = ingestionService.ingestSync(null);

        assertThat(result.status()).isEqualTo(PipelineRunStatus.FAILED);
        assertThat(result.errorSummary()).contains("Missing worksheet Year 2010-2011");
        verify(pipelineRunRepository).complete(
                eq(result.id()),
                eq(PipelineRunStatus.FAILED),
                eq(0L),
                eq(0L),
                eq(0L),
                eq("Missing worksheet Year 2010-2011"),
                any()
        );
    }
}
