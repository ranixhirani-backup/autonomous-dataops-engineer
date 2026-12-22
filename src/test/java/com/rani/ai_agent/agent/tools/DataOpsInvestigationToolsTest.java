package com.rani.ai_agent.agent.tools;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationService;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
class DataOpsInvestigationToolsTest {

    @Autowired
    private DataOpsInvestigationTools tools;

    @Autowired
    private IngestionService ingestionService;

    @Autowired
    private TransformationService transformationService;

    @Autowired
    private IncidentRepository incidentRepository;

    @Test
    @SuppressWarnings("unchecked")
    void returnsBoundedAggregatesAndSamplesForRealIncident(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("tools_test.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s1, 1, "489434", "85048", "ITEM A", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");
            // exact duplicate in curated
            writeRow(s1, 2, "489434", "85048", "ITEM A", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s2, 1, "536365", "85123A", "ITEM B", "1", "12/1/10 8:26", "2.55", "17850", "United Kingdom");
            writeRow(s2, 2, "536366", "21733", "ZERO PRICE", "1", "12/1/10 8:27", "0", "17850", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());
        List<Incident> incidents = incidentRepository.findByTransformationRunId(transformRun.id());
        assertThat(incidents).isNotEmpty();

        Incident incident = incidents.get(0);

        Map<String, Object> details = tools.getIncidentDetails(incident.id().toString());
        assertThat(details.get("checkName")).isEqualTo("QUARANTINE_RATE");

        Map<String, Object> rawStats = tools.getRawDatasetStats(ingestionRun.id().toString());
        assertThat(rawStats.get("totalRawRecords")).isEqualTo(4L);

        Map<String, Object> quarantined = tools.getQuarantinedSummaryAndSamples(transformRun.id().toString());
        assertThat(quarantined.get("totalQuarantined")).isEqualTo(1L);
        assertThat((Map<String, Long>) quarantined.get("countsByRuleCode")).containsEntry("ZERO_PRICE_SALE", 1L);

        Map<String, Object> curatedStats = tools.getCuratedTransactionStats(transformRun.id().toString());
        assertThat(curatedStats.get("totalCurated")).isEqualTo(3L);
        assertThat(curatedStats.get("crossSheetExactDuplicateCount")).isEqualTo(0L);
        assertThat(curatedStats.get("sameSheetRepeatCount")).isEqualTo(1L);
        assertThat(curatedStats.get("exactDuplicateCount")).isEqualTo(0L);
    }

    @Test
    void handlesInvalidUuidsGracefully() {
        assertThat(tools.getIncidentDetails("not-a-uuid")).containsKey("error");
        assertThat(tools.getQualityCheckResults(UUID.randomUUID().toString())).isEmpty();
    }

    private static void writeRow(Sheet sheet, int rowIdx, String... values) {
        Row row = sheet.createRow(rowIdx);
        for (int i = 0; i < values.length; i++) {
            if (values[i] != null) {
                row.createCell(i).setCellValue(values[i]);
            }
        }
    }
}
