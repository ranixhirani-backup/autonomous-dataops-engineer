package com.rani.ai_agent.api;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.run.PipelineRunStatus;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class IngestionIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private PipelineRunRepository pipelineRunRepository;

    @Autowired
    private RawRetailRecordRepository rawRetailRecordRepository;

    @Test
    void ingestsBothWorksheetsPersistsRawRowsAndExposesStatusEndpoints(@TempDir Path tempDir) throws Exception {
        Path workbookPath = tempDir.resolve("integration_retail.xlsx");
        createWorkbook(workbookPath);

        String payload = objectMapper.writeValueAsString(new TriggerIngestionRequest(workbookPath.toString()));

        MvcResult postResult = mockMvc.perform(post("/api/ingestion/runs")
                        .queryParam("async", "false")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED_WITH_ERRORS"))
                .andExpect(jsonPath("$.totalRowsRead").value(4))
                .andExpect(jsonPath("$.totalRowsPersisted").value(4))
                .andExpect(jsonPath("$.malformedRowCount").value(1))
                .andReturn();

        JsonNode json = objectMapper.readTree(postResult.getResponse().getContentAsString());
        UUID runId = UUID.fromString(json.get("runId").asString());

        PipelineRun persistedRun = pipelineRunRepository.findById(runId).orElseThrow();
        assertThat(persistedRun.status()).isEqualTo(PipelineRunStatus.COMPLETED_WITH_ERRORS);
        assertThat(rawRetailRecordRepository.countByRunId(runId)).isEqualTo(4L);

        List<RawRetailRecord> storedRows = rawRetailRecordRepository.findByRunId(runId, 10, 0);
        assertThat(storedRows).hasSize(4);
        assertThat(storedRows)
                .extracting(RawRetailRecord::sheetName)
                .containsExactly("Year 2009-2010", "Year 2009-2010", "Year 2010-2011", "Year 2010-2011");

        RawRetailRecord first = storedRows.get(0);
        assertThat(first.sourceRowNumber()).isEqualTo(2L);
        assertThat(first.invoice()).isEqualTo("489434");
        assertThat(first.stockCode()).isEqualTo("85048");
        assertThat(first.ingestedAt()).isNotNull();

        mockMvc.perform(get("/api/ingestion/runs/{runId}", runId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.runId").value(runId.toString()))
                .andExpect(jsonPath("$.status").value("COMPLETED_WITH_ERRORS"));

        mockMvc.perform(get("/api/ingestion/runs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].runId").exists());

        mockMvc.perform(get("/api/ingestion/runs/{runId}/malformed", runId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].sheetName").value("Year 2010-2011"))
                .andExpect(jsonPath("$[0].sourceRowNumber").value(3))
                .andExpect(jsonPath("$[0].parseError").value("StockCode is blank"));
    }

    @Test
    void triggersAsyncIngestionAndCompletesInBackground(@TempDir Path tempDir) throws Exception {
        Path workbookPath = tempDir.resolve("async_retail.xlsx");
        createWorkbook(workbookPath);

        String payload = objectMapper.writeValueAsString(new TriggerIngestionRequest(workbookPath.toString()));

        MvcResult postResult = mockMvc.perform(post("/api/ingestion/runs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isAccepted())
                .andExpect(header().exists("Location"))
                .andReturn();

        UUID runId = UUID.fromString(
                objectMapper.readTree(postResult.getResponse().getContentAsString()).get("runId").asString()
        );

        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        PipelineRun run = pipelineRunRepository.findById(runId).orElseThrow();
        while (run.status() == PipelineRunStatus.STARTED && System.nanoTime() < deadline) {
            Thread.sleep(50);
            run = pipelineRunRepository.findById(runId).orElseThrow();
        }

        assertThat(run.status()).isEqualTo(PipelineRunStatus.COMPLETED_WITH_ERRORS);
        assertThat(rawRetailRecordRepository.countByRunId(runId)).isEqualTo(4L);
    }

    @Test
    void returnsNotFoundForUnknownRunId() throws Exception {
        mockMvc.perform(get("/api/ingestion/runs/{runId}", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    private static void createWorkbook(Path path) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(path)) {
            Sheet s1 = workbook.createSheet("Year 2009-2010");
            writeHeader(s1);
            writeRow(s1, 1, "489434", "85048", "CHRISTMAS BALL", "12", "2009-12-01 07:45:00", "6.95", "13085", "United Kingdom");
            writeRow(s1, 2, "489435", "22350", "CAT BOWL", "6", "2009-12-01 07:46:00", "2.55", null, "France");

            Sheet s2 = workbook.createSheet("Year 2010-2011");
            writeHeader(s2);
            writeRow(s2, 1, "536365", "85123A", "WHITE HANGING HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom");
            writeRow(s2, 2, "536366", null, "MALFORMED ROW", "1", "2010-12-01 08:28:00", "1.85", "17850", "United Kingdom");

            workbook.write(out);
        }
    }

    private static void writeHeader(Sheet sheet) {
        writeRow(sheet, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
    }

    private static void writeRow(
            Sheet sheet,
            int rowIdx,
            String invoice,
            String stockCode,
            String description,
            String quantity,
            String invoiceDate,
            String price,
            String customerId,
            String country
    ) {
        Row row = sheet.createRow(rowIdx);
        String[] values = {invoice, stockCode, description, quantity, invoiceDate, price, customerId, country};
        for (int i = 0; i < values.length; i++) {
            if (values[i] != null) {
                row.createCell(i).setCellValue(values[i]);
            }
        }
    }
}
