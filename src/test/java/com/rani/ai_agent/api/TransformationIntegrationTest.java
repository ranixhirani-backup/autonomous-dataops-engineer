package com.rani.ai_agent.api;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunStatus;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class TransformationIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private IngestionService ingestionService;

    @Autowired
    private CuratedRetailTransactionRepository curatedRepository;

    @Autowired
    private QuarantinedRetailRecordRepository quarantinedRepository;

    @Test
    void transformsIngestedBatchPersistsCuratedAndQuarantinedAndRunsQualityChecks(@TempDir Path tempDir) throws Exception {
        Path workbookPath = tempDir.resolve("phase2_retail.xlsx");
        createWorkbook(workbookPath);

        PipelineRun ingestionRun = ingestionService.ingestSync(workbookPath);

        MvcResult postResult = mockMvc.perform(post("/api/transformation/runs")
                        .queryParam("ingestionRunId", ingestionRun.id().toString())
                        .queryParam("async", "false"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ingestionRunId").value(ingestionRun.id().toString()))
                .andExpect(jsonPath("$.totalRawRecords").value(10))
                .andExpect(jsonPath("$.curatedCount").value(8))
                .andExpect(jsonPath("$.quarantinedCount").value(2))
                .andExpect(jsonPath("$.status").value(TransformationRunStatus.FAILED.name()))
                .andReturn();

        JsonNode body = objectMapper.readTree(postResult.getResponse().getContentAsString());
        UUID transformRunId = UUID.fromString(body.get("runId").asString());

        assertThat(curatedRepository.countByTransformationRunId(transformRunId)).isEqualTo(8L);
        assertThat(quarantinedRepository.countByTransformationRunId(transformRunId)).isEqualTo(2L);

        mockMvc.perform(get("/api/transformation/runs/{runId}", transformRunId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.runId").value(transformRunId.toString()))
                .andExpect(jsonPath("$.curatedCount").value(8))
                .andExpect(jsonPath("$.quarantinedCount").value(2));

        mockMvc.perform(get("/api/transformation/runs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].runId").exists());

        mockMvc.perform(get("/api/transformation/runs/{runId}/quality-checks", transformRunId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(5));

        mockMvc.perform(get("/api/transformation/runs/{runId}/quarantined", transformRunId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));

        mockMvc.perform(get("/api/transformation/runs/{runId}/curated", transformRunId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(8));
    }

    @Test
    void returnsNotFoundForMissingIngestionOrTransformationRun() throws Exception {
        mockMvc.perform(post("/api/transformation/runs")
                        .queryParam("ingestionRunId", UUID.randomUUID().toString()))
                .andExpect(status().isNotFound());

        mockMvc.perform(get("/api/transformation/runs/{runId}", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    private static void createWorkbook(Path path) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(path)) {
            Sheet s1 = workbook.createSheet("Year 2009-2010");
            writeHeader(s1);
            writeRow(s1, 1, "489434", "85048", "CHRISTMAS BALL", "12", "12/1/09 7:45", "6.95", "13085", "United Kingdom");
            writeRow(s1, 2, "489435", "22350", "CAT BOWL", "6", "12/1/09 7:46", "2.55", "13085", "France");
            writeRow(s1, 3, "489436", "22351", "MUG", "4", "12/1/09 7:50", "1.25", "13086", "Germany");
            writeRow(s1, 4, "489437", "22352", "PLATE", "2", "12/1/09 7:55", "3.00", "13087", "Spain");
            // Zero-price sale -> quarantined (ZERO_PRICE_SALE)
            writeRow(s1, 5, "489438", "21733", "FREE SAMPLE?", "1", "12/1/09 8:00", "0", "13088", "United Kingdom");

            Sheet s2 = workbook.createSheet("Year 2010-2011");
            writeHeader(s2);
            writeRow(s2, 1, "536365", "85123A", "WHITE HANGING HEART", "6", "12/1/10 8:26", "2.55", "17850", "United Kingdom");
            writeRow(s2, 2, "536366", "22633", "HAND WARMER", "6", "12/1/10 8:28", "1.85", "17850", "United Kingdom");
            writeRow(s2, 3, "536367", "22634", "LANTERN", "3", "12/1/10 8:30", "4.95", "17851", "United Kingdom");
            writeRow(s2, 4, "536368", "POST", "POSTAGE", "1", "12/1/10 8:35", "18.00", "17852", "France");
            // Negative sale without C prefix -> quarantined (NEGATIVE_SALE_QUANTITY)
            writeRow(s2, 5, "536369", "22635", "DAMAGED", "-2", "12/1/10 8:40", "2.50", "17853", "United Kingdom");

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
