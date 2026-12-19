package com.rani.ai_agent.api;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.transform.TransformationService;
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
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class IncidentIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private IngestionService ingestionService;

    @Autowired
    private TransformationService transformationService;

    @Autowired
    private IncidentRepository incidentRepository;

    @Test
    void automaticallyOpensIncidentsOnQualityCheckFailureAndSupportsFullLifecycle(@TempDir Path tempDir) throws Exception {
        Path workbookPath = tempDir.resolve("degraded_retail.xlsx");
        createDegradedWorkbook(workbookPath);

        PipelineRun ingestionRun = ingestionService.ingestSync(workbookPath);
        List<Incident> ingestionIncidents = incidentRepository.findByIngestionRunId(ingestionRun.id());
        // Row 2 of sheet 2 has blank StockCode -> MALFORMED_RAW_ROWS incident opened automatically
        assertThat(ingestionIncidents).hasSize(1);
        assertThat(ingestionIncidents.get(0).incidentType()).isEqualTo(IncidentType.MALFORMED_RAW_ROWS);

        var transformRun = transformationService.transformSync(ingestionRun.id());
        List<Incident> transformIncidents = incidentRepository.findByTransformationRunId(transformRun.id());
        // 1 out of 4 rows quarantined = 25% -> QUARANTINE_RATE FAIL -> QUALITY_CHECK_FAILURE incident
        assertThat(transformIncidents).hasSize(1);

        Incident qualityIncident = transformIncidents.get(0);
        assertThat(qualityIncident.incidentType()).isEqualTo(IncidentType.QUALITY_CHECK_FAILURE);
        assertThat(qualityIncident.severity()).isEqualTo(IncidentSeverity.HIGH);
        assertThat(qualityIncident.status()).isEqualTo(IncidentStatus.OPEN);
        assertThat(qualityIncident.checkName()).isEqualTo("QUARANTINE_RATE");

        UUID incidentId = qualityIncident.id();

        // Filter query
        mockMvc.perform(get("/api/incidents")
                        .queryParam("status", "OPEN")
                        .queryParam("severity", "HIGH"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.id == '" + incidentId + "')]").exists());

        // Transition OPEN -> INVESTIGATING -> PLANNED -> REMEDIATING -> VERIFYING -> RESOLVED
        transition(incidentId, IncidentStatus.INVESTIGATING, "Investigating quarantine spike", "Missing StockCode in batch", null);
        addEvent(incidentId, IncidentEventType.INVESTIGATION_NOTE, "Found 1/4 rows missing StockCode");
        transition(incidentId, IncidentStatus.PLANNED, "Planned quarantine isolation", null, null);
        transition(incidentId, IncidentStatus.REMEDIATING, "Executing quarantine action", null, null);
        transition(incidentId, IncidentStatus.VERIFYING, "Verifying curated batch integrity", null, null);
        transition(incidentId, IncidentStatus.RESOLVED, "Verification passed", null, "Quarantined malformed rows and verified curated batch");

        mockMvc.perform(get("/api/incidents/{id}", incidentId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("RESOLVED"))
                .andExpect(jsonPath("$.rootCause").value("Missing StockCode in batch"))
                .andExpect(jsonPath("$.resolvedAt").isNotEmpty());

        // Full audit timeline: DETECTED + 5 transitions + 1 investigation note = 7 events
        mockMvc.perform(get("/api/incidents/{id}/events", incidentId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(7))
                .andExpect(jsonPath("$[0].eventType").value("DETECTED"))
                .andExpect(jsonPath("$[6].eventType").value("RESOLVED"));

        // Illegal transition out of terminal RESOLVED state -> 409 Conflict
        String illegalBody = objectMapper.writeValueAsString(
                new TransitionIncidentRequest(IncidentStatus.OPEN, "OPERATOR", "Reopen", null, null)
        );
        mockMvc.perform(post("/api/incidents/{id}/transition", incidentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(illegalBody))
                .andExpect(status().isConflict());
    }

    @Test
    void doesNotOpenIncidentsForHealthyPipelineRuns(@TempDir Path tempDir) throws Exception {
        Path workbookPath = tempDir.resolve("healthy_retail.xlsx");
        createHealthyWorkbook(workbookPath);

        PipelineRun ingestionRun = ingestionService.ingestSync(workbookPath);
        assertThat(incidentRepository.findByIngestionRunId(ingestionRun.id())).isEmpty();

        var transformRun = transformationService.transformSync(ingestionRun.id());
        assertThat(incidentRepository.findByTransformationRunId(transformRun.id())).isEmpty();
    }

    @Test
    void createsManualIncidentAndReturnsNotFoundForMissingIncident() throws Exception {
        String payload = objectMapper.writeValueAsString(new CreateIncidentRequest(
                IncidentType.MANUAL,
                IncidentSeverity.LOW,
                null,
                null,
                null,
                "Manual test check",
                "Operator opened a test incident",
                "OPERATOR"
        ));

        MvcResult result = mockMvc.perform(post("/api/incidents")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("OPEN"))
                .andReturn();

        UUID id = UUID.fromString(
                objectMapper.readTree(result.getResponse().getContentAsString()).get("id").asString()
        );
        assertThat(incidentRepository.findById(id)).isPresent();

        mockMvc.perform(get("/api/incidents/{id}", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    private void transition(
            UUID incidentId,
            IncidentStatus target,
            String message,
            String rootCause,
            String resolutionNotes
    ) throws Exception {
        String body = objectMapper.writeValueAsString(
                new TransitionIncidentRequest(target, "OPERATOR", message, rootCause, resolutionNotes)
        );
        mockMvc.perform(post("/api/incidents/{id}/transition", incidentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value(target.name()));
    }

    private void addEvent(UUID incidentId, IncidentEventType type, String message) throws Exception {
        String body = objectMapper.writeValueAsString(
                new AddIncidentEventRequest(type, "OPERATOR", message, null)
        );
        mockMvc.perform(post("/api/incidents/{id}/events", incidentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated());
    }

    private static void createDegradedWorkbook(Path path) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(path)) {
            Sheet s1 = workbook.createSheet("Year 2009-2010");
            writeHeader(s1);
            writeRow(s1, 1, "489434", "85048", "CHRISTMAS BALL", "12", "12/1/09 7:45", "6.95", "13085", "United Kingdom");
            writeRow(s1, 2, "489435", "22350", "CAT BOWL", "6", "12/1/09 7:46", "2.55", "13085", "France");

            Sheet s2 = workbook.createSheet("Year 2010-2011");
            writeHeader(s2);
            writeRow(s2, 1, "536365", "85123A", "WHITE HANGING HEART", "6", "12/1/10 8:26", "2.55", "17850", "United Kingdom");
            // Blank StockCode -> ingestion parseError + quarantined -> 25% quarantine rate
            writeRow(s2, 2, "536366", null, "MISSING CODE", "1", "12/1/10 8:28", "1.85", "17850", "United Kingdom");

            workbook.write(out);
        }
    }

    private static void createHealthyWorkbook(Path path) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(path)) {
            Sheet s1 = workbook.createSheet("Year 2009-2010");
            writeHeader(s1);
            writeRow(s1, 1, "489434", "85048", "CHRISTMAS BALL", "12", "12/1/09 7:45", "6.95", "13085", "United Kingdom");

            Sheet s2 = workbook.createSheet("Year 2010-2011");
            writeHeader(s2);
            writeRow(s2, 1, "536365", "85123A", "WHITE HANGING HEART", "6", "12/1/10 8:26", "2.55", "17850", "United Kingdom");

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
