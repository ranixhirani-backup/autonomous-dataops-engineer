package com.rani.ai_agent.api;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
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
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class AgentEndToEndIntegrationTest {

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

    @Autowired
    private CuratedRetailTransactionRepository curatedRepository;

    @Test
    void executesFullAutonomousFlowWithHumanApprovalViaExistingApi(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("e2e_agent_retail.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            for (int i = 1; i <= 8; i++) {
                writeRow(s1, i, "48943" + i, "85048", "CHRISTMAS BALL", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");
            }
            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s2, 1, "536361", "85048", null, "1", "12/1/10 8:20", "5.00", "17850", "United Kingdom");
            writeRow(s2, 2, "536362", "85048", null, "1", "12/1/10 8:21", "5.00", "17850", "United Kingdom");
            wb.write(out);
        }

        // 1. Pipeline detects MISSING_DESCRIPTION_RATE FAIL -> opens incident automatically
        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());
        UUID incidentId = incidentRepository.findByTransformationRunId(transformRun.id()).get(0).id();

        // 2. Agent picks up OPEN incident -> investigates -> plans NORMALIZE_FIELDS -> PLANNED
        mockMvc.perform(post("/api/agent/triage-open"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.incident.id == '" + incidentId + "')].incident.status").value("PLANNED"))
                .andExpect(jsonPath("$[?(@.incident.id == '" + incidentId + "')].plan.actionType").value("NORMALIZE_FIELDS"))
                .andExpect(jsonPath("$[?(@.incident.id == '" + incidentId + "')].plan.approvalStatus").value("PENDING_APPROVAL"));

        // 3. Human approves via EXISTING /api/incidents/{id}/transition endpoint (PLANNED -> REMEDIATING)
        String approvePayload = objectMapper.writeValueAsString(new TransitionIncidentRequest(
                IncidentStatus.REMEDIATING,
                "OPERATOR",
                "Approved description normalization plan",
                null,
                null
        ));
        mockMvc.perform(post("/api/incidents/{id}/transition", incidentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(approvePayload))
                .andExpect(status().isOk());

        // 4. Verify incident is now RESOLVED with full audit timeline & agent execution/verification state
        mockMvc.perform(get("/api/agent/incidents/{id}", incidentId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.incident.status").value("RESOLVED"))
                .andExpect(jsonPath("$.investigation.status").value("COMPLETED"))
                .andExpect(jsonPath("$.plan.approvalStatus").value("EXECUTED"))
                .andExpect(jsonPath("$.executions[0].status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.executions[0].rowsAffected").value(2))
                .andExpect(jsonPath("$.executions[0].verificationPassed").value(true));

        mockMvc.perform(get("/api/incidents/{id}/events", incidentId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.eventType == 'DETECTED')]").exists())
                .andExpect(jsonPath("$[?(@.eventType == 'INVESTIGATION_NOTE')]").exists())
                .andExpect(jsonPath("$[?(@.eventType == 'PLAN_PROPOSED')]").exists())
                .andExpect(jsonPath("$[?(@.eventType == 'REMEDIATION_EXECUTED')]").exists())
                .andExpect(jsonPath("$[?(@.eventType == 'VERIFICATION_RESULT')]").exists())
                .andExpect(jsonPath("$[?(@.eventType == 'RESOLVED')]").exists());

        assertThat(curatedRepository.countMissingDescription(transformRun.id())).isZero();
    }

    @Test
    void returnsNotFoundForUnknownAgentIncident() throws Exception {
        mockMvc.perform(get("/api/agent/incidents/{id}", UUID.randomUUID()))
                .andExpect(status().isNotFound());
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
