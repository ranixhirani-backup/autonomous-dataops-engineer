package com.rani.ai_agent.agent.investigation;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.agent.AgentLlmClient;
import com.rani.ai_agent.agent.AgentMode;
import com.rani.ai_agent.agent.AgentModelException;
import com.rani.ai_agent.agent.tools.DataOpsInvestigationTools;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import com.rani.ai_agent.incident.service.IncidentService;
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
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SpringBootTest
@ActiveProfiles("test")
class InvestigationServiceTest {

    @Autowired
    private InvestigationService investigationService;

    @Autowired
    private IncidentService incidentService;

    @Autowired
    private IncidentRepository incidentRepository;

    @Autowired
    private AgentInvestigationRepository investigationRepository;

    @Autowired
    private IngestionService ingestionService;

    @Autowired
    private TransformationService transformationService;

    @Autowired
    private DataOpsInvestigationTools tools;

    @Autowired
    private MockInvestigationAnalyzer mockAnalyzer;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void investigatesRealPipelineIncidentAndSeparatesObservedFactsFromHypothesis(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("investigate_test.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s1, 1, "489434", "85048", "ITEM A", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s2, 1, "536365", "85123A", "RETURN NO C", "-3", "12/1/10 8:26", "2.55", "17850", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());

        List<Incident> incidents = incidentRepository.findByTransformationRunId(transformRun.id());
        assertThat(incidents).hasSize(1);
        UUID incidentId = incidents.get(0).id();

        AgentInvestigation investigation = investigationService.investigate(incidentId);

        assertThat(investigation.status()).isEqualTo(InvestigationStatus.COMPLETED);
        assertThat(investigation.mode()).isEqualTo(AgentMode.MOCK);
        assertThat(investigation.confidence()).isEqualTo(ConfidenceLevel.HIGH);
        assertThat(investigation.observedFactsJson()).contains("NEGATIVE_SALE_QUANTITY");
        assertThat(investigation.probableRootCause()).contains("negative-quantity");
        assertThat(investigation.supportingEvidence()).isNotEmpty();
        assertThat(investigation.alternativeExplanations()).isNotEmpty();
        assertThat(investigation.recommendedNextSteps()).isNotEmpty();

        Incident updated = incidentService.getIncident(incidentId);
        assertThat(updated.status()).isEqualTo(IncidentStatus.INVESTIGATING);
        assertThat(incidentService.getTimeline(incidentId))
                .anyMatch(e -> e.eventType() == IncidentEventType.INVESTIGATION_NOTE);
        assertThat(investigationRepository.findLatestByIncidentId(incidentId)).isPresent();
    }

    @Test
    void escalatesWhenManualIncidentHasInsufficientPipelineEvidence() {
        Incident manual = incidentService.openIncident(
                IncidentType.MANUAL,
                IncidentSeverity.LOW,
                null,
                null,
                null,
                "Ambiguous manual ticket",
                "Something looked weird yesterday",
                "OPERATOR",
                null
        );

        AgentInvestigation investigation = investigationService.investigate(manual.id());

        assertThat(investigation.status()).isEqualTo(InvestigationStatus.INSUFFICIENT_EVIDENCE);
        assertThat(investigation.confidence()).isEqualTo(ConfidenceLevel.LOW);
        assertThat(incidentService.getIncident(manual.id()).status()).isEqualTo(IncidentStatus.ESCALATED);
    }

    @Test
    void escalatesGracefullyWhenGeminiApiFails(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("gemini_fail.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s1, 1, "489434", "85048", "ITEM A", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s2, 1, "536365", "85123A", "BAD", "1", "12/1/10 8:26", "0", "17850", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());
        UUID incidentId = incidentRepository.findByTransformationRunId(transformRun.id()).get(0).id();

        AgentLlmClient failingGeminiClient = mock(AgentLlmClient.class);
        when(failingGeminiClient.mode()).thenReturn(AgentMode.GEMINI);
        when(failingGeminiClient.modelName()).thenReturn("gemini-2.5-flash");
        when(failingGeminiClient.callStructured(anyString(), anyString(), any(), anyList()))
                .thenThrow(new AgentModelException("503 Service Unavailable", true));

        InvestigationService serviceWithFailingGemini = new InvestigationService(
                incidentService,
                tools,
                investigationRepository,
                failingGeminiClient,
                mockAnalyzer,
                objectMapper
        );

        AgentInvestigation investigation = serviceWithFailingGemini.investigate(incidentId);

        assertThat(investigation.status()).isEqualTo(InvestigationStatus.FAILED);
        assertThat(investigation.probableRootCause()).contains("503 Service Unavailable");
        assertThat(incidentService.getIncident(incidentId).status()).isEqualTo(IncidentStatus.ESCALATED);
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
