package com.rani.ai_agent.agent.planning;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.agent.AgentLlmClient;
import com.rani.ai_agent.agent.AgentMode;
import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.InvestigationService;
import com.rani.ai_agent.agent.remediation.DeduplicationService;
import com.rani.ai_agent.agent.tools.DataOpsInvestigationTools;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEventType;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunRepository;
import com.rani.ai_agent.pipeline.transform.TransformationService;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SpringBootTest
@ActiveProfiles("test")
class RemediationPlanningServiceTest {

    @Autowired
    private IngestionService ingestionService;

    @Autowired
    private TransformationService transformationService;

    @Autowired
    private IncidentRepository incidentRepository;

    @Autowired
    private IncidentService incidentService;

    @Autowired
    private InvestigationService investigationService;

    @Autowired
    private RemediationPlanningService planningService;

    @Autowired
    private RemediationPlanRepository planRepository;

    @Autowired
    private DeduplicationService deduplicationService;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private RemediationPlanValidator validator;

    @Autowired
    private TransformationRunRepository transformationRunRepository;

    @Autowired
    private DataOpsInvestigationTools tools;

    @Autowired
    private MockRemediationPlanner mockPlanner;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createsPendingApprovalPlanAndTransitionsIncidentToPlanned(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("plan_cancellations.xlsx");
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
        UUID incidentId = incidentRepository.findByTransformationRunId(transformRun.id()).get(0).id();

        AgentInvestigation investigation = investigationService.investigate(incidentId);
        Incident investigating = incidentService.getIncident(incidentId);

        RemediationPlan plan = planningService.createPlan(investigating, investigation);

        assertThat(plan.actionType()).isEqualTo(RemediationActionType.MARK_CANCELLATION_TYPE);
        assertThat(plan.approvalStatus()).isEqualTo(PlanApprovalStatus.PENDING_APPROVAL);
        assertThat(plan.targetTransformationRunId()).isEqualTo(transformRun.id());
        assertThat(planRepository.findPendingByIncidentId(incidentId)).isPresent();

        Incident planned = incidentService.getIncident(incidentId);
        assertThat(planned.status()).isEqualTo(IncidentStatus.PLANNED);
        assertThat(incidentService.getTimeline(incidentId))
                .anyMatch(e -> e.eventType() == IncidentEventType.PLAN_PROPOSED);
    }

    @Test
    void rejectsUnsafePlanParametersAndFallsBackToEscalation(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("unsafe_plan.xlsx");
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

        AgentInvestigation investigation = investigationService.investigate(incidentId);
        Incident investigating = incidentService.getIncident(incidentId);

        AgentLlmClient unsafeGemini = mock(AgentLlmClient.class);
        when(unsafeGemini.mode()).thenReturn(AgentMode.GEMINI);
        when(unsafeGemini.callStructured(anyString(), anyString(), any(), anyList()))
                .thenReturn(new AgentLlmClient.ModelCallResult<>(
                        new ModelPlanDraft(
                                RemediationActionType.NORMALIZE_FIELDS,
                                "Run custom SQL fix",
                                Map.of("query", "DELETE FROM curated_retail_transaction;"),
                                1L,
                                RiskLevel.HIGH
                        ),
                        "{}",
                        AgentMode.GEMINI,
                        "gemini-2.5-flash"
                ));

        RemediationPlanningService guardedService = new RemediationPlanningService(
                incidentService,
                planRepository,
                validator,
                transformationRunRepository,
                tools,
                unsafeGemini,
                mockPlanner,
                deduplicationService,
                transactionManager,
                objectMapper
        );

        RemediationPlan plan = guardedService.createPlan(investigating, investigation);

        assertThat(plan.actionType()).isEqualTo(RemediationActionType.ESCALATE_TO_HUMAN);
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
