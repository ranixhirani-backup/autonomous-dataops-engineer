package com.rani.ai_agent.agent.remediation;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.InvestigationService;
import com.rani.ai_agent.agent.planning.PlanApprovalStatus;
import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanRepository;
import com.rani.ai_agent.agent.planning.RemediationPlanningService;
import com.rani.ai_agent.agent.planning.RiskLevel;
import com.rani.ai_agent.agent.verification.VerificationService;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.curated.TransactionType;
import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@ActiveProfiles("test")
class RemediationAndVerificationTest {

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
    private RemediationExecutorService executorService;

    @Autowired
    private RemediationExecutionRepository executionRepository;

    @Autowired
    private VerificationService verificationService;

    @Autowired
    private CuratedRetailTransactionRepository curatedRepository;

    @Autowired
    private QuarantinedRetailRecordRepository quarantinedRepository;

    @Autowired
    private RawRetailRecordRepository rawRetailRecordRepository;

    @Test
    void enforcesApprovalAndExecutesVerifiedRemediationPreservingRawData(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("remediate_cancel.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            for (int i = 1; i <= 5; i++) {
                writeRow(s1, i, "48943" + i, "85048", "ITEM A", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");
            }

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            for (int i = 1; i <= 4; i++) {
                writeRow(s2, i, "53636" + i, "85049", "ITEM B", "2", "12/1/10 8:20", "4.00", "17850", "United Kingdom");
            }
            // 1 / 10 = 10% -> QUARANTINE_RATE WARN -> incident opened
            writeRow(s2, 5, "536369", "85123A", "RETURN NO C", "-3", "12/1/10 8:26", "2.55", "17850", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());
        UUID incidentId = incidentRepository.findByTransformationRunId(transformRun.id()).get(0).id();

        AgentInvestigation investigation = investigationService.investigate(incidentId);
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(incidentId), investigation);
        assertThat(plan.approvalStatus()).isEqualTo(PlanApprovalStatus.PENDING_APPROVAL);

        // Cannot execute without human approval
        assertThatThrownBy(() -> executorService.executeApprovedPlan(plan.id(), "AGENT"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("APPROVED");

        // Human approves via existing IncidentService transition (PLANNED -> REMEDIATING)
        incidentService.transitionStatus(
                incidentId,
                IncidentStatus.REMEDIATING,
                "OPERATOR",
                "Approved safe cancellation reclassification",
                null,
                null
        );

        // ApprovalWorkflowListener executes + verifies synchronously
        Incident resolved = incidentService.getIncident(incidentId);
        assertThat(resolved.status()).isEqualTo(IncidentStatus.RESOLVED);
        assertThat(resolved.resolvedAt()).isNotNull();

        RemediationPlan executedPlan = planRepository.findById(plan.id()).orElseThrow();
        assertThat(executedPlan.approvalStatus()).isEqualTo(PlanApprovalStatus.EXECUTED);

        RemediationExecution execution = executionRepository.findByPlanId(plan.id()).orElseThrow();
        assertThat(execution.status()).isEqualTo(RemediationExecutionStatus.SUCCEEDED);
        assertThat(execution.rowsAffected()).isEqualTo(1L);
        assertThat(execution.verificationPassed()).isTrue();
        assertThat(execution.afterMetricsJson()).contains("\"quarantinedCount\":0");

        // Idempotency guard returns existing execution without duplicating work
        RemediationExecution duplicateCall = executorService.executeApprovedPlan(plan.id(), "AGENT");
        assertThat(duplicateCall.id()).isEqualTo(execution.id());

        // Curated table now has 10 records (9 SALE + 1 CANCELLATION), quarantine has 0, raw remains immutable
        assertThat(curatedRepository.countByTransformationRunId(transformRun.id())).isEqualTo(10L);
        assertThat(quarantinedRepository.countByTransformationRunId(transformRun.id())).isZero();
        assertThat(curatedRepository.countByTransactionType(transformRun.id()))
                .containsEntry(TransactionType.CANCELLATION.name(), 1L);

        List<RawRetailRecord> rawRows = rawRetailRecordRepository.findByRunId(ingestionRun.id(), 20, 0);
        assertThat(rawRows.get(9).invoice()).isEqualTo("536369"); // untouched original invoice!
    }

    @Test
    void recoversMissingDescriptionFailureViaNormalizeFieldsAndVerification(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("normalize_desc.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            for (int i = 1; i <= 8; i++) {
                writeRow(s1, i, "48943" + i, "85048", "CHRISTMAS BALL", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");
            }
            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            // 2 / 10 = 20% missing description -> MISSING_DESCRIPTION_RATE FAIL
            writeRow(s2, 1, "536361", "85048", null, "1", "12/1/10 8:20", "5.00", "17850", "United Kingdom");
            writeRow(s2, 2, "536362", "85048", null, "1", "12/1/10 8:21", "5.00", "17850", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());
        Incident incident = incidentRepository.findByTransformationRunId(transformRun.id()).get(0);
        assertThat(incident.checkName()).isEqualTo("MISSING_DESCRIPTION_RATE");

        AgentInvestigation investigation = investigationService.investigate(incident.id());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(incident.id()), investigation);
        assertThat(plan.actionType()).isEqualTo(RemediationActionType.NORMALIZE_FIELDS);

        incidentService.transitionStatus(incident.id(), IncidentStatus.REMEDIATING, "OPERATOR", "Approved", null, null);

        Incident resolved = incidentService.getIncident(incident.id());
        assertThat(resolved.status()).isEqualTo(IncidentStatus.RESOLVED);
        assertThat(curatedRepository.countMissingDescription(transformRun.id())).isZero();
    }

    @Test
    void marksPlanRejectedWhenHumanEscalatesPlannedIncident(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("reject_plan.xlsx");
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
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(incidentId), investigation);

        incidentService.transitionStatus(
                incidentId,
                IncidentStatus.ESCALATED,
                "OPERATOR",
                "Rejected automated reclassification",
                null,
                null
        );

        RemediationPlan rejected = planRepository.findById(plan.id()).orElseThrow();
        assertThat(rejected.approvalStatus()).isEqualTo(PlanApprovalStatus.REJECTED);
        assertThat(rejected.rejectionReason()).contains("Rejected automated reclassification");
        assertThat(executionRepository.findByPlanId(plan.id())).isEmpty();
    }

    @Test
    void escalatesWhenVerificationFailsBecauseOriginalConditionPersists(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("verify_fail.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s1, 1, "489434", "85048", "ITEM A", "2", "12/1/09 7:45", "5.00", "13085", "United Kingdom");

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s2, 1, "536365", "85123A", "BAD PRICE", "1", "12/1/10 8:26", "0", "17850", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());
        UUID incidentId = incidentRepository.findByTransformationRunId(transformRun.id()).get(0).id();

        AgentInvestigation investigation = investigationService.investigate(incidentId);
        // Simulate an ineffective plan (NORMALIZE_FIELDS) approved on a batch with a 50% ZERO_PRICE_SALE quarantine rate
        Instant now = Instant.now();
        RemediationPlan ineffectivePlan = new RemediationPlan(
                UUID.randomUUID(),
                incidentId,
                investigation.id(),
                RemediationActionType.NORMALIZE_FIELDS,
                PlanApprovalStatus.PENDING_APPROVAL,
                ingestionRun.id(),
                transformRun.id(),
                "Attempt description normalization",
                Map.of(),
                0L,
                RiskLevel.LOW,
                incidentId + ":" + investigation.id() + ":NORMALIZE_FIELDS",
                null,
                null,
                null,
                now,
                now
        );
        planRepository.insert(ineffectivePlan);
        incidentService.transitionStatus(incidentId, IncidentStatus.PLANNED, "AGENT", "Plan created", null, null);
        incidentService.transitionStatus(incidentId, IncidentStatus.REMEDIATING, "OPERATOR", "Approved", null, null);

        Incident finalIncident = incidentService.getIncident(incidentId);
        assertThat(finalIncident.status()).isEqualTo(IncidentStatus.ESCALATED);

        RemediationExecution exec = executionRepository.findByPlanId(ineffectivePlan.id()).orElseThrow();
        assertThat(exec.verificationPassed()).isFalse();
        assertThat(exec.verificationSummary()).contains("Independent verification failed");
    }

    @Test
    void blocksExecutionAndEscalatesWhenBlastRadiusExceeded(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("blast_radius.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            for (int i = 1; i <= 6; i++) {
                writeRow(s1, i, "48943" + i, "85048", "ITEM", "1", "12/1/09 7:45", "5.00", "13085", "United Kingdom");
            }
            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            for (int i = 1; i <= 4; i++) {
                writeRow(s2, i, "53636" + i, "85123A", "NEG", "-1", "12/1/10 8:26", "2.55", "17850", "United Kingdom");
            }
            wb.write(out);
        }

        PipelineRun ingestionRun = ingestionService.ingestSync(workbook);
        TransformationRun transformRun = transformationService.transformSync(ingestionRun.id());
        UUID incidentId = incidentRepository.findByTransformationRunId(transformRun.id()).get(0).id();

        AgentInvestigation investigation = investigationService.investigate(incidentId);
        // 4 out of 10 rows = 40% > maxBlastRadiusRate (25%) -> guardrail must block and escalate
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(incidentId), investigation);
        incidentService.transitionStatus(incidentId, IncidentStatus.REMEDIATING, "OPERATOR", "Approved", null, null);

        Incident finalIncident = incidentService.getIncident(incidentId);
        assertThat(finalIncident.status()).isEqualTo(IncidentStatus.ESCALATED);

        RemediationExecution exec = executionRepository.findByPlanId(plan.id()).orElseThrow();
        assertThat(exec.status()).isEqualTo(RemediationExecutionStatus.ESCALATED);
        assertThat(exec.verificationSummary()).contains("maxBlastRadiusRate");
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
