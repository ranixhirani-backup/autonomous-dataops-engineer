package com.rani.ai_agent.agent.remediation;

import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.InvestigationService;
import com.rani.ai_agent.agent.planning.PlanApprovalStatus;
import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanRepository;
import com.rani.ai_agent.agent.planning.RemediationPlanningService;
import com.rani.ai_agent.agent.planning.RiskLevel;
import com.rani.ai_agent.agent.verification.VerificationService;
import com.rani.ai_agent.api.TransitionIncidentRequest;
import com.rani.ai_agent.config.AgentProperties;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.curated.TransactionType;
import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunRepository;
import com.rani.ai_agent.pipeline.transform.TransformationService;
import com.rani.ai_agent.pipeline.validation.RecordValidator;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class CrossSheetDeduplicationIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private AgentProperties agentProperties;

    @Autowired
    private IngestionService ingestionService;

    @Autowired
    private TransformationService transformationService;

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
    private DeduplicationPreviewRepository previewRepository;

    @Autowired
    private DeduplicatedAuditRepository auditRepository;

    @Autowired
    private DeduplicationService deduplicationService;

    @Autowired
    private VerificationService verificationService;

    @Autowired
    private PipelineRunRepository pipelineRunRepository;

    @Autowired
    private RawRetailRecordRepository rawRetailRecordRepository;

    @Autowired
    private TransformationRunRepository transformationRunRepository;

    @Autowired
    private CuratedRetailTransactionRepository curatedRepository;

    @Autowired
    private QuarantinedRetailRecordRepository quarantinedRepository;

    @Autowired
    private RecordValidator recordValidator;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private JdbcClient jdbcClient;

    @Test
    void executesFullPreviewBoundDeduplicationWithAuditTrailAndVerification(@TempDir Path tempDir) throws Exception {
        BatchContext ctx = createStandardOverlapBatch(tempDir, "full_dedup.xlsx");

        // Trigger agent triage for our OPEN incident
        mockMvc.perform(post("/api/agent/incidents/{id}/investigate", ctx.incidentId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.incident.status").value("PLANNED"))
                .andExpect(jsonPath("$.plan.actionType").value("DEDUPLICATE_BATCH"))
                .andExpect(jsonPath("$.plan.estimatedAffectedRows").value(2));

        RemediationPlan plan = planRepository.findLatestByIncidentId(ctx.incidentId()).orElseThrow();
        DeduplicationPreview preview = previewRepository.findByPlanId(plan.id()).orElseThrow();

        // Preview endpoint returns complete preview
        mockMvc.perform(get("/api/agent/plans/{planId}/preview", plan.id()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.scope").value("CROSS_SHEET_OVERLAP"))
                .andExpect(jsonPath("$.previewVersion").value(1))
                .andExpect(jsonPath("$.deletionCount").value(2))
                .andExpect(jsonPath("$.sameSheetPreservedCount").value(1));

        // Approve with exact previewId & previewVersion via existing transition endpoint
        String approveJson = objectMapper.writeValueAsString(new TransitionIncidentRequest(
                IncidentStatus.REMEDIATING,
                "OPERATOR",
                "Approved CROSS_SHEET_OVERLAP preview v1",
                null,
                null,
                preview.id(),
                preview.previewVersion()
        ));
        mockMvc.perform(post("/api/incidents/{id}/transition", ctx.incidentId())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(approveJson))
                .andExpect(status().isOk());

        // Incident transitions through VERIFYING to RESOLVED
        Incident finalIncident = incidentService.getIncident(ctx.incidentId());
        assertThat(finalIncident.status()).isEqualTo(IncidentStatus.RESOLVED);

        RemediationPlan executedPlan = planRepository.findById(plan.id()).orElseThrow();
        assertThat(executedPlan.approvalStatus()).isEqualTo(PlanApprovalStatus.EXECUTED);
        assertThat(executedPlan.approvedPreviewId()).isEqualTo(preview.id());
        assertThat(executedPlan.approvedPreviewVersion()).isEqualTo(1);
        assertThat(executedPlan.approvedPreviewFingerprint()).isEqualTo(preview.eligibleFingerprint());

        RemediationExecution exec = executionRepository.findByPlanId(plan.id()).orElseThrow();
        assertThat(exec.status()).isEqualTo(RemediationExecutionStatus.SUCCEEDED);
        assertThat(exec.rowsAffected()).isEqualTo(2L);
        assertThat(exec.verificationPassed()).isTrue();

        // Independent DB state checks: 15 raw untouched, 13 curated remaining (was 15, deleted 2), 0 cross-sheet, 1 same-sheet repeat intact, 1 diff desc intact
        assertThat(rawRetailRecordRepository.countByRunId(ctx.ingestionRunId())).isEqualTo(15L);
        assertThat(curatedRepository.countByTransformationRunId(ctx.transformRunId())).isEqualTo(13L);
        assertThat(curatedRepository.countCrossSheetExactDuplicates(ctx.transformRunId())).isZero();
        assertThat(curatedRepository.countSameSheetRepetitions(ctx.transformRunId())).isEqualTo(1L);
        assertThat(curatedRepository.countDifferingDescriptionGroups(ctx.transformRunId())).isEqualTo(1L);

        // Audit records persisted with full row snapshot
        List<DeduplicatedAuditRecord> audits = auditRepository.findByPlanId(plan.id());
        assertThat(audits).hasSize(2);
        assertThat(audits).allSatisfy(audit -> {
            assertThat(audit.executionId()).isEqualTo(exec.id());
            assertThat(audit.previewId()).isEqualTo(preview.id());
            assertThat(audit.retainedSheetName()).isEqualTo("Year 2009-2010");
            assertThat(audit.deletedSheetName()).isEqualTo("Year 2010-2011");
            assertThat(audit.retainedCuratedId()).isLessThan(audit.deletedCuratedId());
            assertThat(audit.rowSnapshotJson()).contains("\"sheetName\":\"Year 2010-2011\"", "\"invoice\"");
        });

        mockMvc.perform(get("/api/agent/plans/{planId}/audits", plan.id()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));
    }

    @Test
    void rejectsStalePreviewOnApprovalWhenPreviewWasRefreshed(@TempDir Path tempDir) throws Exception {
        BatchContext ctx = createStandardOverlapBatch(tempDir, "stale_approval.xlsx");
        AgentInvestigation inv = investigationService.investigate(ctx.incidentId());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(ctx.incidentId()), inv);
        DeduplicationPreview v1 = previewRepository.findByPlanId(plan.id()).orElseThrow();

        // Preview gets refreshed to v2 before operator clicks approve on stale v1 payload
        mockMvc.perform(post("/api/agent/plans/{planId}/preview/refresh", plan.id()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.previewVersion").value(2));

        String staleApproveJson = objectMapper.writeValueAsString(new TransitionIncidentRequest(
                IncidentStatus.REMEDIATING,
                "OPERATOR",
                "Approving old v1",
                null,
                null,
                v1.id(),
                1
        ));
        mockMvc.perform(post("/api/incidents/{id}/transition", ctx.incidentId())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(staleApproveJson))
                .andExpect(status().isConflict());

        assertThat(incidentService.getIncident(ctx.incidentId()).status()).isEqualTo(IncidentStatus.PLANNED);
        assertThat(curatedRepository.countByTransformationRunId(ctx.transformRunId())).isEqualTo(15L);
        assertThat(auditRepository.countByPlanId(plan.id())).isZero();
    }

    @Test
    void rejectsExecutionAndEscalatesWhenUnderlyingRecordsChangeAfterPreview(@TempDir Path tempDir) throws Exception {
        BatchContext ctx = createStandardOverlapBatch(tempDir, "drifted_records.xlsx");
        AgentInvestigation inv = investigationService.investigate(ctx.incidentId());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(ctx.incidentId()), inv);
        DeduplicationPreview preview = previewRepository.findByPlanId(plan.id()).orElseThrow();

        // Mutate an eligible row before execution runs
        curatedRepository.deleteByIds(List.of(preview.deletedIds().get(0)));
        assertThat(curatedRepository.countByTransformationRunId(ctx.transformRunId())).isEqualTo(14L);

        String approveJson = objectMapper.writeValueAsString(new TransitionIncidentRequest(
                IncidentStatus.REMEDIATING,
                "OPERATOR",
                "Approved stale batch",
                null,
                null,
                preview.id(),
                preview.previewVersion()
        ));
        mockMvc.perform(post("/api/incidents/{id}/transition", ctx.incidentId())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(approveJson))
                .andExpect(status().isOk());

        Incident finalIncident = incidentService.getIncident(ctx.incidentId());
        assertThat(finalIncident.status()).isEqualTo(IncidentStatus.ESCALATED);

        RemediationExecution exec = executionRepository.findByPlanId(plan.id()).orElseThrow();
        assertThat(exec.status()).isEqualTo(RemediationExecutionStatus.ESCALATED);
        assertThat(exec.verificationSummary()).contains("changed after preview generation");
        // No extra deletion or audit row written
        assertThat(curatedRepository.countByTransformationRunId(ctx.transformRunId())).isEqualTo(14L);
        assertThat(auditRepository.countByPlanId(plan.id())).isZero();
    }

    @Test
    void rejectsDeduplicationWhenHumanRejectsPlannedIncident(@TempDir Path tempDir) throws Exception {
        BatchContext ctx = createStandardOverlapBatch(tempDir, "human_reject.xlsx");
        AgentInvestigation inv = investigationService.investigate(ctx.incidentId());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(ctx.incidentId()), inv);

        String rejectJson = objectMapper.writeValueAsString(new TransitionIncidentRequest(
                IncidentStatus.ESCALATED,
                "OPERATOR",
                "Rejected automated deduplication during freeze window",
                null,
                null
        ));
        mockMvc.perform(post("/api/incidents/{id}/transition", ctx.incidentId())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(rejectJson))
                .andExpect(status().isOk());

        assertThat(incidentService.getIncident(ctx.incidentId()).status()).isEqualTo(IncidentStatus.ESCALATED);
        assertThat(planRepository.findById(plan.id()).orElseThrow().approvalStatus()).isEqualTo(PlanApprovalStatus.REJECTED);
        assertThat(executionRepository.findByPlanId(plan.id())).isEmpty();
        assertThat(curatedRepository.countByTransformationRunId(ctx.transformRunId())).isEqualTo(15L);
    }

    @Test
    void rollsBackAuditAndCuratedDeletionsOnMidTransactionFailure(@TempDir Path tempDir) throws Exception {
        BatchContext ctx = createStandardOverlapBatch(tempDir, "rollback_tx.xlsx");
        AgentInvestigation inv = investigationService.investigate(ctx.incidentId());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(ctx.incidentId()), inv);
        DeduplicationPreview preview = previewRepository.findByPlanId(plan.id()).orElseThrow();

        // Approve plan first so ApprovalWorkflowListener ignores PLANNED -> REMEDIATING
        Instant now = Instant.now();
        planRepository.updateApprovalWithPreview(
                plan.id(),
                PlanApprovalStatus.APPROVED,
                "OPERATOR",
                now,
                null,
                preview.id(),
                preview.previewVersion(),
                preview.eligibleFingerprint(),
                now
        );

        // Execute real deleteByIds SQL inside transaction, then fail before commit to verify full rollback
        CuratedRetailTransactionRepository failingCuratedRepo = new CuratedRetailTransactionRepository(jdbcTemplate, jdbcClient) {
            @Override
            public int deleteByIds(List<Long> ids) {
                super.deleteByIds(ids);
                throw new RuntimeException("Simulated database outage after delete");
            }
        };

        RemediationExecutorService failingExecutor = new RemediationExecutorService(
                agentProperties,
                incidentService,
                planRepository,
                executionRepository,
                previewRepository,
                auditRepository,
                deduplicationService,
                pipelineRunRepository,
                rawRetailRecordRepository,
                transformationRunRepository,
                failingCuratedRepo,
                quarantinedRepository,
                recordValidator,
                ingestionService,
                transformationService,
                transactionManager,
                objectMapper
        );

        incidentService.transitionStatus(ctx.incidentId(), IncidentStatus.REMEDIATING, "OPERATOR", "Approved manually", null, null);

        RemediationExecution result = failingExecutor.executeApprovedPlan(plan.id(), "OPERATOR");
        assertThat(result.status()).isEqualTo(RemediationExecutionStatus.FAILED);
        assertThat(result.rowsAffected()).isZero();
        assertThat(incidentService.getIncident(ctx.incidentId()).status()).isEqualTo(IncidentStatus.ESCALATED);

        // Both audit rows AND curated rows MUST be completely restored by transaction rollback
        assertThat(auditRepository.countByPlanId(plan.id())).isZero();
        assertThat(curatedRepository.countByTransformationRunId(ctx.transformRunId())).isEqualTo(15L);
    }

    @Test
    void handlesRetriesAndConcurrentExecutionIdempotently(@TempDir Path tempDir) throws Exception {
        BatchContext ctx = createStandardOverlapBatch(tempDir, "concurrent_dedup.xlsx");
        AgentInvestigation inv = investigationService.investigate(ctx.incidentId());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(ctx.incidentId()), inv);
        DeduplicationPreview preview = previewRepository.findByPlanId(plan.id()).orElseThrow();

        // Bind approval & transition to REMEDIATING without firing listener (approve BEFORE transition so findPending is empty)
        Instant now = Instant.now();
        planRepository.updateApprovalWithPreview(
                plan.id(), PlanApprovalStatus.APPROVED, "OPERATOR", now, null,
                preview.id(), preview.previewVersion(), preview.eligibleFingerprint(), now
        );
        incidentService.transitionStatus(ctx.incidentId(), IncidentStatus.REMEDIATING, "OPERATOR", "Concurrent test", null, null);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<RemediationExecution>> tasks = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            final int workerIdx = i;
            tasks.add(() -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                return executorService.executeApprovedPlan(plan.id(), "WORKER-" + workerIdx);
            });
        }
        List<Future<RemediationExecution>> futures = List.of(pool.submit(tasks.get(0)), pool.submit(tasks.get(1)));
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();

        RemediationExecution first = futures.get(0).get(10, TimeUnit.SECONDS);
        RemediationExecution second = futures.get(1).get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        assertThat(first.id()).isEqualTo(second.id());
        assertThat(first.status()).isEqualTo(RemediationExecutionStatus.SUCCEEDED);
        assertThat(first.rowsAffected()).isEqualTo(2L);

        // Sequential retry is also strictly idempotent
        RemediationExecution retry = executorService.executeApprovedPlan(plan.id(), "RETRY-CALLER");
        assertThat(retry.id()).isEqualTo(first.id());

        assertThat(auditRepository.countByPlanId(plan.id())).isEqualTo(2L);
        assertThat(curatedRepository.countByTransformationRunId(ctx.transformRunId())).isEqualTo(13L);
    }

    @Test
    void escalatesVerificationFailureWhenPostDeduplicationInvariantsFail(@TempDir Path tempDir) throws Exception {
        BatchContext ctx = createStandardOverlapBatch(tempDir, "verify_fail_dedup.xlsx");
        AgentInvestigation inv = investigationService.investigate(ctx.incidentId());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(ctx.incidentId()), inv);
        DeduplicationPreview preview = previewRepository.findByPlanId(plan.id()).orElseThrow();

        // Simulate execution that moved incident to VERIFYING while a same-sheet repetition was accidentally removed
        // OR where cross-sheet duplicates still remain (here: no rows deleted at all even though preview expected 2)
        Instant now = Instant.now();
        planRepository.updateApprovalWithPreview(
                plan.id(), PlanApprovalStatus.EXECUTED, "OPERATOR", now, null,
                preview.id(), preview.previewVersion(), preview.eligibleFingerprint(), now
        );
        String beforeJson = objectMapper.writeValueAsString(Map.of(
                "curatedCount", 15L,
                "totalQuantity", 29L,
                "totalLineAmount", "143.0000",
                "sameSheetRepeatCount", 1L,
                "rawCount", 15L
        ));
        RemediationExecution fakeExec = new RemediationExecution(
                UUID.randomUUID(),
                plan.id(),
                ctx.incidentId(),
                RemediationActionType.DEDUPLICATE_BATCH,
                RemediationExecutionStatus.SUCCEEDED,
                0L,
                ctx.ingestionRunId(),
                ctx.transformRunId(),
                beforeJson,
                null,
                null,
                "Simulated incomplete execution",
                "OPERATOR",
                now,
                now
        );
        executionRepository.insert(fakeExec);
        incidentService.transitionStatus(ctx.incidentId(), IncidentStatus.REMEDIATING, "OPERATOR", "Approved", null, null);
        incidentService.transitionStatus(ctx.incidentId(), IncidentStatus.VERIFYING, "AGENT", "Verifying", null, null);

        VerificationService.VerificationOutcome outcome = verificationService.verify(
                incidentService.getIncident(ctx.incidentId()),
                planRepository.findById(plan.id()).orElseThrow(),
                fakeExec
        );

        assertThat(outcome.passed()).isFalse();
        assertThat(outcome.summary()).contains("crossSheetExactDuplicateCount=2");
        assertThat(incidentService.getIncident(ctx.incidentId()).status()).isEqualTo(IncidentStatus.ESCALATED);
    }

    private BatchContext createStandardOverlapBatch(Path tempDir, String filename) throws Exception {
        Path workbook = tempDir.resolve(filename);
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            // 7 baseline rows
            for (int i = 1; i <= 7; i++) {
                writeRow(s1, i, "48940" + i, "8500" + i, "BASE " + i, "2", "12/1/09 8:00", "5.00", "1300" + i, "United Kingdom");
            }
            // Differing description row across sheets (must NOT be deleted)
            writeRow(s1, 8, "554084", "23298", "BUNTING BLUE", "1", "12/5/10 10:00", "4.00", "12909", "United Kingdom");
            // Same-sheet repeat (2 identical rows on Sheet 1 -> must BOTH stay)
            writeRow(s1, 9, "489900", "21000", "SAME SHEET", "2", "12/1/09 9:10", "5.00", "14001", "United Kingdom");
            writeRow(s1, 10, "489900", "21000", "SAME SHEET", "2", "12/1/09 9:10", "5.00", "14001", "United Kingdom");
            // 2 genuine cross-sheet overlap canonical rows on Sheet 1
            writeRow(s1, 11, "536500", "22000", "OVERLAP A", "2", "12/1/10 11:00", "5.00", "15000", "United Kingdom");
            writeRow(s1, 12, "536501", "22001", "OVERLAP B", "3", "12/1/10 11:05", "5.00", "15001", "United Kingdom");

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            // Differing description on Sheet 2
            writeRow(s2, 1, "554084", "23298", "BUNTING RED", "1", "12/5/10 10:00", "4.00", "12909", "United Kingdom");
            // 2 redundant cross-sheet copies on Sheet 2 (2 / 14 = 14.3% < 25% guardrail)
            writeRow(s2, 2, "536500", "22000", "OVERLAP A", "2", "12/1/10 11:00", "5.00", "15000", "United Kingdom");
            writeRow(s2, 3, "536501", "22001", "OVERLAP B", "3", "12/1/10 11:05", "5.00", "15001", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ing = ingestionService.ingestSync(workbook);
        TransformationRun tr = transformationService.transformSync(ing.id());
        Incident incident = incidentService.openIncident(
                IncidentType.QUALITY_CHECK_FAILURE,
                IncidentSeverity.MEDIUM,
                ing.id(),
                tr.id(),
                null,
                "Cross-sheet exact duplicate overlap",
                "2 cross-sheet overlap duplicates detected across Year 2009-2010 and Year 2010-2011",
                "OPERATOR",
                null
        );
        return new BatchContext(ing.id(), tr.id(), incident.id());
    }

    private static void writeRow(Sheet sheet, int rowIdx, String... values) {
        Row row = sheet.createRow(rowIdx);
        for (int i = 0; i < values.length; i++) {
            if (values[i] != null) {
                row.createCell(i).setCellValue(values[i]);
            }
        }
    }

    private record BatchContext(UUID ingestionRunId, UUID transformRunId, UUID incidentId) {
    }
}
