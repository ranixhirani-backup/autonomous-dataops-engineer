package com.rani.ai_agent.agent.remediation;

import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.investigation.InvestigationService;
import com.rani.ai_agent.agent.planning.PlanApprovalStatus;
import com.rani.ai_agent.agent.planning.RemediationActionType;
import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.agent.planning.RemediationPlanningService;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentSeverity;
import com.rani.ai_agent.incident.model.IncidentStatus;
import com.rani.ai_agent.incident.model.IncidentType;
import com.rani.ai_agent.incident.service.IncidentService;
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
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@ActiveProfiles("test")
class DeduplicationServiceTest {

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
    private DeduplicationService deduplicationService;

    @Autowired
    private DeduplicationPreviewRepository previewRepository;

    @Autowired
    private CuratedRetailTransactionRepository curatedRepository;

    @Test
    void separatesCrossSheetOverlapsFromSameSheetRepeatsAndDifferingDescriptions(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("three_categories.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            // 1. Standalone unique rows
            for (int i = 1; i <= 5; i++) {
                writeRow(s1, i, "48940" + i, "8500" + i, "BASE ITEM " + i, "1", "12/1/09 8:00", "2.00", "1300" + i, "United Kingdom");
            }
            // 2. Category A: Differing descriptions (same 8 attrs across sheets, different description -> NOT duplicate)
            writeRow(s1, 6, "554084", "23298", "BUNTING BLUE", "3", "12/5/10 10:00", "4.95", "12909", "United Kingdom");
            // 3. Category B1: Same-sheet only repeat (two identical rows on Year 2009-2010 -> PRESERVE BOTH)
            writeRow(s1, 7, "489900", "21000", "SAME SHEET REPEAT", "4", "12/1/09 9:10", "1.50", "14001", "United Kingdom");
            writeRow(s1, 8, "489900", "21000", "SAME SHEET REPEAT", "4", "12/1/09 9:10", "1.50", "14001", "United Kingdom");
            // 4. Category C1: Multi-copy cross-sheet overlap (2 copies on S1, 2 copies on S2 -> delete ONLY S2's 2 copies)
            writeRow(s1, 9, "536500", "22000", "MULTI CROSS", "2", "12/1/10 11:00", "3.00", "15000", "United Kingdom");
            writeRow(s1, 10, "536500", "22000", "MULTI CROSS", "2", "12/1/10 11:00", "3.00", "15000", "United Kingdom");
            // 5. Category C2: Cross-sheet overlap with null description & null customer_id (tests COALESCE semantics)
            writeRow(s1, 11, "536600", "22001", null, "5", "12/2/10 12:00", "4.00", null, "United Kingdom");

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            // Category A match on Sheet 2 with differing description
            writeRow(s2, 1, "554084", "23298", "BUNTING SPOTTY", "3", "12/5/10 10:00", "4.95", "12909", "United Kingdom");
            // Category C1 duplicates on Sheet 2
            writeRow(s2, 2, "536500", "22000", "MULTI CROSS", "2", "12/1/10 11:00", "3.00", "15000", "United Kingdom");
            writeRow(s2, 3, "536500", "22000", "MULTI CROSS", "2", "12/1/10 11:00", "3.00", "15000", "United Kingdom");
            // Category C2 duplicate on Sheet 2 (null description + null customer_id)
            writeRow(s2, 4, "536600", "22001", null, "5", "12/2/10 12:00", "4.00", null, "United Kingdom");
            wb.write(out);
        }

        PipelineRun ing = ingestionService.ingestSync(workbook);
        TransformationRun tr = transformationService.transformSync(ing.id());

        assertThat(curatedRepository.countByTransformationRunId(tr.id())).isEqualTo(15L);
        assertThat(curatedRepository.countCrossSheetExactDuplicates(tr.id())).isEqualTo(3L);
        // 1 from standalone same-sheet pair (rows 7-8) + 1 canonical-sheet repeat (rows 9-10) = 2
        assertThat(curatedRepository.countSameSheetRepetitions(tr.id())).isEqualTo(2L);
        assertThat(curatedRepository.countDifferingDescriptionGroups(tr.id())).isEqualTo(1L);

        Incident incident = incidentService.openIncident(
                IncidentType.QUALITY_CHECK_FAILURE,
                IncidentSeverity.MEDIUM,
                ing.id(),
                tr.id(),
                null,
                "Cross-sheet duplicate overlap detected",
                "3 redundant cross-sheet copies under 9-attribute business key",
                "OPERATOR",
                null
        );

        AgentInvestigation investigation = investigationService.investigate(incident.id());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(incident.id()), investigation);

        assertThat(plan.actionType()).isEqualTo(RemediationActionType.DEDUPLICATE_BATCH);
        assertThat(plan.estimatedAffectedRows()).isEqualTo(3L);
        assertThat(plan.parameters()).containsEntry("scope", "CROSS_SHEET_OVERLAP");

        DeduplicationPreview preview = previewRepository.findByPlanId(plan.id()).orElseThrow();
        assertThat(preview.scope()).isEqualTo(DeduplicationScope.CROSS_SHEET_OVERLAP);
        assertThat(preview.previewVersion()).isEqualTo(1);
        assertThat(preview.deletionCount()).isEqualTo(3L);
        assertThat(preview.retainedCount()).isEqualTo(3L);
        assertThat(preview.sameSheetPreservedCount()).isEqualTo(2L);
        // Deleted qty = 2 + 2 + 5 = 9; Deleted line_total = (2*3) + (2*3) + (5*4) = 6 + 6 + 20 = 32.0000
        assertThat(preview.quantityImpact()).isEqualByComparingTo(new BigDecimal("9.0000"));
        assertThat(preview.lineTotalImpact()).isEqualByComparingTo(new BigDecimal("32.0000"));
        assertThat(preview.affectedSheets()).containsExactly("Year 2009-2010", "Year 2010-2011");
        assertThat(preview.samplePairs()).hasSize(3);
        assertThat(preview.samplePairs()).allSatisfy(pair -> {
            assertThat(pair.retainedCuratedId()).isLessThan(pair.deletedCuratedId());
            assertThat(pair.retainedSheetName()).isEqualTo("Year 2009-2010");
            assertThat(pair.deletedSheetName()).isEqualTo("Year 2010-2011");
        });

        // Refresh preview bumps version cleanly without losing plan linkage
        DeduplicationPreview refreshed = deduplicationService.refreshPreview(plan.id());
        assertThat(refreshed.previewVersion()).isEqualTo(2);
        assertThat(refreshed.eligibleFingerprint()).isEqualTo(preview.eligibleFingerprint());
    }

    @Test
    void doesNotProposeDeduplicationWhenOnlySameSheetOrDifferingDescriptionDuplicatesExist(@TempDir Path tempDir) throws Exception {
        Path workbook = tempDir.resolve("no_cross_sheet.xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook(); OutputStream out = Files.newOutputStream(workbook)) {
            Sheet s1 = wb.createSheet("Year 2009-2010");
            writeRow(s1, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s1, 1, "489900", "21000", "SAME SHEET", "4", "12/1/09 9:10", "1.50", "14001", "United Kingdom");
            writeRow(s1, 2, "489900", "21000", "SAME SHEET", "4", "12/1/09 9:10", "1.50", "14001", "United Kingdom");
            writeRow(s1, 3, "554084", "23298", "DESC A", "3", "12/5/10 10:00", "4.95", "12909", "United Kingdom");

            Sheet s2 = wb.createSheet("Year 2010-2011");
            writeRow(s2, 0, "Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country");
            writeRow(s2, 1, "554084", "23298", "DESC B", "3", "12/5/10 10:00", "4.95", "12909", "United Kingdom");
            wb.write(out);
        }

        PipelineRun ing = ingestionService.ingestSync(workbook);
        TransformationRun tr = transformationService.transformSync(ing.id());

        assertThat(curatedRepository.countCrossSheetExactDuplicates(tr.id())).isZero();
        assertThat(curatedRepository.countSameSheetRepetitions(tr.id())).isEqualTo(1L);
        assertThat(curatedRepository.countDifferingDescriptionGroups(tr.id())).isEqualTo(1L);

        Incident incident = incidentService.openIncident(
                IncidentType.QUALITY_CHECK_WARNING,
                IncidentSeverity.LOW,
                ing.id(),
                tr.id(),
                null,
                "Check same-sheet repeats only",
                "Same-sheet repeats and differing descriptions should not be cross-sheet deduplicated",
                "OPERATOR",
                null
        );

        AgentInvestigation investigation = investigationService.investigate(incident.id());
        RemediationPlan plan = planningService.createPlan(incidentService.getIncident(incident.id()), investigation);
        assertThat(plan.actionType()).isEqualTo(RemediationActionType.NO_ACTION_REQUIRED);
        assertThat(previewRepository.findByPlanId(plan.id())).isEmpty();
    }

    @Test
    void rejectsPlanExecutionWithoutMatchingPreviewBinding() {
        RemediationPlan missingPreviewPlan = new RemediationPlan(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                RemediationActionType.DEDUPLICATE_BATCH,
                PlanApprovalStatus.APPROVED,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "Missing preview test",
                java.util.Map.of(),
                1L,
                com.rani.ai_agent.agent.planning.RiskLevel.LOW,
                "key",
                "OPERATOR",
                java.time.Instant.now(),
                null,
                null,
                null,
                null,
                java.time.Instant.now(),
                java.time.Instant.now()
        );
        assertThatThrownBy(() -> deduplicationService.validateAndBuildAuditRecords(
                UUID.randomUUID(), missingPreviewPlan, null, java.time.Instant.now()))
                .isInstanceOf(StaleDeduplicationPreviewException.class);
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
