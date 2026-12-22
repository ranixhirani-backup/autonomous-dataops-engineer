package com.rani.ai_agent.agent.planning;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import com.rani.ai_agent.agent.investigation.AgentInvestigation;
import com.rani.ai_agent.agent.tools.DataOpsInvestigationTools;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentType;
import org.springframework.stereotype.Component;

/**
 * Deterministic offline remediation planner used when running in MOCK mode.
 */
@Component
public class MockRemediationPlanner {

    private final DataOpsInvestigationTools tools;

    public MockRemediationPlanner(DataOpsInvestigationTools tools) {
        this.tools = tools;
    }

    @SuppressWarnings("unchecked")
    public ModelPlanDraft plan(Incident incident, AgentInvestigation investigation) {
        if (incident.incidentType() == IncidentType.INGESTION_FAILURE) {
            if (incident.ingestionRunId() != null) {
                Map<String, Object> ing = tools.getIngestionRunSummary(incident.ingestionRunId().toString());
                Object sourceFile = ing.get("sourceFile");
                if (sourceFile != null && Files.exists(Path.of(sourceFile.toString()))) {
                    return new ModelPlanDraft(
                            RemediationActionType.REPLAY_BATCH,
                            "Source file now exists on disk; safe to replay ingestion batch.",
                            Map.of("sourceFile", sourceFile.toString()),
                            0L,
                            RiskLevel.MEDIUM
                    );
                }
            }
            return new ModelPlanDraft(
                    RemediationActionType.ESCALATE_TO_HUMAN,
                    "Source file is missing or unreadable; human intervention required to restore dataset.",
                    Map.of(),
                    0L,
                    RiskLevel.HIGH
            );
        }

        if (incident.incidentType() == IncidentType.MALFORMED_RAW_ROWS) {
            return new ModelPlanDraft(
                    RemediationActionType.RETRY_TRANSFORMATION,
                    "Run transformation/validation on ingested raw records so malformed rows are safely isolated into quarantine.",
                    Map.of(),
                    0L,
                    RiskLevel.LOW
            );
        }

        if (incident.incidentType() == IncidentType.TRANSFORMATION_FAILURE) {
            return new ModelPlanDraft(
                    RemediationActionType.RETRY_TRANSFORMATION,
                    "Retry transformation against immutable raw_retail_record rows.",
                    Map.of(),
                    0L,
                    RiskLevel.MEDIUM
            );
        }

        if (incident.transformationRunId() != null) {
            Map<String, Object> quarantined = tools.getQuarantinedSummaryAndSamples(incident.transformationRunId().toString());
            Map<String, Long> byRule = (Map<String, Long>) quarantined.getOrDefault("countsByRuleCode", Map.of());
            Map<String, Object> curated = tools.getCuratedTransactionStats(incident.transformationRunId().toString());
            long duplicates = asLong(curated.get("crossSheetExactDuplicateCount"));

            if (duplicates > 0) {
                return new ModelPlanDraft(
                        RemediationActionType.DEDUPLICATE_BATCH,
                        "Remove " + duplicates + " CROSS_SHEET_OVERLAP duplicate row(s) under the 9-attribute business key while preserving same-sheet repetitions and immutable raw data.",
                        Map.of("scope", "CROSS_SHEET_OVERLAP"),
                        duplicates,
                        RiskLevel.LOW
                );
            }

            if ("QUARANTINE_RATE".equals(incident.checkName())
                    && byRule.containsKey("NEGATIVE_SALE_QUANTITY")
                    && byRule.size() == 1) {
                long count = byRule.get("NEGATIVE_SALE_QUANTITY");
                return new ModelPlanDraft(
                        RemediationActionType.MARK_CANCELLATION_TYPE,
                        "Reclassify " + count + " negative-quantity return row(s) with positive price into curated CANCELLATION records.",
                        Map.of("ruleCode", "NEGATIVE_SALE_QUANTITY"),
                        count,
                        RiskLevel.MEDIUM
                );
            }

            if ("MISSING_DESCRIPTION_RATE".equals(incident.checkName())) {
                long missingDesc = asLong(curated.get("missingDescriptionCount"));
                return new ModelPlanDraft(
                        RemediationActionType.NORMALIZE_FIELDS,
                        "Backfill blank descriptions in curated_retail_transaction from matching stock_code descriptions and trim fields.",
                        Map.of("targetField", "description"),
                        missingDesc,
                        RiskLevel.LOW
                );
            }
        }

        if (incident.incidentType() == IncidentType.QUALITY_CHECK_WARNING) {
            return new ModelPlanDraft(
                    RemediationActionType.NO_ACTION_REQUIRED,
                    "Warning threshold crossed without hard data corruption; acknowledge after review.",
                    Map.of(),
                    0L,
                    RiskLevel.LOW
            );
        }

        return new ModelPlanDraft(
                RemediationActionType.ESCALATE_TO_HUMAN,
                "Quality failure cannot be safely auto-corrected without upstream source correction (e.g., missing prices or fields).",
                Map.of(),
                0L,
                RiskLevel.HIGH
        );
    }

    private static long asLong(Object val) {
        return val instanceof Number n ? n.longValue() : 0L;
    }
}
