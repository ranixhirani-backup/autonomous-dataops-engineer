package com.rani.ai_agent.agent.investigation;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentType;
import org.springframework.stereotype.Component;

/**
 * Deterministic offline analyzer producing evidence-backed root-cause hypotheses when running in MOCK mode.
 */
@Component
public class MockInvestigationAnalyzer {

    @SuppressWarnings("unchecked")
    public ModelInvestigationDraft analyze(ObservedEvidence evidence) {
        Incident incident = evidence.incident();
        List<String> supporting = new ArrayList<>();
        List<String> alternatives = new ArrayList<>();
        List<String> nextSteps = new ArrayList<>();

        String probableCause;
        ConfidenceLevel confidence = ConfidenceLevel.HIGH;
        String scope;
        String impact;

        if (incident.incidentType() == IncidentType.INGESTION_FAILURE) {
            String err = asString(evidence.ingestionSummary().get("errorSummary"), incident.summary());
            probableCause = "Source dataset ingestion failed before completing: " + err;
            supporting.add("Observed ingestion status=" + evidence.ingestionSummary().get("status")
                    + " for file=" + evidence.ingestionSummary().get("sourceFile"));
            supporting.add("Error summary: " + err);
            scope = "Ingestion run " + evidence.resolvedIngestionRunId();
            impact = "Downstream transformation and curated reporting blocked for this batch.";
            alternatives.add("Transient file path or permission issue in local/mounted data directory.");
            alternatives.add("Workbook missing expected worksheets (Year 2009-2010 / Year 2010-2011).");
            nextSteps.add("Verify dataset file path and worksheet names, then replay ingestion batch if file is valid.");
        } else if (incident.incidentType() == IncidentType.MALFORMED_RAW_ROWS) {
            long malformed = asLong(evidence.rawStats() != null ? evidence.rawStats().get("malformedCount") : null);
            long total = asLong(evidence.rawStats() != null ? evidence.rawStats().get("totalRawRecords") : null);
            probableCause = "Structural row malformations in source XLSX (" + malformed + " of " + total
                    + " raw rows flagged with parse_error).";
            supporting.add("Observed malformedCount=" + malformed + " out of totalRawRecords=" + total);
            if (evidence.resolvedTransformationRunId() == null) {
                supporting.add("No transformation run has processed this ingestion run yet.");
                nextSteps.add("Run transformation/validation to quarantine malformed raw rows and check batch quality rates.");
            } else {
                nextSteps.add("Inspect quarantined_retail_record entries and verify batch quarantine rate.");
            }
            scope = "Ingestion run " + evidence.resolvedIngestionRunId() + " (" + malformed + " malformed raw rows)";
            impact = "Malformed rows require isolation into quarantined_retail_record rather than entering curated metrics.";
            alternatives.add("Upstream export appended unexpected columns or dropped required StockCode/Invoice fields.");
        } else if (incident.incidentType() == IncidentType.QUALITY_CHECK_FAILURE
                || incident.incidentType() == IncidentType.QUALITY_CHECK_WARNING) {
            String check = incident.checkName() != null ? incident.checkName() : "UNKNOWN_CHECK";
            Map<String, Long> ruleCounts = evidence.quarantinedSummary() != null
                    ? (Map<String, Long>) evidence.quarantinedSummary().getOrDefault("countsByRuleCode", Map.of())
                    : Map.of();
            long duplicates = evidence.curatedStats() != null
                    ? asLong(evidence.curatedStats().get("crossSheetExactDuplicateCount"))
                    : 0L;
            long sameSheetRepeats = evidence.curatedStats() != null
                    ? asLong(evidence.curatedStats().get("sameSheetRepeatCount"))
                    : 0L;
            long totalQuarantined = evidence.quarantinedSummary() != null
                    ? asLong(evidence.quarantinedSummary().get("totalQuarantined"))
                    : 0L;

            supporting.add("Quality check " + check + " triggered: " + incident.summary());
            if (!ruleCounts.isEmpty()) {
                supporting.add("Quarantine rule breakdown: " + ruleCounts);
            }
            if (duplicates > 0) {
                supporting.add("Detected " + duplicates + " CROSS_SHEET_OVERLAP duplicate row(s) under 9-attribute business key (same-sheet repeats preserved=" + sameSheetRepeats + ").");
            }

            if ("QUARANTINE_RATE".equals(check) && ruleCounts.containsKey("NEGATIVE_SALE_QUANTITY")
                    && ruleCounts.size() == 1) {
                probableCause = "Quarantine threshold exceeded due to negative-quantity rows lacking the 'C' cancellation invoice prefix ("
                        + ruleCounts.get("NEGATIVE_SALE_QUANTITY") + " rows).";
                nextSteps.add("Review whether negative-quantity non-C rows represent returns/cancellations eligible for MARK_CANCELLATION_TYPE.");
            } else if ("QUARANTINE_RATE".equals(check) && !ruleCounts.isEmpty()) {
                probableCause = "Batch quarantine rate exceeded threshold driven by validation rule failures: " + ruleCounts + ".";
                nextSteps.add("Keep invalid rows isolated in quarantine or replay/correct upstream source if rate is unacceptable.");
            } else if ("MISSING_CUSTOMER_ID_RATE".equals(check) || "MISSING_DESCRIPTION_RATE".equals(check)) {
                probableCause = "Elevated null rate detected for " + check + " in curated output.";
                nextSteps.add("Normalize/backfill missing descriptions from matching stock_code if safe, or escalate if upstream dropped customer IDs.");
            } else {
                probableCause = "Batch quality anomaly on " + check + ": " + incident.summary();
                nextSteps.add("Inspect affected batch metrics and determine whether remediation or human escalation is required.");
            }

            scope = "Transformation run " + evidence.resolvedTransformationRunId()
                    + " (quarantined=" + totalQuarantined + ", duplicates=" + duplicates + ")";
            impact = "Curated dataset quality SLA breached for check " + check + ".";
            alternatives.add("Upstream source batch had an abnormal concentration of guest checkouts, returns, or zero-priced adjustments.");
            if (evidence.historicalSimilar() != null && !evidence.historicalSimilar().isEmpty()) {
                supporting.add("Found " + evidence.historicalSimilar().size() + " similar historical incident(s).");
            }
        } else {
            probableCause = "Pipeline execution failure during transformation: " + incident.summary();
            supporting.add("Observed transformation status=" + (evidence.transformationSummary() != null
                    ? evidence.transformationSummary().get("status") : "UNKNOWN"));
            confidence = ConfidenceLevel.MEDIUM;
            scope = "Transformation run " + evidence.resolvedTransformationRunId();
            impact = "Curated output incomplete for affected ingestion run.";
            alternatives.add("Transient database lock or configuration threshold issue.");
            nextSteps.add("Retry transformation run if raw_retail_record rows are intact.");
        }

        if (supporting.isEmpty()) {
            supporting.add("Incident summary: " + incident.summary());
        }
        return new ModelInvestigationDraft(
                probableCause,
                confidence,
                supporting,
                scope,
                impact,
                alternatives,
                nextSteps
        );
    }

    private static String asString(Object val, String fallback) {
        return val != null ? val.toString() : fallback;
    }

    private static long asLong(Object val) {
        return val instanceof Number n ? n.longValue() : 0L;
    }
}
