package com.rani.ai_agent.agent.tools;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import com.rani.ai_agent.config.AgentProperties;
import com.rani.ai_agent.incident.model.Incident;
import com.rani.ai_agent.incident.model.IncidentEvent;
import com.rani.ai_agent.incident.repository.IncidentRepository;
import com.rani.ai_agent.incident.service.IncidentService;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecord;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunRepository;
import com.rani.ai_agent.pipeline.validation.QualityCheckResult;
import com.rani.ai_agent.pipeline.validation.QualityCheckResultRepository;
import org.springframework.ai.tool.annotation.Tool;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.stereotype.Component;

/**
 * Bounded, strictly read-only Spring AI {@code @Tool} methods allowing the agent to inspect incident metadata,
 * pipeline runs, quality checks, quarantined samples, curated stats, and historical incidents.
 */
@Component
public class DataOpsInvestigationTools {

    private final AgentProperties agentProperties;
    private final IncidentService incidentService;
    private final IncidentRepository incidentRepository;
    private final PipelineRunRepository pipelineRunRepository;
    private final RawRetailRecordRepository rawRetailRecordRepository;
    private final TransformationRunRepository transformationRunRepository;
    private final QualityCheckResultRepository qualityCheckResultRepository;
    private final QuarantinedRetailRecordRepository quarantinedRepository;
    private final CuratedRetailTransactionRepository curatedRepository;

    public DataOpsInvestigationTools(
            AgentProperties agentProperties,
            IncidentService incidentService,
            IncidentRepository incidentRepository,
            PipelineRunRepository pipelineRunRepository,
            RawRetailRecordRepository rawRetailRecordRepository,
            TransformationRunRepository transformationRunRepository,
            QualityCheckResultRepository qualityCheckResultRepository,
            QuarantinedRetailRecordRepository quarantinedRepository,
            CuratedRetailTransactionRepository curatedRepository
    ) {
        this.agentProperties = agentProperties;
        this.incidentService = incidentService;
        this.incidentRepository = incidentRepository;
        this.pipelineRunRepository = pipelineRunRepository;
        this.rawRetailRecordRepository = rawRetailRecordRepository;
        this.transformationRunRepository = transformationRunRepository;
        this.qualityCheckResultRepository = qualityCheckResultRepository;
        this.quarantinedRepository = quarantinedRepository;
        this.curatedRepository = curatedRepository;
    }

    @Tool(description = "Fetch incident metadata, status, severity, associated run IDs, and summary by incident UUID.")
    public Map<String, Object> getIncidentDetails(
            @ToolParam(description = "UUID of the incident") String incidentId
    ) {
        UUID id = parseUuid(incidentId);
        if (id == null) {
            return Map.of("error", "Invalid incident UUID: " + incidentId);
        }
        Optional<Incident> opt = incidentRepository.findById(id);
        if (opt.isEmpty()) {
            return Map.of("error", "Incident not found: " + incidentId);
        }
        Incident i = opt.get();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", i.id().toString());
        out.put("incidentType", i.incidentType().name());
        out.put("severity", i.severity().name());
        out.put("status", i.status().name());
        out.put("ingestionRunId", i.ingestionRunId() != null ? i.ingestionRunId().toString() : null);
        out.put("transformationRunId", i.transformationRunId() != null ? i.transformationRunId().toString() : null);
        out.put("checkName", i.checkName());
        out.put("title", i.title());
        out.put("summary", i.summary());
        out.put("detectedAt", i.detectedAt() != null ? i.detectedAt().toString() : null);
        return out;
    }

    @Tool(description = "Fetch the chronological audit timeline events for an incident.")
    public List<Map<String, Object>> getIncidentTimeline(
            @ToolParam(description = "UUID of the incident") String incidentId
    ) {
        UUID id = parseUuid(incidentId);
        if (id == null || incidentRepository.findById(id).isEmpty()) {
            return List.of();
        }
        List<IncidentEvent> events = incidentService.getTimeline(id);
        return events.stream()
                .map(e -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("eventType", e.eventType().name());
                    m.put("actor", e.actor());
                    m.put("fromStatus", e.fromStatus() != null ? e.fromStatus().name() : null);
                    m.put("toStatus", e.toStatus() != null ? e.toStatus().name() : null);
                    m.put("message", e.message());
                    m.put("createdAt", e.createdAt() != null ? e.createdAt().toString() : null);
                    return m;
                })
                .toList();
    }

    @Tool(description = "Fetch ingestion pipeline run metadata, row counters, and error summary by ingestionRunId.")
    public Map<String, Object> getIngestionRunSummary(
            @ToolParam(description = "UUID of the ingestion pipeline_run") String ingestionRunId
    ) {
        UUID id = parseUuid(ingestionRunId);
        if (id == null) {
            return Map.of("error", "Invalid ingestionRunId UUID: " + ingestionRunId);
        }
        Optional<PipelineRun> opt = pipelineRunRepository.findById(id);
        if (opt.isEmpty()) {
            return Map.of("error", "Ingestion run not found: " + ingestionRunId);
        }
        PipelineRun r = opt.get();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", r.id().toString());
        out.put("sourceFile", r.sourceFile());
        out.put("status", r.status().name());
        out.put("totalRowsRead", r.totalRowsRead());
        out.put("totalRowsPersisted", r.totalRowsPersisted());
        out.put("malformedRowCount", r.malformedRowCount());
        out.put("errorSummary", r.errorSummary());
        out.put("startedAt", r.startedAt() != null ? r.startedAt().toString() : null);
        out.put("finishedAt", r.finishedAt() != null ? r.finishedAt().toString() : null);
        return out;
    }

    @Tool(description = "Fetch bounded raw record statistics (sheet counts, malformed count, and up to 10 malformed row samples) for an ingestion run.")
    public Map<String, Object> getRawDatasetStats(
            @ToolParam(description = "UUID of the ingestion pipeline_run") String ingestionRunId
    ) {
        UUID id = parseUuid(ingestionRunId);
        if (id == null) {
            return Map.of("error", "Invalid ingestionRunId UUID: " + ingestionRunId);
        }
        long total = rawRetailRecordRepository.countByRunId(id);
        long malformedCount = rawRetailRecordRepository.countMalformedByRunId(id);
        Map<String, Long> bySheet = rawRetailRecordRepository.countBySheetName(id);
        int sampleLimit = Math.clamp(agentProperties.getMaxSampleRows(), 1, 20);
        List<RawRetailRecord> malformedSamples = rawRetailRecordRepository.findMalformedByRunId(id, sampleLimit);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalRawRecords", total);
        out.put("malformedCount", malformedCount);
        out.put("countsBySheet", bySheet);
        out.put("malformedSamples", malformedSamples.stream().map(r -> Map.of(
                "sheetName", r.sheetName(),
                "sourceRowNumber", r.sourceRowNumber(),
                "invoice", safeStr(r.invoice()),
                "stockCode", safeStr(r.stockCode()),
                "parseError", safeStr(r.parseError())
        )).toList());
        return out;
    }

    @Tool(description = "List transformation runs associated with an ingestion run ID.")
    public List<Map<String, Object>> getTransformationRunsForIngestion(
            @ToolParam(description = "UUID of the ingestion pipeline_run") String ingestionRunId
    ) {
        UUID id = parseUuid(ingestionRunId);
        if (id == null) {
            return List.of();
        }
        return transformationRunRepository.findByIngestionRunId(id).stream()
                .map(DataOpsInvestigationTools::toTransformMap)
                .toList();
    }

    @Tool(description = "Fetch transformation run counters, warnings, failures, and status by transformationRunId.")
    public Map<String, Object> getTransformationRunSummary(
            @ToolParam(description = "UUID of the transformation_run") String transformationRunId
    ) {
        UUID id = parseUuid(transformationRunId);
        if (id == null) {
            return Map.of("error", "Invalid transformationRunId UUID: " + transformationRunId);
        }
        return transformationRunRepository.findById(id)
                .map(DataOpsInvestigationTools::toTransformMap)
                .orElseGet(() -> Map.of("error", "Transformation run not found: " + transformationRunId));
    }

    @Tool(description = "Fetch all batch-level quality check results (PASS, WARN, FAIL) for a transformationRunId.")
    public List<Map<String, Object>> getQualityCheckResults(
            @ToolParam(description = "UUID of the transformation_run") String transformationRunId
    ) {
        UUID id = parseUuid(transformationRunId);
        if (id == null) {
            return List.of();
        }
        List<QualityCheckResult> checks = qualityCheckResultRepository.findByTransformationRunId(id);
        return checks.stream().map(c -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("checkName", c.checkName());
            m.put("status", c.status().name());
            m.put("affectedCount", c.affectedCount());
            m.put("totalCount", c.totalCount());
            m.put("measuredRate", c.measuredRate());
            m.put("threshold", c.threshold());
            m.put("details", c.details());
            return m;
        }).toList();
    }

    @Tool(description = "Fetch quarantined record counts grouped by rule_code and bounded sample records for a transformationRunId.")
    public Map<String, Object> getQuarantinedSummaryAndSamples(
            @ToolParam(description = "UUID of the transformation_run") String transformationRunId
    ) {
        UUID id = parseUuid(transformationRunId);
        if (id == null) {
            return Map.of("error", "Invalid transformationRunId UUID: " + transformationRunId);
        }
        long totalQuarantined = quarantinedRepository.countByTransformationRunId(id);
        Map<String, Long> countsByRule = quarantinedRepository.countByRuleCode(id);
        int sampleLimit = Math.clamp(agentProperties.getMaxSampleRows(), 1, 20);
        List<QuarantinedRetailRecord> samples = quarantinedRepository.findByTransformationRunId(id, sampleLimit, 0);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalQuarantined", totalQuarantined);
        out.put("countsByRuleCode", countsByRule);
        out.put("samples", samples.stream().map(q -> Map.of(
                "rawRecordId", q.rawRecordId(),
                "ruleCode", q.ruleCode(),
                "reason", q.reason(),
                "rawInvoice", safeStr(q.rawInvoice()),
                "rawStockCode", safeStr(q.rawStockCode()),
                "rawQuantity", safeStr(q.rawQuantity()),
                "rawPrice", safeStr(q.rawPrice())
        )).toList());
        return out;
    }

    @Tool(description = "Fetch curated transaction breakdown by transaction_type, exact duplicate count, and missing-field counts for a transformationRunId.")
    public Map<String, Object> getCuratedTransactionStats(
            @ToolParam(description = "UUID of the transformation_run") String transformationRunId
    ) {
        UUID id = parseUuid(transformationRunId);
        if (id == null) {
            return Map.of("error", "Invalid transformationRunId UUID: " + transformationRunId);
        }
        long totalCurated = curatedRepository.countByTransformationRunId(id);
        Map<String, Long> byType = curatedRepository.countByTransactionType(id);
        long crossSheetDuplicates = curatedRepository.countCrossSheetExactDuplicates(id);
        long sameSheetRepeats = curatedRepository.countSameSheetRepetitions(id);
        long differingDescriptions = curatedRepository.countDifferingDescriptionGroups(id);
        long missingCustomer = curatedRepository.countMissingCustomerId(id);
        long missingDescription = curatedRepository.countMissingDescription(id);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("totalCurated", totalCurated);
        out.put("countsByTransactionType", byType);
        out.put("crossSheetExactDuplicateCount", crossSheetDuplicates);
        out.put("sameSheetRepeatCount", sameSheetRepeats);
        out.put("differingDescriptionMatchCount", differingDescriptions);
        out.put("exactDuplicateCount", crossSheetDuplicates);
        out.put("missingCustomerIdCount", missingCustomer);
        out.put("missingDescriptionCount", missingDescription);
        return out;
    }

    @Tool(description = "Find up to 5 historical incidents of the same type/check to detect recurring patterns.")
    public List<Map<String, Object>> findHistoricalSimilarIncidents(
            @ToolParam(description = "UUID of the current incident") String incidentId
    ) {
        UUID id = parseUuid(incidentId);
        if (id == null) {
            return List.of();
        }
        Optional<Incident> opt = incidentRepository.findById(id);
        if (opt.isEmpty()) {
            return List.of();
        }
        Incident current = opt.get();
        return incidentRepository.findHistoricalSimilar(current.incidentType(), current.checkName(), id, 5)
                .stream()
                .map(h -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", h.id().toString());
                    m.put("status", h.status().name());
                    m.put("severity", h.severity().name());
                    m.put("title", h.title());
                    m.put("rootCause", safeStr(h.rootCause()));
                    m.put("resolutionNotes", safeStr(h.resolutionNotes()));
                    m.put("detectedAt", h.detectedAt() != null ? h.detectedAt().toString() : null);
                    return m;
                })
                .toList();
    }

    private static Map<String, Object> toTransformMap(TransformationRun r) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", r.id().toString());
        out.put("ingestionRunId", r.ingestionRunId().toString());
        out.put("status", r.status().name());
        out.put("totalRawRecords", r.totalRawRecords());
        out.put("curatedCount", r.curatedCount());
        out.put("quarantinedCount", r.quarantinedCount());
        out.put("missingCustomerIdCount", r.missingCustomerIdCount());
        out.put("missingDescriptionCount", r.missingDescriptionCount());
        out.put("cancellationCount", r.cancellationCount());
        out.put("warningCount", r.warningCount());
        out.put("failureCount", r.failureCount());
        out.put("errorSummary", r.errorSummary());
        return out;
    }

    private static UUID parseUuid(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(raw.trim());
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private static String safeStr(String value) {
        return value != null ? value : "";
    }
}
