package com.rani.ai_agent.api;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import com.rani.ai_agent.pipeline.ingestion.IngestionService;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.raw.RawRetailRecordRepository;
import com.rani.ai_agent.pipeline.run.PipelineRun;
import com.rani.ai_agent.pipeline.run.PipelineRunRepository;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * REST endpoints to trigger raw dataset ingestion and inspect run status and preserved errors.
 */
@RestController
@RequestMapping("/api/ingestion/runs")
public class IngestionController {

    private final IngestionService ingestionService;
    private final PipelineRunRepository pipelineRunRepository;
    private final RawRetailRecordRepository rawRetailRecordRepository;

    public IngestionController(
            IngestionService ingestionService,
            PipelineRunRepository pipelineRunRepository,
            RawRetailRecordRepository rawRetailRecordRepository
    ) {
        this.ingestionService = ingestionService;
        this.pipelineRunRepository = pipelineRunRepository;
        this.rawRetailRecordRepository = rawRetailRecordRepository;
    }

    @PostMapping
    public ResponseEntity<IngestionRunResponse> triggerIngestion(
            @RequestBody(required = false) TriggerIngestionRequest request,
            @RequestParam(defaultValue = "true") boolean async
    ) {
        Path overridePath = (request != null && request.sourcePath() != null && !request.sourcePath().isBlank())
                ? Path.of(request.sourcePath())
                : null;

        if (async) {
            PipelineRun started = ingestionService.triggerAsync(overridePath);
            URI location = URI.create("/api/ingestion/runs/" + started.id());
            return ResponseEntity.accepted().location(location).body(IngestionRunResponse.from(started));
        }

        PipelineRun completed = ingestionService.ingestSync(overridePath);
        return ResponseEntity.ok(IngestionRunResponse.from(completed));
    }

    @GetMapping("/{runId}")
    public IngestionRunResponse getRun(@PathVariable UUID runId) {
        PipelineRun run = pipelineRunRepository.findById(runId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Run not found: " + runId));
        return IngestionRunResponse.from(run);
    }

    @GetMapping
    public List<IngestionRunResponse> listRuns(@RequestParam(defaultValue = "20") int limit) {
        int clampedLimit = Math.clamp(limit, 1, 100);
        return pipelineRunRepository.findRecent(clampedLimit).stream()
                .map(IngestionRunResponse::from)
                .toList();
    }

    @GetMapping("/{runId}/malformed")
    public List<RawRetailRecord> getMalformedRows(
            @PathVariable UUID runId,
            @RequestParam(defaultValue = "50") int limit
    ) {
        if (pipelineRunRepository.findById(runId).isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Run not found: " + runId);
        }
        int clampedLimit = Math.clamp(limit, 1, 200);
        return rawRetailRecordRepository.findMalformedByRunId(runId, clampedLimit);
    }
}
