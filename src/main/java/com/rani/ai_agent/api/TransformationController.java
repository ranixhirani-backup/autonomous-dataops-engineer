package com.rani.ai_agent.api;

import java.net.URI;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecord;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecordRepository;
import com.rani.ai_agent.pipeline.transform.TransformationRun;
import com.rani.ai_agent.pipeline.transform.TransformationRunRepository;
import com.rani.ai_agent.pipeline.transform.TransformationService;
import com.rani.ai_agent.pipeline.validation.QualityCheckResult;
import com.rani.ai_agent.pipeline.validation.QualityCheckResultRepository;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * REST endpoints to trigger transformation/validation and inspect curated, quarantined, and quality outputs.
 */
@RestController
@RequestMapping("/api/transformation/runs")
public class TransformationController {

    private final TransformationService transformationService;
    private final TransformationRunRepository transformationRunRepository;
    private final CuratedRetailTransactionRepository curatedRepository;
    private final QuarantinedRetailRecordRepository quarantinedRepository;
    private final QualityCheckResultRepository qualityCheckRepository;

    public TransformationController(
            TransformationService transformationService,
            TransformationRunRepository transformationRunRepository,
            CuratedRetailTransactionRepository curatedRepository,
            QuarantinedRetailRecordRepository quarantinedRepository,
            QualityCheckResultRepository qualityCheckRepository
    ) {
        this.transformationService = transformationService;
        this.transformationRunRepository = transformationRunRepository;
        this.curatedRepository = curatedRepository;
        this.quarantinedRepository = quarantinedRepository;
        this.qualityCheckRepository = qualityCheckRepository;
    }

    @PostMapping
    public ResponseEntity<TransformationRunResponse> triggerTransformation(
            @RequestParam UUID ingestionRunId,
            @RequestParam(defaultValue = "true") boolean async
    ) {
        try {
            if (async) {
                TransformationRun started = transformationService.triggerAsync(ingestionRunId);
                URI location = URI.create("/api/transformation/runs/" + started.id());
                return ResponseEntity.accepted().location(location).body(TransformationRunResponse.from(started));
            }
            TransformationRun completed = transformationService.transformSync(ingestionRunId);
            return ResponseEntity.ok(TransformationRunResponse.from(completed));
        } catch (NoSuchElementException ex) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, ex.getMessage());
        }
    }

    @GetMapping("/{runId}")
    public TransformationRunResponse getRun(@PathVariable UUID runId) {
        TransformationRun run = findRunOrThrow(runId);
        return TransformationRunResponse.from(run);
    }

    @GetMapping
    public List<TransformationRunResponse> listRuns(@RequestParam(defaultValue = "20") int limit) {
        int clampedLimit = Math.clamp(limit, 1, 100);
        return transformationRunRepository.findRecent(clampedLimit).stream()
                .map(TransformationRunResponse::from)
                .toList();
    }

    @GetMapping("/{runId}/quality-checks")
    public List<QualityCheckResult> getQualityChecks(@PathVariable UUID runId) {
        findRunOrThrow(runId);
        return qualityCheckRepository.findByTransformationRunId(runId);
    }

    @GetMapping("/{runId}/quarantined")
    public List<QuarantinedRetailRecord> getQuarantinedRecords(
            @PathVariable UUID runId,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(defaultValue = "0") int offset
    ) {
        findRunOrThrow(runId);
        int clampedLimit = Math.clamp(limit, 1, 200);
        int safeOffset = Math.max(offset, 0);
        return quarantinedRepository.findByTransformationRunId(runId, clampedLimit, safeOffset);
    }

    @GetMapping("/{runId}/curated")
    public List<CuratedRetailTransaction> getCuratedTransactions(
            @PathVariable UUID runId,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(defaultValue = "0") int offset
    ) {
        findRunOrThrow(runId);
        int clampedLimit = Math.clamp(limit, 1, 200);
        int safeOffset = Math.max(offset, 0);
        return curatedRepository.findByTransformationRunId(runId, clampedLimit, safeOffset);
    }

    private TransformationRun findRunOrThrow(UUID runId) {
        return transformationRunRepository.findById(runId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Transformation run not found: " + runId));
    }
}
