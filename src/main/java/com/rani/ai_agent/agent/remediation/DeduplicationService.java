package com.rani.ai_agent.agent.remediation;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.rani.ai_agent.agent.planning.RemediationPlan;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository;
import com.rani.ai_agent.pipeline.curated.CuratedRetailTransactionRepository.CuratedRowWithSheet;
import com.rani.ai_agent.pipeline.curated.TransactionType;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

/**
 * Generates deterministic dry-run previews and audit records for {@code CROSS_SHEET_OVERLAP}
 * deduplication under the full 9-attribute retail business key.
 */
@Service
public class DeduplicationService {

    public static final String BUSINESS_KEY_DEFINITION =
            "(invoice, stock_code, COALESCE(description, ''), quantity, invoice_timestamp, "
                    + "unit_price, COALESCE(customer_id, ''), country, transaction_type)";

    private static final int MAX_SAMPLE_PAIRS = 10;

    private final CuratedRetailTransactionRepository curatedRepository;
    private final DeduplicationPreviewRepository previewRepository;
    private final RemediationExecutionRepository executionRepository;
    private final ObjectMapper objectMapper;

    public DeduplicationService(
            CuratedRetailTransactionRepository curatedRepository,
            DeduplicationPreviewRepository previewRepository,
            RemediationExecutionRepository executionRepository,
            ObjectMapper objectMapper
    ) {
        this.curatedRepository = curatedRepository;
        this.previewRepository = previewRepository;
        this.executionRepository = executionRepository;
        this.objectMapper = objectMapper;
    }

    public CrossSheetComputation computeCrossSheetOverlap(UUID transformationRunId) {
        List<CuratedRowWithSheet> candidates = curatedRepository.findCrossSheetOverlapCandidates(transformationRunId);
        long totalPreservableSameSheetRepeats = curatedRepository.countSameSheetRepetitions(transformationRunId);

        Map<BusinessKey, List<CuratedRowWithSheet>> groups = new LinkedHashMap<>();
        for (CuratedRowWithSheet candidate : candidates) {
            groups.computeIfAbsent(BusinessKey.from(candidate.transaction()), k -> new ArrayList<>())
                    .add(candidate);
        }

        List<CandidatePair> pairs = new ArrayList<>();
        Set<Long> retainedIdSet = new LinkedHashSet<>();
        List<Long> deletedIds = new ArrayList<>();
        Set<String> affectedSheets = new LinkedHashSet<>();
        long quantityImpactSum = 0L;
        BigDecimal lineTotalImpactSum = BigDecimal.ZERO.setScale(4, RoundingMode.HALF_UP);

        for (Map.Entry<BusinessKey, List<CuratedRowWithSheet>> entry : groups.entrySet()) {
            List<CuratedRowWithSheet> groupRows = entry.getValue();
            String canonicalSheet = groupRows.get(0).sheetName();
            String businessKeyHash = sha256(entry.getKey().canonicalString());

            List<CuratedRowWithSheet> canonicalRows = new ArrayList<>();
            List<CuratedRowWithSheet> duplicateSheetRows = new ArrayList<>();
            for (CuratedRowWithSheet row : groupRows) {
                affectedSheets.add(row.sheetName());
                if (canonicalSheet.equals(row.sheetName())) {
                    canonicalRows.add(row);
                    retainedIdSet.add(row.transaction().id());
                } else {
                    duplicateSheetRows.add(row);
                }
            }

            for (int i = 0; i < duplicateSheetRows.size(); i++) {
                CuratedRowWithSheet deleted = duplicateSheetRows.get(i);
                CuratedRowWithSheet retained = canonicalRows.get(Math.min(i, canonicalRows.size() - 1));
                pairs.add(new CandidatePair(retained, deleted, businessKeyHash));
                deletedIds.add(deleted.transaction().id());
                quantityImpactSum += deleted.transaction().quantity();
                BigDecimal lineTotal = deleted.transaction().lineTotal() != null
                        ? deleted.transaction().lineTotal()
                        : BigDecimal.ZERO;
                lineTotalImpactSum = lineTotalImpactSum.add(lineTotal);
            }
        }

        List<Long> retainedIds = new ArrayList<>(retainedIdSet);
        BigDecimal quantityImpact = BigDecimal.valueOf(quantityImpactSum).setScale(4, RoundingMode.HALF_UP);
        lineTotalImpactSum = lineTotalImpactSum.setScale(4, RoundingMode.HALF_UP);

        String eligibleFingerprint = computeFingerprint(transformationRunId, pairs);
        List<DeduplicationSamplePair> samples = pairs.stream()
                .limit(MAX_SAMPLE_PAIRS)
                .map(p -> {
                    CuratedRetailTransaction del = p.deleted().transaction();
                    return new DeduplicationSamplePair(
                            p.retained().transaction().id(),
                            del.id(),
                            p.retained().transaction().rawRecordId(),
                            del.rawRecordId(),
                            p.retained().sheetName(),
                            p.deleted().sheetName(),
                            del.invoice(),
                            del.stockCode(),
                            del.description(),
                            del.quantity(),
                            del.unitPrice() != null ? del.unitPrice().toPlainString() : "0",
                            del.lineTotal() != null ? del.lineTotal().toPlainString() : "0"
                    );
                })
                .toList();

        return new CrossSheetComputation(
                pairs,
                retainedIds,
                deletedIds,
                totalPreservableSameSheetRepeats,
                quantityImpact,
                lineTotalImpactSum,
                new ArrayList<>(affectedSheets),
                samples,
                eligibleFingerprint
        );
    }

    public DeduplicationPreview generatePreview(UUID planId, UUID transformationRunId) {
        CrossSheetComputation comp = computeCrossSheetOverlap(transformationRunId);
        DeduplicationPreview preview = new DeduplicationPreview(
                UUID.randomUUID(),
                planId,
                transformationRunId,
                DeduplicationScope.CROSS_SHEET_OVERLAP,
                BUSINESS_KEY_DEFINITION,
                1,
                comp.eligibleFingerprint(),
                comp.deletedIds().size(),
                comp.retainedIds().size(),
                comp.sameSheetPreservedCount(),
                comp.quantityImpact(),
                comp.lineTotalImpact(),
                comp.affectedSheets(),
                comp.retainedIds(),
                comp.deletedIds(),
                comp.samplePairs(),
                Instant.now()
        );
        previewRepository.insert(preview);
        return preview;
    }

    public DeduplicationPreview refreshPreview(UUID planId) {
        if (executionRepository.findByPlanId(planId).isPresent()) {
            throw new IllegalStateException("Cannot refresh preview for plan " + planId + " after execution.");
        }
        DeduplicationPreview existing = previewRepository.findByPlanId(planId)
                .orElseThrow(() -> new IllegalStateException("No deduplication preview found for plan " + planId));
        CrossSheetComputation comp = computeCrossSheetOverlap(existing.transformationRunId());
        DeduplicationPreview refreshed = new DeduplicationPreview(
                UUID.randomUUID(),
                existing.planId(),
                existing.transformationRunId(),
                existing.scope(),
                existing.businessKeyDefinition(),
                existing.previewVersion() + 1,
                comp.eligibleFingerprint(),
                comp.deletedIds().size(),
                comp.retainedIds().size(),
                comp.sameSheetPreservedCount(),
                comp.quantityImpact(),
                comp.lineTotalImpact(),
                comp.affectedSheets(),
                comp.retainedIds(),
                comp.deletedIds(),
                comp.samplePairs(),
                Instant.now()
        );
        previewRepository.updateForPlan(refreshed);
        return refreshed;
    }

    /**
     * Verifies preview binding and live database state before returning audit snapshots to persist.
     */
    public List<DeduplicatedAuditRecord> validateAndBuildAuditRecords(
            UUID executionId,
            RemediationPlan plan,
            DeduplicationPreview approvedPreview,
            Instant deletedAt
    ) {
        if (approvedPreview == null) {
            throw new StaleDeduplicationPreviewException(
                    "DEDUPLICATE_BATCH requires a persisted dry-run preview before execution."
            );
        }
        if (plan.approvedPreviewId() == null || !plan.approvedPreviewId().equals(approvedPreview.id())) {
            throw new StaleDeduplicationPreviewException(
                    "Approved previewId (" + plan.approvedPreviewId()
                            + ") does not match current preview (" + approvedPreview.id() + ")."
            );
        }
        if (plan.approvedPreviewVersion() == null || plan.approvedPreviewVersion() != approvedPreview.previewVersion()) {
            throw new StaleDeduplicationPreviewException(
                    "Approved previewVersion (" + plan.approvedPreviewVersion()
                            + ") does not match current previewVersion (" + approvedPreview.previewVersion() + ")."
            );
        }
        if (plan.approvedPreviewFingerprint() == null
                || !plan.approvedPreviewFingerprint().equals(approvedPreview.eligibleFingerprint())) {
            throw new StaleDeduplicationPreviewException(
                    "Approved preview fingerprint does not match persisted preview fingerprint."
            );
        }

        CrossSheetComputation live = computeCrossSheetOverlap(approvedPreview.transformationRunId());
        if (!live.eligibleFingerprint().equals(approvedPreview.eligibleFingerprint())
                || live.deletedIds().size() != approvedPreview.deletionCount()
                || !live.deletedIds().equals(approvedPreview.deletedIds())
                || live.quantityImpact().compareTo(approvedPreview.quantityImpact()) != 0
                || live.lineTotalImpact().compareTo(approvedPreview.lineTotalImpact()) != 0) {
            throw new StaleDeduplicationPreviewException(
                    "Underlying eligible cross-sheet duplicate records changed after preview generation "
                            + "(approved deletionCount=" + approvedPreview.deletionCount()
                            + ", live deletionCount=" + live.deletedIds().size() + ")."
            );
        }

        List<DeduplicatedAuditRecord> auditRecords = new ArrayList<>(live.pairs().size());
        for (CandidatePair pair : live.pairs()) {
            CuratedRetailTransaction del = pair.deleted().transaction();
            Map<String, Object> snapshot = new LinkedHashMap<>();
            snapshot.put("id", del.id());
            snapshot.put("transformationRunId", del.transformationRunId().toString());
            snapshot.put("rawRecordId", del.rawRecordId());
            snapshot.put("ingestionRunId", del.ingestionRunId().toString());
            snapshot.put("sheetName", pair.deleted().sheetName());
            snapshot.put("invoice", del.invoice());
            snapshot.put("stockCode", del.stockCode());
            snapshot.put("description", del.description());
            snapshot.put("quantity", del.quantity());
            snapshot.put("invoiceTimestamp", del.invoiceTimestamp() != null ? del.invoiceTimestamp().toString() : null);
            snapshot.put("unitPrice", del.unitPrice() != null ? del.unitPrice().toPlainString() : null);
            snapshot.put("lineTotal", del.lineTotal() != null ? del.lineTotal().toPlainString() : null);
            snapshot.put("customerId", del.customerId());
            snapshot.put("country", del.country());
            snapshot.put("transactionType", del.transactionType().name());
            snapshot.put("transformedAt", del.transformedAt() != null ? del.transformedAt().toString() : null);

            auditRecords.add(new DeduplicatedAuditRecord(
                    null,
                    executionId,
                    plan.id(),
                    approvedPreview.id(),
                    approvedPreview.transformationRunId(),
                    pair.retained().transaction().id(),
                    del.id(),
                    del.rawRecordId(),
                    pair.retained().sheetName(),
                    pair.deleted().sheetName(),
                    pair.businessKeyHash(),
                    objectMapper.writeValueAsString(snapshot),
                    deletedAt
            ));
        }
        return auditRecords;
    }

    private static String computeFingerprint(UUID transformationRunId, List<CandidatePair> pairs) {
        if (pairs.isEmpty()) {
            return sha256("EMPTY:" + transformationRunId);
        }
        List<CandidatePair> sorted = pairs.stream()
                .sorted((a, b) -> Long.compare(a.deleted().transaction().id(), b.deleted().transaction().id()))
                .toList();
        StringBuilder sb = new StringBuilder();
        sb.append(transformationRunId).append('|').append(DeduplicationScope.CROSS_SHEET_OVERLAP.name());
        for (CandidatePair p : sorted) {
            CuratedRetailTransaction del = p.deleted().transaction();
            sb.append('\n')
                    .append(del.id()).append("->").append(p.retained().transaction().id())
                    .append('|').append(p.deleted().sheetName())
                    .append('|').append(p.retained().sheetName())
                    .append('|').append(del.quantity())
                    .append('|').append(del.lineTotal() != null ? del.lineTotal().stripTrailingZeros().toPlainString() : "0")
                    .append('|').append(p.businessKeyHash());
        }
        return sha256(sb.toString());
    }

    private static String sha256(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 not available", ex);
        }
    }

    public record CandidatePair(
            CuratedRowWithSheet retained,
            CuratedRowWithSheet deleted,
            String businessKeyHash
    ) {
    }

    public record CrossSheetComputation(
            List<CandidatePair> pairs,
            List<Long> retainedIds,
            List<Long> deletedIds,
            long sameSheetPreservedCount,
            BigDecimal quantityImpact,
            BigDecimal lineTotalImpact,
            List<String> affectedSheets,
            List<DeduplicationSamplePair> samplePairs,
            String eligibleFingerprint
    ) {
    }

    private record BusinessKey(
            String invoice,
            String stockCode,
            String descriptionKey,
            int quantity,
            Instant invoiceTimestamp,
            BigDecimal unitPriceNormalized,
            String customerIdKey,
            String country,
            TransactionType transactionType
    ) {
        static BusinessKey from(CuratedRetailTransaction tx) {
            return new BusinessKey(
                    tx.invoice(),
                    tx.stockCode(),
                    tx.description() != null ? tx.description() : "",
                    tx.quantity(),
                    tx.invoiceTimestamp(),
                    tx.unitPrice() != null ? tx.unitPrice().stripTrailingZeros() : BigDecimal.ZERO,
                    tx.customerId() != null ? tx.customerId() : "",
                    tx.country(),
                    tx.transactionType()
            );
        }

        String canonicalString() {
            return String.join("|",
                    invoice,
                    stockCode,
                    descriptionKey,
                    Integer.toString(quantity),
                    invoiceTimestamp != null ? invoiceTimestamp.toString() : "",
                    unitPriceNormalized.toPlainString(),
                    customerIdKey,
                    country,
                    transactionType.name()
            );
        }
    }
}
