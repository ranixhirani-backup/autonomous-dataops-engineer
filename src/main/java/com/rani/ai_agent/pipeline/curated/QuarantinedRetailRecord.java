package com.rani.ai_agent.pipeline.curated;

import java.time.Instant;
import java.util.UUID;

/**
 * Raw record quarantined during transformation/validation with its rule code and diagnostic reason.
 */
public record QuarantinedRetailRecord(
        Long id,
        UUID transformationRunId,
        long rawRecordId,
        UUID ingestionRunId,
        String ruleCode,
        String reason,
        String rawInvoice,
        String rawStockCode,
        String rawQuantity,
        String rawInvoiceDate,
        String rawPrice,
        Instant quarantinedAt
) {
}
