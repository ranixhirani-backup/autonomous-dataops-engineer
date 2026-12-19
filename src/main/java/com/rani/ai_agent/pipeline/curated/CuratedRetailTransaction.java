package com.rani.ai_agent.pipeline.curated;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Clean, typed, and validated retail transaction record derived from {@code raw_retail_record}.
 */
public record CuratedRetailTransaction(
        Long id,
        UUID transformationRunId,
        long rawRecordId,
        UUID ingestionRunId,
        String invoice,
        String stockCode,
        String description,
        int quantity,
        Instant invoiceTimestamp,
        BigDecimal unitPrice,
        BigDecimal lineTotal,
        String customerId,
        String country,
        TransactionType transactionType,
        Instant transformedAt
) {
}
