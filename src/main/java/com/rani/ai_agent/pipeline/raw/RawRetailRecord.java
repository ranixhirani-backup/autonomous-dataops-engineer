package com.rani.ai_agent.pipeline.raw;

import java.time.Instant;
import java.util.UUID;

/**
 * Immutable raw retail transaction record captured directly from an ingested worksheet row.
 */
public record RawRetailRecord(
        Long id,
        UUID runId,
        String sheetName,
        long sourceRowNumber,
        String invoice,
        String stockCode,
        String description,
        String quantity,
        String invoiceDate,
        String price,
        String customerId,
        String country,
        String parseError,
        Instant ingestedAt
) {

    public boolean hasParseError() {
        return parseError != null && !parseError.isBlank();
    }
}
