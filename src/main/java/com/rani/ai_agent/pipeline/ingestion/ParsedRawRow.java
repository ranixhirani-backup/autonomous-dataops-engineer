package com.rani.ai_agent.pipeline.ingestion;

/**
 * Unprocessed row emitted by {@link StreamingXlsxReader} before batch persistence.
 */
public record ParsedRawRow(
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
        String parseError
) {

    public boolean hasParseError() {
        return parseError != null && !parseError.isBlank();
    }
}
