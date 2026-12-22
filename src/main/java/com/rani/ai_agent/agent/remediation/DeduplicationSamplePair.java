package com.rani.ai_agent.agent.remediation;

/**
 * Representative retained/deleted row pair stored in a deduplication dry-run preview.
 */
public record DeduplicationSamplePair(
        long retainedCuratedId,
        long deletedCuratedId,
        long retainedRawRecordId,
        long deletedRawRecordId,
        String retainedSheetName,
        String deletedSheetName,
        String invoice,
        String stockCode,
        String description,
        int quantity,
        String unitPrice,
        String lineTotal
) {
}
