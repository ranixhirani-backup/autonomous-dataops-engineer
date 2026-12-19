package com.rani.ai_agent.pipeline.transform;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.QuarantinedRetailRecord;
import com.rani.ai_agent.pipeline.curated.TransactionType;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.validation.RecordValidator;
import com.rani.ai_agent.pipeline.validation.ValidationFailure;
import org.springframework.stereotype.Component;

/**
 * Stateless transformer that parses, normalizes, classifies, and validates a {@link RawRetailRecord}.
 */
@Component
public class RetailRecordTransformer {

    private static final List<DateTimeFormatter> SUPPORTED_DATE_FORMATS = List.of(
            DateTimeFormatter.ofPattern("M/d/yy H:mm", Locale.ROOT),
            DateTimeFormatter.ofPattern("M/d/yyyy H:mm", Locale.ROOT),
            DateTimeFormatter.ofPattern("M/d/yy H:mm:ss", Locale.ROOT),
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT),
            DateTimeFormatter.ISO_LOCAL_DATE_TIME
    );

    private static final Set<String> NON_MERCHANDISE_STOCK_CODES = Set.of(
            "POST", "D", "DOT", "M", "C2", "BANK CHARGES", "ADJUST", "ADJUST2", "PADS", "CRUK", "S", "AMAZONFEE"
    );

    private final RecordValidator validator;

    public RetailRecordTransformer(RecordValidator validator) {
        this.validator = validator;
    }

    public TransformOutcome transform(RawRetailRecord raw, UUID transformationRunId, Instant now) {
        if (raw.hasParseError()) {
            return quarantine(raw, transformationRunId, "RAW_PARSE_ERROR", raw.parseError(), now);
        }

        String invoice = normalizeRequired(raw.invoice());
        if (invoice == null) {
            return quarantine(raw, transformationRunId, "MISSING_INVOICE", "Invoice is null or blank.", now);
        }

        String stockCode = normalizeRequired(raw.stockCode());
        if (stockCode == null) {
            return quarantine(raw, transformationRunId, "MISSING_STOCK_CODE", "StockCode is null or blank.", now);
        }

        String country = normalizeRequired(raw.country());
        if (country == null) {
            return quarantine(raw, transformationRunId, "MISSING_COUNTRY", "Country is null or blank.", now);
        }

        Integer quantity = parseQuantity(raw.quantity());
        if (quantity == null) {
            return quarantine(
                    raw, transformationRunId, "INVALID_QUANTITY_FORMAT",
                    "Cannot parse quantity as integer: '" + raw.quantity() + "'", now
            );
        }

        BigDecimal unitPrice = parsePrice(raw.price());
        if (unitPrice == null) {
            return quarantine(
                    raw, transformationRunId, "INVALID_PRICE_FORMAT",
                    "Cannot parse price as decimal: '" + raw.price() + "'", now
            );
        }

        Instant invoiceTimestamp = parseInvoiceTimestamp(raw.invoiceDate());
        if (invoiceTimestamp == null) {
            return quarantine(
                    raw, transformationRunId, "INVALID_DATE_FORMAT",
                    "Cannot parse invoice date: '" + raw.invoiceDate() + "'", now
            );
        }

        TransactionType transactionType = classifyTransactionType(invoice, stockCode);
        Optional<ValidationFailure> failure = validator.validate(transactionType, quantity, unitPrice);
        if (failure.isPresent()) {
            ValidationFailure f = failure.get();
            return quarantine(raw, transformationRunId, f.ruleCode(), f.reason(), now);
        }

        BigDecimal scaledPrice = unitPrice.setScale(4, RoundingMode.HALF_UP);
        BigDecimal lineTotal = scaledPrice.multiply(BigDecimal.valueOf(quantity)).setScale(4, RoundingMode.HALF_UP);

        CuratedRetailTransaction curated = new CuratedRetailTransaction(
                null,
                transformationRunId,
                raw.id(),
                raw.runId(),
                invoice,
                stockCode,
                normalizeOptional(raw.description()),
                quantity,
                invoiceTimestamp,
                scaledPrice,
                lineTotal,
                normalizeCustomerId(raw.customerId()),
                country,
                transactionType,
                now
        );
        return TransformOutcome.curated(curated);
    }

    private static TransactionType classifyTransactionType(String invoice, String stockCode) {
        if (invoice.toUpperCase(Locale.ROOT).startsWith("C")) {
            return TransactionType.CANCELLATION;
        }
        if (NON_MERCHANDISE_STOCK_CODES.contains(stockCode.toUpperCase(Locale.ROOT))) {
            return TransactionType.NON_MERCHANDISE;
        }
        return TransactionType.SALE;
    }

    private static Integer parseQuantity(String rawQuantity) {
        String trimmed = normalizeRequired(rawQuantity);
        if (trimmed == null) {
            return null;
        }
        try {
            return Integer.parseInt(trimmed);
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private static BigDecimal parsePrice(String rawPrice) {
        String trimmed = normalizeRequired(rawPrice);
        if (trimmed == null) {
            return null;
        }
        try {
            return new BigDecimal(trimmed);
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private static Instant parseInvoiceTimestamp(String rawDate) {
        String trimmed = normalizeRequired(rawDate);
        if (trimmed == null) {
            return null;
        }
        for (DateTimeFormatter formatter : SUPPORTED_DATE_FORMATS) {
            try {
                return LocalDateTime.parse(trimmed, formatter).toInstant(ZoneOffset.UTC);
            } catch (DateTimeParseException ignored) {
                // try next supported format
            }
        }
        try {
            return Instant.parse(trimmed);
        } catch (DateTimeParseException ex) {
            return null;
        }
    }

    private static String normalizeRequired(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static String normalizeOptional(String value) {
        return normalizeRequired(value);
    }

    private static String normalizeCustomerId(String rawCustomerId) {
        String trimmed = normalizeOptional(rawCustomerId);
        if (trimmed != null && trimmed.endsWith(".0")) {
            return trimmed.substring(0, trimmed.length() - 2);
        }
        return trimmed;
    }

    private static TransformOutcome quarantine(
            RawRetailRecord raw,
            UUID transformationRunId,
            String ruleCode,
            String reason,
            Instant now
    ) {
        return TransformOutcome.quarantined(new QuarantinedRetailRecord(
                null,
                transformationRunId,
                raw.id(),
                raw.runId(),
                ruleCode,
                reason,
                raw.invoice(),
                raw.stockCode(),
                raw.quantity(),
                raw.invoiceDate(),
                raw.price(),
                now
        ));
    }
}
