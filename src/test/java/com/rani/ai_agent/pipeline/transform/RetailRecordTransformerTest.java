package com.rani.ai_agent.pipeline.transform;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.rani.ai_agent.pipeline.curated.CuratedRetailTransaction;
import com.rani.ai_agent.pipeline.curated.TransactionType;
import com.rani.ai_agent.pipeline.raw.RawRetailRecord;
import com.rani.ai_agent.pipeline.validation.RecordValidator;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RetailRecordTransformerTest {

    private final RetailRecordTransformer transformer = new RetailRecordTransformer(new RecordValidator());
    private final UUID ingestionRunId = UUID.randomUUID();
    private final UUID transformRunId = UUID.randomUUID();
    private final Instant now = Instant.parse("2026-12-10T10:00:00Z");

    @Test
    void transformsValidSaleWithExcelDateAndNormalizedCustomerId() {
        RawRetailRecord raw = rawRecord("489434", "85048", " 15CM GLASS BALL ", "12", "12/1/09 7:45", "6.95", "13085.0", " United Kingdom ", null);

        TransformOutcome outcome = transformer.transform(raw, transformRunId, now);

        assertThat(outcome.isCurated()).isTrue();
        CuratedRetailTransaction tx = outcome.curated();
        assertThat(tx.transactionType()).isEqualTo(TransactionType.SALE);
        assertThat(tx.description()).isEqualTo("15CM GLASS BALL");
        assertThat(tx.quantity()).isEqualTo(12);
        assertThat(tx.unitPrice()).isEqualByComparingTo(new BigDecimal("6.9500"));
        assertThat(tx.lineTotal()).isEqualByComparingTo(new BigDecimal("83.4000"));
        assertThat(tx.customerId()).isEqualTo("13085");
        assertThat(tx.country()).isEqualTo("United Kingdom");
        assertThat(tx.invoiceTimestamp()).isEqualTo(Instant.parse("2009-12-01T07:45:00Z"));
    }

    @Test
    void classifiesCancellationsAndNonMerchandiseProperly() {
        RawRetailRecord cancellation = rawRecord("C489449", "22087", "PAPER BUNTING", "-12", "12/1/09 10:33", "2.95", "16321", "Australia", null);
        RawRetailRecord postage = rawRecord("489440", "POST", "POSTAGE", "1", "12/1/09 9:00", "18.00", "13085", "France", null);

        TransformOutcome cancelOutcome = transformer.transform(cancellation, transformRunId, now);
        TransformOutcome postOutcome = transformer.transform(postage, transformRunId, now);

        assertThat(cancelOutcome.isCurated()).isTrue();
        assertThat(cancelOutcome.curated().transactionType()).isEqualTo(TransactionType.CANCELLATION);
        assertThat(cancelOutcome.curated().lineTotal()).isEqualByComparingTo(new BigDecimal("-35.4000"));

        assertThat(postOutcome.isCurated()).isTrue();
        assertThat(postOutcome.curated().transactionType()).isEqualTo(TransactionType.NON_MERCHANDISE);
    }

    @Test
    void quarantinesInvalidAndMalformedRowsWithSpecificRuleCodes() {
        assertRuleCode(rawRecord("489464", "21733", "ITEM", "1", "12/1/09 8:00", "0", "13085", "UK", null), "ZERO_PRICE_SALE");
        assertRuleCode(rawRecord("489500", "21733", "ITEM", "-5", "12/1/09 8:00", "2.50", "13085", "UK", null), "NEGATIVE_SALE_QUANTITY");
        assertRuleCode(rawRecord("C489501", "21733", "ITEM", "5", "12/1/09 8:00", "2.50", "13085", "UK", null), "NON_NEGATIVE_CANCELLATION");
        assertRuleCode(rawRecord("489502", "21733", "ITEM", "1", "not-a-date", "2.50", "13085", "UK", null), "INVALID_DATE_FORMAT");
        assertRuleCode(rawRecord("489503", null, "ITEM", "1", "12/1/09 8:00", "2.50", "13085", "UK", "StockCode is blank"), "RAW_PARSE_ERROR");
    }

    private void assertRuleCode(RawRetailRecord raw, String expectedRule) {
        TransformOutcome outcome = transformer.transform(raw, transformRunId, now);
        assertThat(outcome.isCurated()).isFalse();
        assertThat(outcome.quarantined().ruleCode()).isEqualTo(expectedRule);
    }

    private RawRetailRecord rawRecord(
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
        return new RawRetailRecord(
                1L,
                ingestionRunId,
                "Year 2009-2010",
                2L,
                invoice,
                stockCode,
                description,
                quantity,
                invoiceDate,
                price,
                customerId,
                country,
                parseError,
                now
        );
    }
}
