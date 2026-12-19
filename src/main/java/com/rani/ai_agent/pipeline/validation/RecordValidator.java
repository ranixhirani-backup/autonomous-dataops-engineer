package com.rani.ai_agent.pipeline.validation;

import java.math.BigDecimal;
import java.util.Optional;

import com.rani.ai_agent.pipeline.curated.TransactionType;
import org.springframework.stereotype.Component;

/**
 * Enforces deterministic domain validation rules on parsed retail transaction fields.
 */
@Component
public class RecordValidator {

    public Optional<ValidationFailure> validate(TransactionType type, int quantity, BigDecimal unitPrice) {
        if (quantity == 0) {
            return Optional.of(new ValidationFailure(
                    "ZERO_QUANTITY",
                    "Quantity must not be zero."
            ));
        }
        if (unitPrice.compareTo(BigDecimal.ZERO) < 0) {
            return Optional.of(new ValidationFailure(
                    "NEGATIVE_PRICE",
                    "Unit price must not be negative: " + unitPrice
            ));
        }
        if (type == TransactionType.SALE && unitPrice.compareTo(BigDecimal.ZERO) == 0) {
            return Optional.of(new ValidationFailure(
                    "ZERO_PRICE_SALE",
                    "Sale transaction has zero unit price."
            ));
        }
        if (type == TransactionType.CANCELLATION && quantity > 0) {
            return Optional.of(new ValidationFailure(
                    "NON_NEGATIVE_CANCELLATION",
                    "Cancellation invoice must have negative quantity, got: " + quantity
            ));
        }
        if (type == TransactionType.SALE && quantity < 0) {
            return Optional.of(new ValidationFailure(
                    "NEGATIVE_SALE_QUANTITY",
                    "Non-cancellation sale row has negative quantity: " + quantity
            ));
        }
        return Optional.empty();
    }
}
