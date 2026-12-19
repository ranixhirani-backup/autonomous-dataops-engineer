package com.rani.ai_agent.agent.planning;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import org.springframework.stereotype.Component;

/**
 * Deterministic validator that rejects malformed, unsafe, or non-applicable remediation plan drafts.
 */
@Component
public class RemediationPlanValidator {

    private static final List<String> DISALLOWED_TOKENS = List.of(
            "select ", "insert ", "update ", "delete ", "drop ", "alter ", "truncate ",
            ";--", "bash", "sh -c", "curl ", "rm -rf"
    );

    public void validate(ModelPlanDraft draft, UUID targetIngestionRunId, UUID targetTransformationRunId) {
        if (draft == null || draft.actionType() == null) {
            throw new IllegalArgumentException("Remediation plan must specify a valid actionType.");
        }
        if (draft.rationale() == null || draft.rationale().isBlank()) {
            throw new IllegalArgumentException("Remediation plan must include a non-blank rationale.");
        }
        if (draft.estimatedAffectedRows() < 0) {
            throw new IllegalArgumentException("estimatedAffectedRows must not be negative.");
        }

        if (draft.parameters() != null) {
            for (Map.Entry<String, String> entry : draft.parameters().entrySet()) {
                checkSafeText(entry.getKey());
                checkSafeText(entry.getValue());
            }
        }

        switch (draft.actionType()) {
            case QUARANTINE_INVALID_ROWS, DEDUPLICATE_BATCH, NORMALIZE_FIELDS, MARK_CANCELLATION_TYPE -> {
                if (targetTransformationRunId == null) {
                    throw new IllegalArgumentException(
                            draft.actionType() + " requires a valid targetTransformationRunId."
                    );
                }
            }
            case REPLAY_BATCH, RETRY_TRANSFORMATION -> {
                if (targetIngestionRunId == null) {
                    throw new IllegalArgumentException(
                            draft.actionType() + " requires a valid targetIngestionRunId."
                    );
                }
            }
            case ESCALATE_TO_HUMAN, NO_ACTION_REQUIRED -> {
                // always valid
            }
        }
    }

    private static void checkSafeText(String value) {
        if (value == null) {
            return;
        }
        String lower = value.toLowerCase(Locale.ROOT);
        for (String token : DISALLOWED_TOKENS) {
            if (lower.contains(token)) {
                throw new IllegalArgumentException("Disallowed code/SQL/shell token in plan parameter: " + token);
            }
        }
    }
}
