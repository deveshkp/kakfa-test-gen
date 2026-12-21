package io.kafkagen.model;

import java.util.List;

/**
 * Outcome of running {@code kafkagen assert} against consumed Kafka records.
 */
public record AssertionResult(
        boolean passed,
        int expectedCount,
        int matchedCount,
        List<String> unmatchedDescriptions,
        List<String> details
) {
    public AssertionResult {
        unmatchedDescriptions = unmatchedDescriptions == null ? List.of() : List.copyOf(unmatchedDescriptions);
        details = details == null ? List.of() : List.copyOf(details);
    }

    public static AssertionResult pass(int expectedCount, List<String> details) {
        return new AssertionResult(true, expectedCount, expectedCount, List.of(), details);
    }

    public static AssertionResult fail(
            int expectedCount,
            int matchedCount,
            List<String> unmatchedDescriptions,
            List<String> details
    ) {
        return new AssertionResult(false, expectedCount, matchedCount, unmatchedDescriptions, details);
    }
}
