package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import io.kafkagen.model.DatasetRecord;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecordMatcherTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode json(String raw) {
        try {
            return MAPPER.readTree(raw);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void lazyModeMatchesSubsetAndIgnoresExtraFieldsAndHeaders() {
        DatasetRecord expected = new DatasetRecord(
                "orders",
                json("\"ord-1\""),
                json("{\"id\":1,\"customer\":{\"name\":\"Ada\"},\"items\":[{\"sku\":\"A\"}]}"),
                Map.of("source", "api"),
                null, null, null, null
        );
        DatasetRecord actual = new DatasetRecord(
                "orders",
                json("\"ord-1\""),
                json("{\"id\":1.0,\"extra\":true,\"customer\":{\"name\":\"Ada\",\"tier\":\"gold\"},"
                        + "\"items\":[{\"sku\":\"A\",\"qty\":2},{\"sku\":\"B\",\"qty\":1}]}"),
                Map.of("source", "api", "trace-id", "xyz"),
                1000L, 0, null, null
        );

        RecordMatcher.MatchResult result = RecordMatcher.match(expected, actual, false);
        assertTrue(result.matched(), result.summary());
    }

    @Test
    void strictModeRejectsExtraFieldsExtraHeadersAndArraySizeMismatch() {
        DatasetRecord expected = new DatasetRecord(
                "orders",
                json("\"ord-1\""),
                json("{\"id\":1,\"items\":[1,2]}"),
                Map.of("source", "api"),
                null, null, null, null
        );
        DatasetRecord actual = new DatasetRecord(
                "orders",
                json("\"ord-1\""),
                json("{\"id\":1,\"extra\":\"nope\",\"items\":[1,2,3]}"),
                Map.of("source", "api", "extra-h", "1"),
                1000L, 0, null, null
        );

        RecordMatcher.MatchResult result = RecordMatcher.match(expected, actual, true);
        assertFalse(result.matched());
        String summary = result.summary();
        assertTrue(summary.contains("value.extra"), summary);
        assertTrue(summary.contains("value.items"), summary);
        assertTrue(summary.contains("headers.extra-h"), summary);
    }

    @Test
    void strictModeAcceptsExactEqualityWithNumericEquivalence() {
        DatasetRecord expected = new DatasetRecord(
                "metrics",
                json("\"m1\""),
                json("{\"count\":42,\"ratio\":1.50,\"active\":true}"),
                Map.of("env", "prod"),
                null, null, null, null
        );
        DatasetRecord actual = new DatasetRecord(
                "metrics",
                json("\"m1\""),
                json("{\"count\":42.0,\"ratio\":1.5,\"active\":true}"),
                Map.of("env", "prod"),
                null, null, null, null
        );

        assertTrue(RecordMatcher.match(expected, actual, true).matched());
    }

    @Test
    void rejectsTypeMismatchesBetweenNumberStringAndBoolean() {
        assertFalse(RecordMatcher.matchJson("value", json("1"), json("\"1\""), false).matched());
        assertFalse(RecordMatcher.matchJson("value", json("true"), json("1"), false).matched());
        assertFalse(RecordMatcher.matchJson("value", json("false"), json("\"false\""), true).matched());
    }

    @Test
    void handlesTombstonesExplicitly() {
        DatasetRecord expectedTombstone = new DatasetRecord(
                "users", json("\"u1\""), NullNode.instance, Map.of(), null, null, null, null);
        DatasetRecord actualTombstone = new DatasetRecord(
                "users", json("\"u1\""), null, Map.of(), null, null, null, null);
        DatasetRecord actualValue = new DatasetRecord(
                "users", json("\"u1\""), json("{\"name\":\"Bob\"}"), Map.of(), null, null, null, null);

        assertTrue(RecordMatcher.match(expectedTombstone, actualTombstone, false).matched());
        assertTrue(RecordMatcher.match(expectedTombstone, actualTombstone, true).matched());
        RecordMatcher.MatchResult mismatch = RecordMatcher.match(expectedTombstone, actualValue, false);
        assertFalse(mismatch.matched());
        assertTrue(mismatch.summary().contains("value:"), mismatch.summary());
    }

    @Test
    void lazyModeSkipsNullKeyButReportsMissingHeaderAndNestedDiff() {
        DatasetRecord expected = new DatasetRecord(
                "events",
                null,
                json("{\"nested\":{\"status\":\"OK\"}}"),
                Map.of("h1", "v1"),
                null, null, null, null
        );
        DatasetRecord actual = new DatasetRecord(
                "events",
                json("\"any-key\""),
                json("{\"nested\":{\"status\":\"FAIL\"}}"),
                Map.of(),
                null, null, null, null
        );

        RecordMatcher.MatchResult lazy = RecordMatcher.match(expected, actual, false);
        assertFalse(lazy.matched());
        assertFalse(lazy.summary().contains("key:"), lazy.summary());
        assertTrue(lazy.summary().contains("value.nested.status"), lazy.summary());
        assertTrue(lazy.summary().contains("headers.h1"), lazy.summary());

        RecordMatcher.MatchResult strict = RecordMatcher.match(expected, actual, true);
        assertFalse(strict.matched());
        assertTrue(strict.summary().contains("key:"), strict.summary());
    }
}
