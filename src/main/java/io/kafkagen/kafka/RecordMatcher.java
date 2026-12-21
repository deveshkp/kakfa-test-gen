package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import io.kafkagen.model.DatasetRecord;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Pure JSON/record matcher used by {@code kafkagen assert}.
 * Supports strict exact equality and lazy recursive subset matching with diff descriptions.
 */
public final class RecordMatcher {

    /**
     * Result of matching an expected record/JSON node against an actual record/JSON node.
     */
    public record MatchResult(boolean matched, List<String> diffs) {
        public MatchResult {
            diffs = diffs == null ? List.of() : List.copyOf(diffs);
        }

        public static MatchResult ok() {
            return new MatchResult(true, List.of());
        }

        public static MatchResult mismatch(List<String> diffs) {
            return new MatchResult(false, diffs);
        }

        public String summary() {
            return diffs.isEmpty() ? "matched" : String.join("; ", diffs);
        }
    }

    private RecordMatcher() {
    }

    /**
     * Compares an expected {@link DatasetRecord} against an actual consumed record.
     * <ul>
     *   <li>{@code key}: compared when expected key is non-null (including JSON {@code null}),
     *       and always compared in strict mode.</li>
     *   <li>{@code value}: always compared, including explicit {@code null} tombstones.</li>
     *   <li>{@code headers}: every expected header must match in actual; in strict mode,
     *       unexpected extra headers also fail.</li>
     * </ul>
     */
    public static MatchResult match(DatasetRecord expected, DatasetRecord actual, boolean strict) {
        List<String> diffs = new ArrayList<>();

        if (expected.key() != null || strict) {
            compareNodes("key", expected.key(), actual.key(), strict, diffs);
        }

        compareNodes("value", expected.value(), actual.value(), strict, diffs);

        compareHeaders(expected.headers(), actual.headers(), strict, diffs);

        return diffs.isEmpty() ? MatchResult.ok() : MatchResult.mismatch(diffs);
    }

    /**
     * Compares two JSON nodes recursively under the given path label.
     */
    public static MatchResult matchJson(String path, JsonNode expected, JsonNode actual, boolean strict) {
        List<String> diffs = new ArrayList<>();
        compareNodes(path == null || path.isBlank() ? "$" : path, expected, actual, strict, diffs);
        return diffs.isEmpty() ? MatchResult.ok() : MatchResult.mismatch(diffs);
    }

    private static void compareHeaders(
            Map<String, String> expected,
            Map<String, String> actual,
            boolean strict,
            List<String> diffs
    ) {
        for (Map.Entry<String, String> entry : expected.entrySet()) {
            String key = entry.getKey();
            if (!actual.containsKey(key)) {
                diffs.add("headers." + key + ": missing header (expected " + formatString(entry.getValue()) + ")");
            } else if (!Objects.equals(entry.getValue(), actual.get(key))) {
                diffs.add("headers." + key + ": expected " + formatString(entry.getValue())
                        + ", got " + formatString(actual.get(key)));
            }
        }
        if (strict) {
            for (String actualKey : actual.keySet()) {
                if (!expected.containsKey(actualKey)) {
                    diffs.add("headers." + actualKey + ": unexpected extra header (value "
                            + formatString(actual.get(actualKey)) + ")");
                }
            }
        }
    }

    private static void compareNodes(
            String path,
            JsonNode expected,
            JsonNode actual,
            boolean strict,
            List<String> diffs
    ) {
        boolean expNull = isJsonNull(expected);
        boolean actNull = isJsonNull(actual);
        if (expNull && actNull) {
            return;
        }
        if (expNull || actNull) {
            diffs.add(path + ": expected " + describe(expected) + ", got " + describe(actual));
            return;
        }

        if (expected.isObject()) {
            if (!actual.isObject()) {
                diffs.add(path + ": expected object " + describe(expected) + ", got " + describe(actual));
                return;
            }
            compareObjects(path, expected, actual, strict, diffs);
            return;
        }

        if (expected.isArray()) {
            if (!actual.isArray()) {
                diffs.add(path + ": expected array " + describe(expected) + ", got " + describe(actual));
                return;
            }
            compareArrays(path, expected, actual, strict, diffs);
            return;
        }

        if (expected.isBoolean()) {
            if (!actual.isBoolean() || expected.booleanValue() != actual.booleanValue()) {
                diffs.add(path + ": expected " + describe(expected) + ", got " + describe(actual));
            }
            return;
        }

        if (expected.isNumber()) {
            if (!actual.isNumber() || !numbersEqual(expected, actual)) {
                diffs.add(path + ": expected " + describe(expected) + ", got " + describe(actual));
            }
            return;
        }

        if (expected.isTextual()) {
            if (!actual.isTextual() || !expected.textValue().equals(actual.textValue())) {
                diffs.add(path + ": expected " + describe(expected) + ", got " + describe(actual));
            }
            return;
        }

        if (expected.isBinary()) {
            if (!actual.isBinary()) {
                diffs.add(path + ": expected binary " + describe(expected) + ", got " + describe(actual));
                return;
            }
            try {
                if (!Arrays.equals(expected.binaryValue(), actual.binaryValue())) {
                    diffs.add(path + ": binary mismatch (expected " + describe(expected)
                            + ", got " + describe(actual) + ")");
                }
            } catch (Exception e) {
                diffs.add(path + ": unable to compare binary values: " + e.getMessage());
            }
            return;
        }

        if (!expected.equals(actual)) {
            diffs.add(path + ": expected " + describe(expected) + ", got " + describe(actual));
        }
    }

    private static void compareObjects(
            String path,
            JsonNode expected,
            JsonNode actual,
            boolean strict,
            List<String> diffs
    ) {
        Set<String> expectedFields = new LinkedHashSet<>();
        Iterator<Map.Entry<String, JsonNode>> fields = expected.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            String fieldName = entry.getKey();
            expectedFields.add(fieldName);
            String fieldPath = path + "." + fieldName;
            if (!actual.has(fieldName)) {
                diffs.add(fieldPath + ": missing field (expected " + describe(entry.getValue()) + ")");
            } else {
                compareNodes(fieldPath, entry.getValue(), actual.get(fieldName), strict, diffs);
            }
        }
        if (strict) {
            Iterator<String> actualFieldNames = actual.fieldNames();
            while (actualFieldNames.hasNext()) {
                String fieldName = actualFieldNames.next();
                if (!expectedFields.contains(fieldName)) {
                    diffs.add(path + "." + fieldName + ": unexpected extra field (got "
                            + describe(actual.get(fieldName)) + ")");
                }
            }
        }
    }

    private static void compareArrays(
            String path,
            JsonNode expected,
            JsonNode actual,
            boolean strict,
            List<String> diffs
    ) {
        if (strict && expected.size() != actual.size()) {
            diffs.add(path + ": expected array size " + expected.size() + ", got " + actual.size());
        } else if (!strict && actual.size() < expected.size()) {
            diffs.add(path + ": expected array size at least " + expected.size() + ", got " + actual.size());
        }
        int limit = Math.min(expected.size(), actual.size());
        for (int i = 0; i < limit; i++) {
            compareNodes(path + "[" + i + "]", expected.get(i), actual.get(i), strict, diffs);
        }
    }

    private static boolean numbersEqual(JsonNode expected, JsonNode actual) {
        if (expected.isFloatingPointNumber() || actual.isFloatingPointNumber()) {
            double e = expected.doubleValue();
            double a = actual.doubleValue();
            if (Double.isNaN(e) || Double.isNaN(a) || Double.isInfinite(e) || Double.isInfinite(a)) {
                return Double.compare(e, a) == 0;
            }
        }
        return expected.decimalValue().compareTo(actual.decimalValue()) == 0;
    }

    private static boolean isJsonNull(JsonNode node) {
        return node == null || node.isNull() || node.isMissingNode();
    }

    private static String describe(JsonNode node) {
        if (isJsonNull(node)) {
            return "null";
        }
        String text = node.toString();
        if (text.length() > 120) {
            return text.substring(0, 117) + "...";
        }
        return text;
    }

    private static String formatString(String value) {
        return value == null ? "null" : "\"" + value + "\"";
    }
}
