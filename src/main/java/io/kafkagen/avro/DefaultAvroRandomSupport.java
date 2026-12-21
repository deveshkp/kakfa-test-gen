package io.kafkagen.avro;

import io.kafkagen.model.KafkagenException;
import io.kafkagen.service.AvroRandomSupport;
import org.apache.avro.Conversions;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;

/**
 * Self-contained random Avro datum generator supporting all Avro types, logical types, recursive
 * schema depth guards, and {@code arg.properties} / {@code avro-random-generator.options}
 * annotations.
 */
public class DefaultAvroRandomSupport implements AvroRandomSupport {

    private static final String ARG_PROPERTIES = "arg.properties";
    private static final String OPTIONS_ALIAS = "avro-random-generator.options";
    private static final String ALPHANUMERIC = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    private static final String WORD_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_";
    private static final String DIGITS = "0123456789";

    private static final int MAX_RECURSION_DEPTH = 3;
    private static final int DEFAULT_MIN_LENGTH = 5;
    private static final int DEFAULT_MAX_LENGTH = 16;
    private static final int DEFAULT_MIN_ITERATION = 1;
    private static final int DEFAULT_MAX_ITERATION = 4;

    private static final long MIN_EPOCH_DAY = LocalDate.of(2020, 1, 1).toEpochDay();
    private static final long MAX_EPOCH_DAY = LocalDate.of(2030, 12, 31).toEpochDay();
    private static final long MIN_EPOCH_MILLIS = Instant.parse("2020-01-01T00:00:00Z").toEpochMilli();
    private static final long MAX_EPOCH_MILLIS = Instant.parse("2030-12-31T23:59:59Z").toEpochMilli();

    private static final Conversions.DecimalConversion DECIMAL_CONVERSION = new Conversions.DecimalConversion();

    private final Random random;

    public DefaultAvroRandomSupport() {
        this(new Random());
    }

    public DefaultAvroRandomSupport(Random random) {
        this.random = Objects.requireNonNull(random, "random must not be null");
    }

    @Override
    public List<Object> generateRandom(Schema schema, int iterations, String topic) {
        if (schema == null) {
            throw new KafkagenException(2, "Avro schema must not be null.");
        }
        if (iterations < 0) {
            throw new KafkagenException(2, "Iterations must be >= 0, got: " + iterations);
        }
        List<Object> results = new ArrayList<>(iterations);
        for (int i = 0; i < iterations; i++) {
            results.add(generateValue(schema, null, new HashMap<>()));
        }
        return results;
    }

    private Object generateValue(Schema schema, Schema.Field field, Map<String, Integer> activeDepth) {
        Map<String, Object> argProps = extractArgProperties(schema, field);

        List<?> options = extractOptions(schema, field, argProps);
        if (options != null && !options.isEmpty()) {
            Object chosen = options.get(random.nextInt(options.size()));
            return coerceOption(chosen, schema);
        }

        LogicalType logicalType = schema.getLogicalType();
        return switch (schema.getType()) {
            case NULL -> null;
            case BOOLEAN -> random.nextBoolean();
            case INT -> generateInt(logicalType, argProps);
            case LONG -> generateLong(logicalType, argProps);
            case FLOAT -> generateFloat(argProps);
            case DOUBLE -> generateDouble(argProps);
            case STRING -> generateString(logicalType, argProps);
            case BYTES -> generateBytes(schema, logicalType, argProps);
            case FIXED -> generateFixed(schema, logicalType, argProps);
            case ENUM -> generateEnum(schema);
            case ARRAY -> generateArray(schema, argProps, activeDepth);
            case MAP -> generateMap(schema, argProps, activeDepth);
            case RECORD -> generateRecord(schema, activeDepth);
            case UNION -> generateUnion(schema, field, activeDepth);
        };
    }

    private Integer generateInt(LogicalType logicalType, Map<String, Object> argProps) {
        Range range = extractRange(argProps);
        if (range != null) {
            int min = range.min != null ? range.min.intValue() : 0;
            int max = range.max != null ? range.max.intValue() : Math.max(min, min + 100);
            return randomInt(min, max);
        }
        if (logicalType != null && "date".equals(logicalType.getName())) {
            return (int) randomLong(MIN_EPOCH_DAY, MAX_EPOCH_DAY);
        }
        return randomInt(0, 10_000);
    }

    private Long generateLong(LogicalType logicalType, Map<String, Object> argProps) {
        Range range = extractRange(argProps);
        if (range != null) {
            long min = range.min != null ? range.min.longValue() : 0L;
            long max = range.max != null ? range.max.longValue() : Math.max(min, min + 10_000L);
            return randomLong(min, max);
        }
        if (logicalType != null && "timestamp-millis".equals(logicalType.getName())) {
            return randomLong(MIN_EPOCH_MILLIS, MAX_EPOCH_MILLIS);
        }
        if (logicalType != null && "timestamp-micros".equals(logicalType.getName())) {
            long millis = randomLong(MIN_EPOCH_MILLIS, MAX_EPOCH_MILLIS);
            return millis * 1_000L + random.nextInt(1_000);
        }
        return randomLong(0L, 1_000_000L);
    }

    private Float generateFloat(Map<String, Object> argProps) {
        Range range = extractRange(argProps);
        double min = range != null && range.min != null ? range.min.doubleValue() : 0.0;
        double max = range != null && range.max != null ? range.max.doubleValue() : Math.max(min, 1_000.0);
        return (float) (min + random.nextDouble() * (max - min));
    }

    private Double generateDouble(Map<String, Object> argProps) {
        Range range = extractRange(argProps);
        double min = range != null && range.min != null ? range.min.doubleValue() : 0.0;
        double max = range != null && range.max != null ? range.max.doubleValue() : Math.max(min, 10_000.0);
        return min + random.nextDouble() * (max - min);
    }

    private String generateString(LogicalType logicalType, Map<String, Object> argProps) {
        if (logicalType != null && "uuid".equals(logicalType.getName())) {
            return deterministicUuid().toString();
        }
        Object regex = argProps.get("regex");
        if (regex instanceof String pattern && !pattern.isEmpty()) {
            return generateFromRegex(pattern);
        }
        int len = resolveBoundedInt(argProps.get("length"), DEFAULT_MIN_LENGTH, DEFAULT_MAX_LENGTH);
        return randomChars(ALPHANUMERIC, Math.max(0, len));
    }

    private ByteBuffer generateBytes(Schema schema, LogicalType logicalType, Map<String, Object> argProps) {
        if (logicalType instanceof LogicalTypes.Decimal decimalType) {
            BigDecimal decimal = generateDecimal(decimalType, argProps);
            return DECIMAL_CONVERSION.toBytes(decimal, schema, decimalType);
        }
        int len = resolveBoundedInt(argProps.get("length"), 4, 16);
        byte[] bytes = new byte[Math.max(0, len)];
        random.nextBytes(bytes);
        return ByteBuffer.wrap(bytes);
    }

    private GenericData.Fixed generateFixed(Schema schema, LogicalType logicalType, Map<String, Object> argProps) {
        if (logicalType instanceof LogicalTypes.Decimal decimalType) {
            BigDecimal decimal = generateDecimal(decimalType, argProps);
            return (GenericData.Fixed) DECIMAL_CONVERSION.toFixed(decimal, schema, decimalType);
        }
        byte[] bytes = new byte[schema.getFixedSize()];
        random.nextBytes(bytes);
        return new GenericData.Fixed(schema, bytes);
    }

    private BigDecimal generateDecimal(LogicalTypes.Decimal decimalType, Map<String, Object> argProps) {
        int precision = decimalType.getPrecision();
        int scale = decimalType.getScale();
        Range range = extractRange(argProps);
        if (range != null) {
            double min = range.min != null ? range.min.doubleValue() : 0.0;
            double max = range.max != null ? range.max.doubleValue() : Math.max(min, min + 100.0);
            BigDecimal candidate = BigDecimal.valueOf(min + random.nextDouble() * (max - min))
                    .setScale(scale, RoundingMode.HALF_UP);
            return clampToPrecision(candidate, precision, scale);
        }
        int effectivePrecision = Math.min(precision, 12);
        long maxUnscaled = (long) Math.pow(10, effectivePrecision) - 1L;
        long unscaled = maxUnscaled <= 0 ? 0L : randomLong(0L, maxUnscaled);
        return BigDecimal.valueOf(unscaled, scale);
    }

    private BigDecimal clampToPrecision(BigDecimal value, int precision, int scale) {
        BigInteger maxAbs = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE);
        if (value.unscaledValue().abs().compareTo(maxAbs) <= 0) {
            return value;
        }
        BigInteger clamped = value.signum() < 0 ? maxAbs.negate() : maxAbs;
        return new BigDecimal(clamped, scale);
    }

    private GenericData.EnumSymbol generateEnum(Schema schema) {
        List<String> symbols = schema.getEnumSymbols();
        String chosen = symbols.get(random.nextInt(symbols.size()));
        return new GenericData.EnumSymbol(schema, chosen);
    }

    private GenericData.Array<Object> generateArray(
            Schema schema,
            Map<String, Object> argProps,
            Map<String, Integer> activeDepth
    ) {
        if (isRecursionLimitReached(schema.getElementType(), activeDepth)) {
            return new GenericData.Array<>(0, schema);
        }
        int count = resolveBoundedInt(argProps.get("iteration"), DEFAULT_MIN_ITERATION, DEFAULT_MAX_ITERATION);
        GenericData.Array<Object> array = new GenericData.Array<>(Math.max(0, count), schema);
        for (int i = 0; i < count; i++) {
            array.add(generateValue(schema.getElementType(), null, activeDepth));
        }
        return array;
    }

    private Map<String, Object> generateMap(
            Schema schema,
            Map<String, Object> argProps,
            Map<String, Integer> activeDepth
    ) {
        if (isRecursionLimitReached(schema.getValueType(), activeDepth)) {
            return new LinkedHashMap<>();
        }
        int count = resolveBoundedInt(argProps.get("iteration"), DEFAULT_MIN_ITERATION, DEFAULT_MAX_ITERATION);
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            String key = "key_" + i + "_" + randomChars("abcdefghijklmnopqrstuvwxyz", 4);
            map.put(key, generateValue(schema.getValueType(), null, activeDepth));
        }
        return map;
    }

    private GenericRecord generateRecord(Schema schema, Map<String, Integer> activeDepth) {
        String name = schema.getFullName();
        int current = activeDepth.getOrDefault(name, 0);
        if (current >= MAX_RECURSION_DEPTH) {
            throw new KafkagenException(
                    "Recursion depth limit (" + MAX_RECURSION_DEPTH
                            + ") exceeded for non-nullable recursive record '" + name + "'."
            );
        }
        activeDepth.put(name, current + 1);
        try {
            GenericRecord record = new GenericData.Record(schema);
            for (Schema.Field field : schema.getFields()) {
                record.put(field.name(), generateValue(field.schema(), field, activeDepth));
            }
            return record;
        } finally {
            if (current == 0) {
                activeDepth.remove(name);
            } else {
                activeDepth.put(name, current);
            }
        }
    }

    private Object generateUnion(Schema unionSchema, Schema.Field field, Map<String, Integer> activeDepth) {
        List<Schema> branches = unionSchema.getTypes();
        if (branches.isEmpty()) {
            return null;
        }
        boolean hasNull = branches.stream().anyMatch(b -> b.getType() == Schema.Type.NULL);
        boolean anyBranchAtLimit = branches.stream()
                .anyMatch(b -> b.getType() != Schema.Type.NULL && isRecursionLimitReached(b, activeDepth));
        if (anyBranchAtLimit && hasNull) {
            return null;
        }

        List<Schema> safeBranches = branches.stream()
                .filter(b -> !isRecursionLimitReached(b, activeDepth))
                .toList();
        if (safeBranches.isEmpty()) {
            throw new KafkagenException("Unable to pick non-recursive branch for union " + unionSchema);
        }

        // Favor non-null branch (~75%) for richer generated data when union is nullable
        List<Schema> nonNull = safeBranches.stream()
                .filter(b -> b.getType() != Schema.Type.NULL)
                .toList();
        Schema chosen;
        if (hasNull && !nonNull.isEmpty() && random.nextInt(4) > 0) {
            chosen = nonNull.get(random.nextInt(nonNull.size()));
        } else {
            chosen = safeBranches.get(random.nextInt(safeBranches.size()));
        }
        return generateValue(chosen, field, activeDepth);
    }

    private boolean isRecursionLimitReached(Schema schema, Map<String, Integer> activeDepth) {
        return schema.getType() == Schema.Type.RECORD
                && activeDepth.getOrDefault(schema.getFullName(), 0) >= MAX_RECURSION_DEPTH;
    }

    private Object coerceOption(Object option, Schema schema) {
        if (option == null || option == JsonProperties.NULL_VALUE) {
            return null;
        }
        return switch (schema.getType()) {
            case NULL -> null;
            case ENUM -> new GenericData.EnumSymbol(schema, option.toString());
            case STRING -> option.toString();
            case INT -> option instanceof Number n ? n.intValue() : Integer.parseInt(option.toString());
            case LONG -> option instanceof Number n ? n.longValue() : Long.parseLong(option.toString());
            case FLOAT -> option instanceof Number n ? n.floatValue() : Float.parseFloat(option.toString());
            case DOUBLE -> option instanceof Number n ? n.doubleValue() : Double.parseDouble(option.toString());
            case BOOLEAN -> option instanceof Boolean b ? b : Boolean.parseBoolean(option.toString());
            case BYTES -> ByteBuffer.wrap(option.toString().getBytes(StandardCharsets.UTF_8));
            case FIXED -> {
                byte[] src = option.toString().getBytes(StandardCharsets.UTF_8);
                byte[] fixed = new byte[schema.getFixedSize()];
                System.arraycopy(src, 0, fixed, 0, Math.min(src.length, fixed.length));
                yield new GenericData.Fixed(schema, fixed);
            }
            case UNION -> {
                for (Schema branch : schema.getTypes()) {
                    if (branch.getType() == Schema.Type.NULL) {
                        continue;
                    }
                    try {
                        if (branch.getType() == Schema.Type.ENUM && !branch.hasEnumSymbol(option.toString())) {
                            continue;
                        }
                        if (matchesOptionType(option, branch)) {
                            yield coerceOption(option, branch);
                        }
                    } catch (RuntimeException ignored) {
                    }
                }
                yield option;
            }
            default -> option;
        };
    }

    private static boolean matchesOptionType(Object option, Schema branch) {
        return switch (branch.getType()) {
            case STRING, ENUM -> option instanceof String;
            case BOOLEAN -> option instanceof Boolean;
            case INT, LONG, FLOAT, DOUBLE -> option instanceof Number;
            default -> false;
        };
    }

    private Map<String, Object> extractArgProperties(Schema schema, Schema.Field field) {
        Map<String, Object> merged = new LinkedHashMap<>();
        putArgMap(merged, schema.getObjectProp(ARG_PROPERTIES));
        if (field != null) {
            putArgMap(merged, field.getObjectProp(ARG_PROPERTIES));
        }
        return merged;
    }

    private static void putArgMap(Map<String, Object> target, Object prop) {
        if (prop instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                target.put(String.valueOf(entry.getKey()), entry.getValue());
            }
        }
    }

    private List<?> extractOptions(Schema schema, Schema.Field field, Map<String, Object> argProps) {
        Object fromArg = argProps.get("options");
        if (fromArg instanceof List<?> list) {
            return list;
        }
        if (field != null) {
            Object alias = field.getObjectProp(OPTIONS_ALIAS);
            if (alias instanceof List<?> list) {
                return list;
            }
        }
        Object schemaAlias = schema.getObjectProp(OPTIONS_ALIAS);
        if (schemaAlias instanceof List<?> list) {
            return list;
        }
        return null;
    }

    private Range extractRange(Map<String, Object> argProps) {
        Object raw = argProps.get("range");
        if (!(raw instanceof Map<?, ?> map)) {
            return null;
        }
        Number min = toNumber(map.get("min"));
        Number max = toNumber(map.get("max"));
        if (min == null && max == null) {
            return null;
        }
        return new Range(min, max);
    }

    private int resolveBoundedInt(Object spec, int defaultMin, int defaultMax) {
        if (spec instanceof Number n) {
            return n.intValue();
        }
        if (spec instanceof Map<?, ?> map) {
            Number minNum = toNumber(map.get("min"));
            Number maxNum = toNumber(map.get("max"));
            int min = minNum != null ? minNum.intValue() : defaultMin;
            int max = maxNum != null ? maxNum.intValue() : Math.max(min, defaultMax);
            return randomInt(min, max);
        }
        return randomInt(defaultMin, defaultMax);
    }

    private static Number toNumber(Object value) {
        if (value instanceof Number n) {
            return n;
        }
        if (value instanceof String s) {
            try {
                if (s.contains(".") || s.contains("e") || s.contains("E")) {
                    return Double.parseDouble(s);
                }
                return Long.parseLong(s);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    private UUID deterministicUuid() {
        long msb = random.nextLong();
        long lsb = random.nextLong();
        msb = (msb & 0xffffffffffff0fffL) | 0x0000000000004000L;
        lsb = (lsb & 0x3fffffffffffffffL) | 0x8000000000000000L;
        return new UUID(msb, lsb);
    }

    private String randomChars(String alphabet, int length) {
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(alphabet.charAt(random.nextInt(alphabet.length())));
        }
        return sb.toString();
    }

    private int randomInt(int minInclusive, int maxInclusive) {
        if (maxInclusive <= minInclusive) {
            return minInclusive;
        }
        long bound = (long) maxInclusive - (long) minInclusive + 1L;
        if (bound <= Integer.MAX_VALUE) {
            return minInclusive + random.nextInt((int) bound);
        }
        return (int) randomLong(minInclusive, maxInclusive);
    }

    private long randomLong(long minInclusive, long maxInclusive) {
        if (maxInclusive <= minInclusive) {
            return minInclusive;
        }
        long range = maxInclusive - minInclusive;
        if (range < Long.MAX_VALUE) {
            long offset = Math.floorMod(random.nextLong(), range + 1L);
            return minInclusive + offset;
        }
        return minInclusive + (random.nextLong() >>> 1);
    }

    /**
     * Generates a string matching common regex constructs: character classes, ranges, shorthands
     * ({@code \d}, {@code \w}, {@code \s}), quantifiers ({@code {n}}, {@code {m,n}}, {@code ?},
     * {@code +}, {@code *}), simple parenthesized alternations, and escaped literals.
     */
    private String generateFromRegex(String pattern) {
        StringBuilder out = new StringBuilder();
        int i = 0;
        int len = pattern.length();
        while (i < len) {
            char c = pattern.charAt(i);
            if (c == '^' || c == '$') {
                i++;
                continue;
            }
            String atomPool = null;
            String groupLiteral = null;
            if (c == '\\' && i + 1 < len) {
                char escaped = pattern.charAt(i + 1);
                i += 2;
                atomPool = switch (escaped) {
                    case 'd' -> DIGITS;
                    case 'w' -> WORD_CHARS;
                    case 's' -> " ";
                    default -> String.valueOf(escaped);
                };
            } else if (c == '[') {
                int close = findClosingBracket(pattern, i + 1);
                if (close > i) {
                    atomPool = expandCharClass(pattern.substring(i + 1, close));
                    i = close + 1;
                } else {
                    atomPool = "[";
                    i++;
                }
            } else if (c == '(') {
                int close = pattern.indexOf(')', i + 1);
                if (close > i) {
                    String inner = pattern.substring(i + 1, close);
                    String[] choices = inner.split("\\|");
                    groupLiteral = choices[random.nextInt(choices.length)];
                    i = close + 1;
                } else {
                    atomPool = "(";
                    i++;
                }
            } else if (c == '.') {
                atomPool = ALPHANUMERIC;
                i++;
            } else {
                atomPool = String.valueOf(c);
                i++;
            }

            QuantifierResult quantifier = parseQuantifier(pattern, i);
            i = quantifier.nextIndex;
            int count = randomInt(quantifier.min, quantifier.max);
            if (groupLiteral != null) {
                for (int k = 0; k < count; k++) {
                    out.append(generateFromRegex(groupLiteral));
                }
            } else if (atomPool != null && !atomPool.isEmpty()) {
                out.append(randomChars(atomPool, count));
            }
        }
        return out.toString();
    }

    private int findClosingBracket(String pattern, int start) {
        for (int i = start; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '\\') {
                i++;
            } else if (c == ']') {
                return i;
            }
        }
        return -1;
    }

    private String expandCharClass(String spec) {
        StringBuilder chars = new StringBuilder();
        int i = 0;
        while (i < spec.length()) {
            char c = spec.charAt(i);
            if (c == '\\' && i + 1 < spec.length()) {
                char escaped = spec.charAt(i + 1);
                chars.append(switch (escaped) {
                    case 'd' -> DIGITS;
                    case 'w' -> WORD_CHARS;
                    case 's' -> " ";
                    default -> String.valueOf(escaped);
                });
                i += 2;
                continue;
            }
            if (i + 2 < spec.length() && spec.charAt(i + 1) == '-' && spec.charAt(i + 2) != ']') {
                char end = spec.charAt(i + 2);
                for (char ch = c; ch <= end; ch++) {
                    chars.append(ch);
                }
                i += 3;
            } else {
                chars.append(c);
                i++;
            }
        }
        return chars.isEmpty() ? ALPHANUMERIC : chars.toString();
    }

    private QuantifierResult parseQuantifier(String pattern, int index) {
        if (index >= pattern.length()) {
            return new QuantifierResult(1, 1, index);
        }
        char c = pattern.charAt(index);
        if (c == '?') {
            return new QuantifierResult(0, 1, index + 1);
        }
        if (c == '+') {
            return new QuantifierResult(1, 5, index + 1);
        }
        if (c == '*') {
            return new QuantifierResult(0, 5, index + 1);
        }
        if (c == '{') {
            int close = pattern.indexOf('}', index + 1);
            if (close > index) {
                String body = pattern.substring(index + 1, close).trim();
                try {
                    if (body.contains(",")) {
                        String[] parts = body.split(",", -1);
                        int min = Integer.parseInt(parts[0].trim());
                        int max = parts[1].trim().isEmpty() ? min + 5 : Integer.parseInt(parts[1].trim());
                        return new QuantifierResult(min, Math.max(min, max), close + 1);
                    }
                    int exact = Integer.parseInt(body);
                    return new QuantifierResult(exact, exact, close + 1);
                } catch (NumberFormatException ignored) {
                }
            }
        }
        return new QuantifierResult(1, 1, index);
    }

    private record Range(Number min, Number max) {
    }

    private record QuantifierResult(int min, int max, int nextIndex) {
    }
}
