package io.kafkagen.avro;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.FloatNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.service.AvroJsonSupport;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.UnresolvedUnionException;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericEnumSymbol;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Default {@link AvroJsonSupport} converting between Jackson {@link JsonNode} values and Apache
 * Avro generic objects with support for defaults, wrapped/unwrapped unions, and logical types.
 *
 * <p>Binary {@code bytes} and {@code fixed} values (without a {@code decimal} logical type) are
 * encoded as Base64 strings in JSON output for lossless, readable roundtrips.
 */
public class DefaultAvroJsonSupport implements AvroJsonSupport {

    private static final JsonNodeFactory NODE_FACTORY = JsonNodeFactory.instance;
    private static final Conversions.DecimalConversion DECIMAL_CONVERSION = new Conversions.DecimalConversion();
    private static final BigInteger MIN_INT = BigInteger.valueOf(Integer.MIN_VALUE);
    private static final BigInteger MAX_INT = BigInteger.valueOf(Integer.MAX_VALUE);
    private static final BigInteger MIN_LONG = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger MAX_LONG = BigInteger.valueOf(Long.MAX_VALUE);

    public DefaultAvroJsonSupport() {
    }

    @Override
    public Schema parseAvroSchema(Path schemaFile) {
        if (schemaFile == null) {
            throw new KafkagenException(2, "Avro schema file path must not be null.");
        }
        try {
            String content = Files.readString(schemaFile, StandardCharsets.UTF_8);
            return parseAvroSchemaString(content);
        } catch (IOException e) {
            throw new KafkagenException("Failed to read Avro schema file '" + schemaFile + "': " + e.getMessage(), e);
        }
    }

    @Override
    public Schema parseAvroSchemaString(String schemaJson) {
        if (schemaJson == null || schemaJson.isBlank()) {
            throw new KafkagenException(2, "Avro schema definition must not be blank.");
        }
        try {
            return new Schema.Parser().parse(schemaJson);
        } catch (RuntimeException e) {
            throw new KafkagenException("Invalid Avro schema: " + e.getMessage(), e);
        }
    }

    @Override
    public Object jsonToAvro(JsonNode json, Schema schema) {
        if (schema == null) {
            throw new KafkagenException(2, "Avro schema must not be null.");
        }
        return convertJsonToAvro(json == null ? NullNode.instance : json, schema, "$");
    }

    @Override
    public JsonNode avroToJson(Object avroValue, Schema schema, boolean pretty) {
        if (schema == null) {
            throw new KafkagenException(2, "Avro schema must not be null.");
        }
        return convertAvroToJson(avroValue, schema, pretty, "$");
    }

    private Object convertJsonToAvro(JsonNode node, Schema schema, String path) {
        if (node == null || node.isNull()) {
            if (schema.getType() == Schema.Type.NULL) {
                return null;
            }
            if (schema.getType() == Schema.Type.UNION && hasNullBranch(schema)) {
                return null;
            }
            throw new KafkagenException("Null value is not allowed at " + path + " for schema " + describe(schema));
        }

        LogicalType logicalType = schema.getLogicalType();
        return switch (schema.getType()) {
            case NULL -> throw new KafkagenException(
                    "Expected null at " + path + ", got " + node.getNodeType());
            case BOOLEAN -> toBoolean(node, path);
            case INT -> toInt(node, schema, logicalType, path);
            case LONG -> toLong(node, schema, logicalType, path);
            case FLOAT -> toFloat(node, path);
            case DOUBLE -> toDouble(node, path);
            case STRING -> toStringValue(node, logicalType, path);
            case BYTES -> toBytes(node, schema, logicalType, path);
            case FIXED -> toFixed(node, schema, logicalType, path);
            case ENUM -> toEnum(node, schema, path);
            case ARRAY -> toArray(node, schema, path);
            case MAP -> toMap(node, schema, path);
            case RECORD -> toRecord(node, schema, path);
            case UNION -> toUnion(node, schema, path);
        };
    }

    private Object toBoolean(JsonNode node, String path) {
        if (!node.isBoolean()) {
            throw new KafkagenException("Expected boolean at " + path + ", got " + node.getNodeType());
        }
        return node.booleanValue();
    }

    private Integer toInt(JsonNode node, Schema schema, LogicalType logicalType, String path) {
        if (logicalType != null && "date".equals(logicalType.getName())) {
            if (node.isTextual()) {
                try {
                    return Math.toIntExact(LocalDate.parse(node.textValue()).toEpochDay());
                } catch (DateTimeParseException | ArithmeticException e) {
                    throw new KafkagenException(
                            "Invalid ISO date '" + node.textValue() + "' at " + path + " (expected YYYY-MM-DD).", e);
                }
            }
            return toExactInt(node, path, schema);
        }
        return toExactInt(node, path, schema);
    }

    private Integer toExactInt(JsonNode node, String path, Schema schema) {
        if (!node.isIntegralNumber()) {
            throw new KafkagenException(
                    "Expected integer at " + path + " for " + describe(schema) + ", got " + node.getNodeType());
        }
        BigInteger value = node.bigIntegerValue();
        if (value.compareTo(MIN_INT) < 0 || value.compareTo(MAX_INT) > 0) {
            throw new KafkagenException("Integer value " + value + " out of int range at " + path);
        }
        return value.intValue();
    }

    private Long toLong(JsonNode node, Schema schema, LogicalType logicalType, String path) {
        if (logicalType != null && "timestamp-millis".equals(logicalType.getName()) && node.isTextual()) {
            return parseInstant(node.textValue(), path).toEpochMilli();
        }
        if (logicalType != null && "timestamp-micros".equals(logicalType.getName()) && node.isTextual()) {
            Instant instant = parseInstant(node.textValue(), path);
            try {
                return Math.addExact(
                        Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                        instant.getNano() / 1_000L
                );
            } catch (ArithmeticException e) {
                throw new KafkagenException("Timestamp '" + node.textValue() + "' overflows micros at " + path, e);
            }
        }
        if (!node.isIntegralNumber()) {
            throw new KafkagenException(
                    "Expected long integer at " + path + " for " + describe(schema) + ", got " + node.getNodeType());
        }
        BigInteger value = node.bigIntegerValue();
        if (value.compareTo(MIN_LONG) < 0 || value.compareTo(MAX_LONG) > 0) {
            throw new KafkagenException("Integer value " + value + " out of long range at " + path);
        }
        return value.longValue();
    }

    private Instant parseInstant(String text, String path) {
        try {
            return Instant.parse(text);
        } catch (DateTimeParseException ignored) {
            try {
                return OffsetDateTime.parse(text).toInstant();
            } catch (DateTimeParseException e) {
                throw new KafkagenException(
                        "Invalid ISO-8601 timestamp '" + text + "' at " + path + ".", e);
            }
        }
    }

    private Float toFloat(JsonNode node, String path) {
        if (!node.isNumber()) {
            throw new KafkagenException("Expected number (float) at " + path + ", got " + node.getNodeType());
        }
        return node.floatValue();
    }

    private Double toDouble(JsonNode node, String path) {
        if (!node.isNumber()) {
            throw new KafkagenException("Expected number (double) at " + path + ", got " + node.getNodeType());
        }
        return node.doubleValue();
    }

    private String toStringValue(JsonNode node, LogicalType logicalType, String path) {
        if (!node.isTextual()) {
            throw new KafkagenException("Expected string at " + path + ", got " + node.getNodeType());
        }
        String text = node.textValue();
        if (logicalType != null && "uuid".equals(logicalType.getName())) {
            try {
                UUID.fromString(text);
            } catch (IllegalArgumentException e) {
                throw new KafkagenException("Invalid UUID '" + text + "' at " + path + ".", e);
            }
        }
        return text;
    }

    private ByteBuffer toBytes(JsonNode node, Schema schema, LogicalType logicalType, String path) {
        if (logicalType instanceof LogicalTypes.Decimal decimalType) {
            BigDecimal scaled = toScaledDecimal(node, decimalType, path);
            try {
                return DECIMAL_CONVERSION.toBytes(scaled, schema, decimalType);
            } catch (RuntimeException e) {
                throw new KafkagenException("Invalid decimal value at " + path + ": " + e.getMessage(), e);
            }
        }
        if (node.isBinary()) {
            try {
                return ByteBuffer.wrap(node.binaryValue());
            } catch (IOException e) {
                throw new KafkagenException("Failed to read binary value at " + path + ": " + e.getMessage(), e);
            }
        }
        if (!node.isTextual()) {
            throw new KafkagenException("Expected Base64 string or binary value for bytes at " + path
                    + ", got " + node.getNodeType());
        }
        return ByteBuffer.wrap(decodeBytes(node.textValue()));
    }

    private GenericData.Fixed toFixed(JsonNode node, Schema schema, LogicalType logicalType, String path) {
        if (logicalType instanceof LogicalTypes.Decimal decimalType) {
            BigDecimal scaled = toScaledDecimal(node, decimalType, path);
            try {
                return (GenericData.Fixed) DECIMAL_CONVERSION.toFixed(scaled, schema, decimalType);
            } catch (RuntimeException e) {
                throw new KafkagenException("Invalid fixed decimal value at " + path + ": " + e.getMessage(), e);
            }
        }
        byte[] bytes;
        if (node.isBinary()) {
            try {
                bytes = node.binaryValue();
            } catch (IOException e) {
                throw new KafkagenException("Failed to read binary value for fixed at " + path, e);
            }
        } else if (node.isTextual()) {
            String text = node.textValue();
            bytes = decodeFixedBytes(text, schema.getFixedSize());
        } else {
            throw new KafkagenException("Expected string or binary value for fixed '" + schema.getFullName()
                    + "' at " + path + ", got " + node.getNodeType());
        }
        if (bytes.length != schema.getFixedSize()) {
            throw new KafkagenException(
                    "Fixed field '" + schema.getFullName() + "' at " + path + " expects "
                            + schema.getFixedSize() + " bytes, got " + bytes.length + "."
            );
        }
        return new GenericData.Fixed(schema, bytes);
    }

    private BigDecimal toScaledDecimal(JsonNode node, LogicalTypes.Decimal decimalType, String path) {
        BigDecimal raw;
        if (node.isNumber()) {
            raw = node.decimalValue();
        } else if (node.isTextual()) {
            try {
                raw = new BigDecimal(node.textValue().trim());
            } catch (NumberFormatException e) {
                throw new KafkagenException("Invalid decimal string '" + node.textValue() + "' at " + path, e);
            }
        } else {
            throw new KafkagenException(
                    "Expected numeric or string decimal at " + path + ", got " + node.getNodeType());
        }
        BigDecimal scaled;
        try {
            scaled = raw.setScale(decimalType.getScale(), RoundingMode.UNNECESSARY);
        } catch (ArithmeticException e) {
            throw new KafkagenException(
                    "Decimal value " + raw + " at " + path + " exceeds allowed scale " + decimalType.getScale() + ".",
                    e
            );
        }
        int digits = scaled.unscaledValue().abs().toString().length();
        if (scaled.signum() != 0 && digits > decimalType.getPrecision()) {
            throw new KafkagenException(
                    "Decimal value " + scaled + " at " + path + " exceeds precision "
                            + decimalType.getPrecision() + "."
            );
        }
        return scaled;
    }

    private GenericData.EnumSymbol toEnum(JsonNode node, Schema schema, String path) {
        if (!node.isTextual()) {
            throw new KafkagenException("Expected enum symbol string at " + path + ", got " + node.getNodeType());
        }
        String symbol = node.textValue();
        if (!schema.hasEnumSymbol(symbol)) {
            throw new KafkagenException(
                    "Invalid enum symbol '" + symbol + "' for enum '" + schema.getFullName()
                            + "' at " + path + ". Allowed symbols: " + schema.getEnumSymbols()
            );
        }
        return new GenericData.EnumSymbol(schema, symbol);
    }

    private GenericData.Array<Object> toArray(JsonNode node, Schema schema, String path) {
        if (!node.isArray()) {
            throw new KafkagenException("Expected array at " + path + ", got " + node.getNodeType());
        }
        GenericData.Array<Object> array = new GenericData.Array<>(node.size(), schema);
        Schema elementSchema = schema.getElementType();
        for (int i = 0; i < node.size(); i++) {
            array.add(convertJsonToAvro(node.get(i), elementSchema, path + "[" + i + "]"));
        }
        return array;
    }

    private Map<String, Object> toMap(JsonNode node, Schema schema, String path) {
        if (!node.isObject()) {
            throw new KafkagenException("Expected object (map) at " + path + ", got " + node.getNodeType());
        }
        Map<String, Object> result = new LinkedHashMap<>();
        Schema valueSchema = schema.getValueType();
        Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            result.put(entry.getKey(), convertJsonToAvro(entry.getValue(), valueSchema, path + "." + entry.getKey()));
        }
        return result;
    }

    private GenericRecord toRecord(JsonNode node, Schema schema, String path) {
        if (!node.isObject()) {
            throw new KafkagenException(
                    "Expected object for record '" + schema.getFullName() + "' at " + path
                            + ", got " + node.getNodeType()
            );
        }
        GenericRecord record = new GenericData.Record(schema);
        for (Schema.Field field : schema.getFields()) {
            String fieldName = field.name();
            String fieldPath = path + "." + fieldName;
            if (node.has(fieldName)) {
                record.put(fieldName, convertJsonToAvro(node.get(fieldName), field.schema(), fieldPath));
            } else if (field.hasDefaultValue()) {
                record.put(fieldName, GenericData.get().getDefaultValue(field));
            } else {
                throw new KafkagenException(
                        "Missing required field '" + fieldName + "' in record '"
                                + schema.getFullName() + "' at " + path + "."
                );
            }
        }
        return record;
    }

    private Object toUnion(JsonNode node, Schema unionSchema, String path) {
        List<Schema> branches = unionSchema.getTypes();

        // 1. Check Avro JSON wrapped representation: { "<typeName>": <value> }
        if (node.isObject() && node.size() == 1) {
            Map.Entry<String, JsonNode> single = node.fields().next();
            Schema wrappedBranch = findWrappedBranch(branches, single.getKey());
            if (wrappedBranch != null) {
                return convertJsonToAvro(single.getValue(), wrappedBranch, path + "<" + branchKey(wrappedBranch) + ">");
            }
        }

        // 2. Unwrapped natural JSON matching
        Schema nullableTarget = singleNonNullBranch(branches);
        if (nullableTarget != null) {
            return convertJsonToAvro(node, nullableTarget, path);
        }

        List<Schema> ranked = branches.stream()
                .filter(b -> b.getType() != Schema.Type.NULL)
                .map(b -> new RankedBranch(b, scoreBranch(node, b)))
                .filter(rb -> rb.score() > 0)
                .sorted((a, b) -> Integer.compare(b.score(), a.score()))
                .map(RankedBranch::schema)
                .toList();

        KafkagenException lastError = null;
        for (Schema branch : ranked) {
            try {
                return convertJsonToAvro(node, branch, path);
            } catch (KafkagenException e) {
                lastError = e;
            }
        }

        String branchNames = branches.stream().map(DefaultAvroJsonSupport::branchKey).toList().toString();
        String suffix = lastError != null ? " Last attempt error: " + lastError.getMessage() : "";
        throw new KafkagenException(
                "Value of type " + node.getNodeType() + " at " + path
                        + " does not match any union branch in " + branchNames + "." + suffix,
                lastError
        );
    }

    private int scoreBranch(JsonNode node, Schema branch) {
        LogicalType logicalType = branch.getLogicalType();
        if (node.isBoolean()) {
            return branch.getType() == Schema.Type.BOOLEAN ? 100 : 0;
        }
        if (node.isIntegralNumber()) {
            if (branch.getType() == Schema.Type.INT) {
                BigInteger v = node.bigIntegerValue();
                return v.compareTo(MIN_INT) >= 0 && v.compareTo(MAX_INT) <= 0 ? 100 : 0;
            }
            if (branch.getType() == Schema.Type.LONG) {
                BigInteger v = node.bigIntegerValue();
                return v.compareTo(MIN_LONG) >= 0 && v.compareTo(MAX_LONG) <= 0 ? 90 : 0;
            }
            if (branch.getType() == Schema.Type.DOUBLE) {
                return 60;
            }
            if (branch.getType() == Schema.Type.FLOAT) {
                return 50;
            }
            if (logicalType instanceof LogicalTypes.Decimal) {
                return 70;
            }
            return 0;
        }
        if (node.isNumber()) {
            if (branch.getType() == Schema.Type.DOUBLE) {
                return 95;
            }
            if (branch.getType() == Schema.Type.FLOAT) {
                return 85;
            }
            if (logicalType instanceof LogicalTypes.Decimal) {
                return 90;
            }
            return 0;
        }
        if (node.isTextual()) {
            String text = node.textValue();
            if (branch.getType() == Schema.Type.ENUM) {
                return branch.hasEnumSymbol(text) ? 110 : 0;
            }
            if (logicalType != null) {
                return switch (logicalType.getName()) {
                    case "uuid" -> isUuid(text) ? 105 : 0;
                    case "date" -> isIsoDate(text) ? 105 : 0;
                    case "timestamp-millis", "timestamp-micros" -> isIsoInstant(text) ? 105 : 0;
                    case "decimal" -> isDecimalString(text) ? 80 : 0;
                    default -> branch.getType() == Schema.Type.STRING ? 80 : 0;
                };
            }
            if (branch.getType() == Schema.Type.STRING) {
                return 80;
            }
            if (branch.getType() == Schema.Type.FIXED || branch.getType() == Schema.Type.BYTES) {
                return 40;
            }
            return 0;
        }
        if (node.isBinary()) {
            return (branch.getType() == Schema.Type.BYTES || branch.getType() == Schema.Type.FIXED) ? 95 : 0;
        }
        if (node.isArray()) {
            return branch.getType() == Schema.Type.ARRAY ? 100 : 0;
        }
        if (node.isObject()) {
            if (branch.getType() == Schema.Type.RECORD) {
                int score = 70;
                boolean allRequiredPresent = true;
                int matchedFields = 0;
                for (Schema.Field field : branch.getFields()) {
                    if (node.has(field.name())) {
                        matchedFields++;
                    } else if (!field.hasDefaultValue()) {
                        allRequiredPresent = false;
                    }
                }
                if (!allRequiredPresent) {
                    return 0;
                }
                boolean allKeysKnown = true;
                Iterator<String> fieldNames = node.fieldNames();
                while (fieldNames.hasNext()) {
                    if (branch.getField(fieldNames.next()) == null) {
                        allKeysKnown = false;
                        break;
                    }
                }
                if (allKeysKnown) {
                    score += 30;
                }
                return score + matchedFields;
            }
            if (branch.getType() == Schema.Type.MAP) {
                return 60;
            }
        }
        return 0;
    }

    private JsonNode convertAvroToJson(Object value, Schema schema, boolean pretty, String path) {
        if (value == null) {
            return NullNode.instance;
        }

        LogicalType logicalType = schema.getLogicalType();
        return switch (schema.getType()) {
            case NULL -> NullNode.instance;
            case BOOLEAN -> BooleanNode.valueOf((Boolean) value);
            case INT -> {
                int intVal = toIntPrimitive(value, path);
                if (logicalType != null && "date".equals(logicalType.getName())) {
                    yield TextNode.valueOf(LocalDate.ofEpochDay(intVal).toString());
                }
                yield IntNode.valueOf(intVal);
            }
            case LONG -> {
                long longVal = toLongPrimitive(value, path);
                if (logicalType != null && "timestamp-millis".equals(logicalType.getName())) {
                    yield TextNode.valueOf(Instant.ofEpochMilli(longVal).toString());
                }
                if (logicalType != null && "timestamp-micros".equals(logicalType.getName())) {
                    long seconds = Math.floorDiv(longVal, 1_000_000L);
                    long micros = Math.floorMod(longVal, 1_000_000L);
                    yield TextNode.valueOf(Instant.ofEpochSecond(seconds, micros * 1_000L).toString());
                }
                yield LongNode.valueOf(longVal);
            }
            case FLOAT -> FloatNode.valueOf(((Number) value).floatValue());
            case DOUBLE -> DoubleNode.valueOf(((Number) value).doubleValue());
            case STRING -> TextNode.valueOf(value.toString());
            case BYTES -> bytesToJson(value, schema, logicalType, path);
            case FIXED -> fixedToJson(value, schema, logicalType, path);
            case ENUM -> enumToJson(value);
            case ARRAY -> arrayToJson(value, schema, pretty, path);
            case MAP -> mapToJson(value, schema, pretty, path);
            case RECORD -> recordToJson(value, schema, pretty, path);
            case UNION -> unionToJson(value, schema, pretty, path);
        };
    }

    private JsonNode bytesToJson(Object value, Schema schema, LogicalType logicalType, String path) {
        if (value instanceof BigDecimal bd && logicalType instanceof LogicalTypes.Decimal) {
            return DecimalNode.valueOf(bd);
        }
        ByteBuffer buffer;
        if (value instanceof ByteBuffer bb) {
            buffer = bb.duplicate();
        } else if (value instanceof byte[] arr) {
            buffer = ByteBuffer.wrap(arr);
        } else {
            throw new KafkagenException("Expected ByteBuffer or byte[] for bytes at " + path
                    + ", got " + value.getClass().getName());
        }
        if (logicalType instanceof LogicalTypes.Decimal decimalType) {
            BigDecimal decimal = DECIMAL_CONVERSION.fromBytes(buffer, schema, decimalType);
            return DecimalNode.valueOf(decimal);
        }
        byte[] copy = new byte[buffer.remaining()];
        buffer.get(copy);
        return TextNode.valueOf(Base64.getEncoder().encodeToString(copy));
    }

    private JsonNode fixedToJson(Object value, Schema schema, LogicalType logicalType, String path) {
        if (value instanceof BigDecimal bd && logicalType instanceof LogicalTypes.Decimal) {
            return DecimalNode.valueOf(bd);
        }
        if (!(value instanceof GenericFixed fixed)) {
            throw new KafkagenException("Expected GenericFixed at " + path + ", got " + value.getClass().getName());
        }
        if (logicalType instanceof LogicalTypes.Decimal decimalType) {
            BigDecimal decimal = DECIMAL_CONVERSION.fromFixed(fixed, schema, decimalType);
            return DecimalNode.valueOf(decimal);
        }
        return TextNode.valueOf(Base64.getEncoder().encodeToString(fixed.bytes()));
    }

    private JsonNode enumToJson(Object value) {
        if (value instanceof GenericEnumSymbol<?> sym) {
            return TextNode.valueOf(sym.toString());
        }
        return TextNode.valueOf(value.toString());
    }

    private JsonNode arrayToJson(Object value, Schema schema, boolean pretty, String path) {
        ArrayNode arrayNode = NODE_FACTORY.arrayNode();
        Schema elementSchema = schema.getElementType();
        if (value instanceof Collection<?> collection) {
            int i = 0;
            for (Object item : collection) {
                arrayNode.add(convertAvroToJson(item, elementSchema, pretty, path + "[" + i++ + "]"));
            }
            return arrayNode;
        }
        throw new KafkagenException("Expected Collection for Avro array at " + path
                + ", got " + value.getClass().getName());
    }

    private JsonNode mapToJson(Object value, Schema schema, boolean pretty, String path) {
        if (!(value instanceof Map<?, ?> map)) {
            throw new KafkagenException("Expected Map for Avro map at " + path
                    + ", got " + value.getClass().getName());
        }
        ObjectNode objectNode = NODE_FACTORY.objectNode();
        Schema valueSchema = schema.getValueType();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            String key = String.valueOf(entry.getKey());
            objectNode.set(key, convertAvroToJson(entry.getValue(), valueSchema, pretty, path + "." + key));
        }
        return objectNode;
    }

    private JsonNode recordToJson(Object value, Schema schema, boolean pretty, String path) {
        if (!(value instanceof GenericRecord record)) {
            throw new KafkagenException("Expected GenericRecord for record '" + schema.getFullName()
                    + "' at " + path + ", got " + value.getClass().getName());
        }
        ObjectNode objectNode = NODE_FACTORY.objectNode();
        for (Schema.Field field : schema.getFields()) {
            Object fieldValue = record.get(field.name());
            objectNode.set(
                    field.name(),
                    convertAvroToJson(fieldValue, field.schema(), pretty, path + "." + field.name())
            );
        }
        return objectNode;
    }

    private JsonNode unionToJson(Object value, Schema unionSchema, boolean pretty, String path) {
        int branchIndex;
        try {
            branchIndex = GenericData.get().resolveUnion(unionSchema, value);
        } catch (UnresolvedUnionException e) {
            throw new KafkagenException("Unable to resolve union branch at " + path + ": " + e.getMessage(), e);
        }
        Schema branch = unionSchema.getTypes().get(branchIndex);
        JsonNode converted = convertAvroToJson(value, branch, pretty, path);
        if (pretty && branch.getType() != Schema.Type.NULL) {
            ObjectNode wrapper = NODE_FACTORY.objectNode();
            wrapper.set(branchKey(branch), converted);
            return wrapper;
        }
        return converted;
    }

    private static int toIntPrimitive(Object value, String path) {
        if (value instanceof LocalDate date) {
            return Math.toIntExact(date.toEpochDay());
        }
        if (value instanceof Number n) {
            return n.intValue();
        }
        throw new KafkagenException("Expected integer at " + path + ", got " + value.getClass().getName());
    }

    private static long toLongPrimitive(Object value, String path) {
        if (value instanceof Instant instant) {
            return instant.toEpochMilli();
        }
        if (value instanceof Number n) {
            return n.longValue();
        }
        throw new KafkagenException("Expected long at " + path + ", got " + value.getClass().getName());
    }

    private static Schema findWrappedBranch(List<Schema> branches, String key) {
        for (Schema branch : branches) {
            if (branchKey(branch).equals(key)) {
                return branch;
            }
        }
        for (Schema branch : branches) {
            if (isNamedType(branch) && branch.getName().equals(key)) {
                return branch;
            }
        }
        return null;
    }

    private static boolean hasNullBranch(Schema unionSchema) {
        return unionSchema.getTypes().stream().anyMatch(b -> b.getType() == Schema.Type.NULL);
    }

    private static Schema singleNonNullBranch(List<Schema> branches) {
        Schema found = null;
        for (Schema branch : branches) {
            if (branch.getType() == Schema.Type.NULL) {
                continue;
            }
            if (found != null) {
                return null;
            }
            found = branch;
        }
        return found;
    }

    private static boolean isNamedType(Schema schema) {
        return switch (schema.getType()) {
            case RECORD, ENUM, FIXED -> true;
            default -> false;
        };
    }

    static String branchKey(Schema branch) {
        return isNamedType(branch) ? branch.getFullName() : branch.getType().getName();
    }

    private static String describe(Schema schema) {
        return isNamedType(schema) ? schema.getFullName() : schema.getType().getName();
    }

    private static byte[] decodeBytes(String text) {
        if (text.isEmpty()) {
            return new byte[0];
        }
        if (isPaddedBase64(text)) {
            try {
                return Base64.getDecoder().decode(text);
            } catch (IllegalArgumentException ignored) {
            }
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] decodeFixedBytes(String text, int expectedSize) {
        if (isPaddedBase64(text)) {
            try {
                byte[] decoded = Base64.getDecoder().decode(text);
                if (decoded.length == expectedSize) {
                    return decoded;
                }
            } catch (IllegalArgumentException ignored) {
            }
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static boolean isPaddedBase64(String text) {
        if (text.isEmpty() || text.length() % 4 != 0) {
            return false;
        }
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            boolean valid = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '+' || c == '/' || c == '=';
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    private static boolean isUuid(String text) {
        try {
            UUID.fromString(text);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean isIsoDate(String text) {
        try {
            LocalDate.parse(text);
            return true;
        } catch (DateTimeParseException e) {
            return false;
        }
    }

    private static boolean isIsoInstant(String text) {
        try {
            Instant.parse(text);
            return true;
        } catch (DateTimeParseException ignored) {
            try {
                OffsetDateTime.parse(text);
                return true;
            } catch (DateTimeParseException e) {
                return false;
            }
        }
    }

    private static boolean isDecimalString(String text) {
        try {
            new BigDecimal(text.trim());
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private record RankedBranch(Schema schema, int score) {
    }
}
