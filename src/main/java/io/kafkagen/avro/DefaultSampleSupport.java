package io.kafkagen.avro;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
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
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.OutputFormat;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import io.kafkagen.schema.DefaultSchemaService;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.AvroRandomSupport;
import io.kafkagen.service.SampleSupport;
import io.kafkagen.service.SchemaService;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Default {@link SampleSupport} generating sample JSON or YAML datasets from Avro schemas,
 * JSON Schemas, or plain JSON placeholders when no schema is registered.
 */
public class DefaultSampleSupport implements SampleSupport {

    private static final int MAX_DEPTH = 3;
    private static final JsonNodeFactory NODE_FACTORY = JsonNodeFactory.instance;
    private static final ObjectMapper JSON_MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);
    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(
            new YAMLFactory().disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER));

    private final SchemaService schemaService;
    private final AvroJsonSupport avroJsonSupport;
    private final AvroRandomSupport avroRandomSupport;

    public DefaultSampleSupport() {
        this(new DefaultSchemaService(), new DefaultAvroJsonSupport(), new DefaultAvroRandomSupport());
    }

    public DefaultSampleSupport(
            SchemaService schemaService,
            AvroJsonSupport avroJsonSupport,
            AvroRandomSupport avroRandomSupport
    ) {
        this.schemaService = Objects.requireNonNull(schemaService, "schemaService must not be null");
        this.avroJsonSupport = Objects.requireNonNull(avroJsonSupport, "avroJsonSupport must not be null");
        this.avroRandomSupport = Objects.requireNonNull(avroRandomSupport, "avroRandomSupport must not be null");
    }

    @Override
    public String generateSample(
            KafkagenContext context,
            String topic,
            OutputFormat format,
            boolean doc,
            boolean pretty,
            boolean plain
    ) {
        if (topic == null || topic.isBlank()) {
            throw new KafkagenException(2, "Topic name must not be blank.");
        }
        OutputFormat effectiveFormat = format == null ? OutputFormat.JSON : format;

        Optional<SubjectSchemaInfo> keySchemaInfo = Optional.empty();
        Optional<SubjectSchemaInfo> valueSchemaInfo = Optional.empty();
        if (!plain && schemaService.isRegistryConfigured(context)) {
            keySchemaInfo = schemaService.getLatestOrVersionSchema(context, topic, true, null);
            valueSchemaInfo = schemaService.getLatestOrVersionSchema(context, topic, false, null);
        }

        SampleNode keySample = keySchemaInfo
                .map(info -> buildSampleForSchema(info, pretty, true))
                .orElseGet(() -> SampleNode.leaf(TextNode.valueOf("sample-key")));

        SampleNode valueSample = valueSchemaInfo
                .map(info -> buildSampleForSchema(info, pretty, false))
                .orElseGet(() -> {
                    SampleNode plainValue = SampleNode.object(List.of(
                            new SampleEntry("field", SampleNode.leaf(TextNode.valueOf("value")), null)
                    ));
                    return plainValue;
                });

        SampleNode root = SampleNode.array(List.of(
                SampleNode.object(List.of(
                        new SampleEntry("key", keySample, null),
                        new SampleEntry("value", valueSample, null)
                ))
        ));

        if (effectiveFormat == OutputFormat.YAML) {
            return writeYaml(root.toJsonNode());
        }
        if (doc) {
            return renderJsonWithDocs(root);
        }
        return writeJson(root.toJsonNode());
    }

    private SampleNode buildSampleForSchema(SubjectSchemaInfo info, boolean pretty, boolean isKey) {
        if (info.format() == SchemaFormat.AVRO) {
            Schema schema = avroJsonSupport.parseAvroSchemaString(info.rawSchema());
            return buildAvroSample(schema, pretty, isKey ? "key" : "value", new HashMap<>());
        }
        if (info.format() == SchemaFormat.JSON_SCHEMA) {
            JsonNode schemaRoot = parseJsonSchema(info.rawSchema(), info.subject());
            return buildJsonSchemaSample(schemaRoot, schemaRoot, isKey ? "key" : "value", new HashSet<>(), 0);
        }
        if (isKey) {
            return SampleNode.leaf(TextNode.valueOf("sample-key"));
        }
        return SampleNode.object(List.of(
                new SampleEntry("field", SampleNode.leaf(TextNode.valueOf("value")), null)
        ));
    }

    private SampleNode buildAvroSample(
            Schema schema,
            boolean pretty,
            String fieldName,
            Map<String, Integer> activeDepth
    ) {
        LogicalType logicalType = schema.getLogicalType();
        return switch (schema.getType()) {
            case NULL -> SampleNode.leaf(NullNode.instance);
            case BOOLEAN -> SampleNode.leaf(BooleanNode.TRUE);
            case INT -> {
                if (logicalType != null && "date".equals(logicalType.getName())) {
                    yield SampleNode.leaf(TextNode.valueOf("2024-01-15"));
                }
                yield SampleNode.leaf(IntNode.valueOf(1));
            }
            case LONG -> {
                if (logicalType != null && "timestamp-millis".equals(logicalType.getName())) {
                    yield SampleNode.leaf(TextNode.valueOf("2024-01-15T12:00:00Z"));
                }
                if (logicalType != null && "timestamp-micros".equals(logicalType.getName())) {
                    yield SampleNode.leaf(TextNode.valueOf("2024-01-15T12:00:00.123456Z"));
                }
                yield SampleNode.leaf(LongNode.valueOf(100L));
            }
            case FLOAT -> SampleNode.leaf(FloatNode.valueOf(1.5f));
            case DOUBLE -> SampleNode.leaf(DoubleNode.valueOf(10.5));
            case STRING -> {
                if (logicalType != null && "uuid".equals(logicalType.getName())) {
                    yield SampleNode.leaf(TextNode.valueOf("00000000-0000-0000-0000-000000000001"));
                }
                String value = fieldName == null || fieldName.isBlank() ? "sample-string" : "sample-" + fieldName;
                yield SampleNode.leaf(TextNode.valueOf(value));
            }
            case BYTES -> {
                if (logicalType instanceof LogicalTypes.Decimal decimalType) {
                    yield SampleNode.leaf(DecimalNode.valueOf(sampleDecimal(decimalType)));
                }
                yield SampleNode.leaf(TextNode.valueOf(Base64.getEncoder().encodeToString("sample".getBytes())));
            }
            case FIXED -> {
                if (logicalType instanceof LogicalTypes.Decimal decimalType) {
                    yield SampleNode.leaf(DecimalNode.valueOf(sampleDecimal(decimalType)));
                }
                byte[] bytes = new byte[schema.getFixedSize()];
                for (int i = 0; i < bytes.length; i++) {
                    bytes[i] = (byte) (i + 1);
                }
                yield SampleNode.leaf(TextNode.valueOf(Base64.getEncoder().encodeToString(bytes)));
            }
            case ENUM -> SampleNode.leaf(TextNode.valueOf(schema.getEnumSymbols().get(0)));
            case ARRAY -> {
                if (isAvroDepthExceeded(schema.getElementType(), activeDepth)) {
                    yield SampleNode.array(List.of());
                }
                yield SampleNode.array(List.of(
                        buildAvroSample(schema.getElementType(), pretty, fieldName, activeDepth)
                ));
            }
            case MAP -> {
                if (isAvroDepthExceeded(schema.getValueType(), activeDepth)) {
                    yield SampleNode.object(List.of());
                }
                yield SampleNode.object(List.of(
                        new SampleEntry(
                                "sampleKey",
                                buildAvroSample(schema.getValueType(), pretty, fieldName, activeDepth),
                                null
                        )
                ));
            }
            case RECORD -> buildAvroRecordSample(schema, pretty, activeDepth);
            case UNION -> buildAvroUnionSample(schema, pretty, fieldName, activeDepth);
        };
    }

    private SampleNode buildAvroRecordSample(
            Schema schema,
            boolean pretty,
            Map<String, Integer> activeDepth
    ) {
        String name = schema.getFullName();
        int current = activeDepth.getOrDefault(name, 0);
        if (current >= MAX_DEPTH) {
            return SampleNode.object(List.of());
        }
        activeDepth.put(name, current + 1);
        try {
            List<SampleEntry> entries = new ArrayList<>();
            for (Schema.Field field : schema.getFields()) {
                SampleNode fieldSample;
                if (field.hasDefaultValue()) {
                    Object defaultVal = GenericData.get().getDefaultValue(field);
                    JsonNode defaultJson = avroJsonSupport.avroToJson(defaultVal, field.schema(), pretty);
                    fieldSample = fromJsonNode(defaultJson);
                } else {
                    fieldSample = buildAvroSample(field.schema(), pretty, field.name(), activeDepth);
                }
                entries.add(new SampleEntry(field.name(), fieldSample, cleanDoc(field.doc())));
            }
            return SampleNode.object(entries);
        } finally {
            if (current == 0) {
                activeDepth.remove(name);
            } else {
                activeDepth.put(name, current);
            }
        }
    }

    private SampleNode buildAvroUnionSample(
            Schema unionSchema,
            boolean pretty,
            String fieldName,
            Map<String, Integer> activeDepth
    ) {
        List<Schema> branches = unionSchema.getTypes();
        Schema chosen = branches.stream()
                .filter(b -> b.getType() != Schema.Type.NULL && !isAvroDepthExceeded(b, activeDepth))
                .findFirst()
                .orElseGet(() -> branches.stream()
                        .filter(b -> b.getType() == Schema.Type.NULL)
                        .findFirst()
                        .orElse(branches.get(0)));

        SampleNode inner = buildAvroSample(chosen, pretty, fieldName, activeDepth);
        if (pretty && chosen.getType() != Schema.Type.NULL) {
            return SampleNode.object(List.of(
                    new SampleEntry(DefaultAvroJsonSupport.branchKey(chosen), inner, null)
            ));
        }
        return inner;
    }

    private boolean isAvroDepthExceeded(Schema schema, Map<String, Integer> activeDepth) {
        return schema.getType() == Schema.Type.RECORD
                && activeDepth.getOrDefault(schema.getFullName(), 0) >= MAX_DEPTH;
    }

    private static BigDecimal sampleDecimal(LogicalTypes.Decimal decimalType) {
        int precision = decimalType.getPrecision();
        int scale = decimalType.getScale();
        BigInteger unscaled = BigInteger.valueOf(1234L);
        BigInteger maxAbs = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE);
        if (unscaled.compareTo(maxAbs) > 0) {
            unscaled = maxAbs;
        }
        return new BigDecimal(unscaled, scale);
    }

    private JsonNode parseJsonSchema(String rawSchema, String subject) {
        try {
            return JSON_MAPPER.readTree(rawSchema);
        } catch (JsonProcessingException e) {
            throw new KafkagenException("Invalid JSON Schema for subject '" + subject + "': " + e.getMessage(), e);
        }
    }

    private SampleNode buildJsonSchemaSample(
            JsonNode schema,
            JsonNode rootSchema,
            String fieldName,
            Set<String> activeRefs,
            int depth
    ) {
        if (schema == null || !schema.isObject() || depth > MAX_DEPTH + 2) {
            return SampleNode.leaf(NullNode.instance);
        }

        if (schema.has("$ref") && schema.get("$ref").isTextual()) {
            String ref = schema.get("$ref").textValue();
            if (activeRefs.contains(ref)) {
                return SampleNode.object(List.of());
            }
            JsonNode resolved = resolveJsonPointer(rootSchema, ref);
            if (resolved != null) {
                activeRefs.add(ref);
                try {
                    return buildJsonSchemaSample(resolved, rootSchema, fieldName, activeRefs, depth + 1);
                } finally {
                    activeRefs.remove(ref);
                }
            }
        }

        if (schema.has("default")) {
            return fromJsonNode(schema.get("default"));
        }
        if (schema.has("const")) {
            return fromJsonNode(schema.get("const"));
        }
        if (schema.has("examples") && schema.get("examples").isArray() && !schema.get("examples").isEmpty()) {
            return fromJsonNode(schema.get("examples").get(0));
        }
        if (schema.has("enum") && schema.get("enum").isArray() && !schema.get("enum").isEmpty()) {
            return fromJsonNode(schema.get("enum").get(0));
        }

        if (schema.has("allOf") && schema.get("allOf").isArray()) {
            List<SampleEntry> merged = new ArrayList<>();
            for (JsonNode part : schema.get("allOf")) {
                SampleNode partSample = buildJsonSchemaSample(part, rootSchema, fieldName, activeRefs, depth + 1);
                if (partSample.kind == Kind.OBJECT) {
                    merged.addAll(partSample.entries);
                }
            }
            if (!merged.isEmpty()) {
                return SampleNode.object(merged);
            }
        }

        if (schema.has("oneOf") && schema.get("oneOf").isArray() && !schema.get("oneOf").isEmpty()) {
            JsonNode option = firstNonNullJsonSchemaOption(schema.get("oneOf"));
            return buildJsonSchemaSample(option, rootSchema, fieldName, activeRefs, depth + 1);
        }
        if (schema.has("anyOf") && schema.get("anyOf").isArray() && !schema.get("anyOf").isEmpty()) {
            JsonNode option = firstNonNullJsonSchemaOption(schema.get("anyOf"));
            return buildJsonSchemaSample(option, rootSchema, fieldName, activeRefs, depth + 1);
        }

        String type = extractPrimaryType(schema);
        if (type == null && schema.has("properties")) {
            type = "object";
        }
        if (type == null && schema.has("items")) {
            type = "array";
        }
        if (type == null) {
            return SampleNode.leaf(TextNode.valueOf("sample-" + (fieldName == null ? "value" : fieldName)));
        }

        return switch (type) {
            case "object" -> buildJsonSchemaObject(schema, rootSchema, activeRefs, depth);
            case "array" -> {
                if (schema.has("items") && schema.get("items").isObject()) {
                    yield SampleNode.array(List.of(
                            buildJsonSchemaSample(schema.get("items"), rootSchema, fieldName, activeRefs, depth + 1)
                    ));
                }
                yield SampleNode.array(List.of());
            }
            case "string" -> SampleNode.leaf(TextNode.valueOf(sampleJsonSchemaString(schema, fieldName)));
            case "integer" -> SampleNode.leaf(IntNode.valueOf(1));
            case "number" -> SampleNode.leaf(DoubleNode.valueOf(1.5));
            case "boolean" -> SampleNode.leaf(BooleanNode.TRUE);
            case "null" -> SampleNode.leaf(NullNode.instance);
            default -> SampleNode.leaf(TextNode.valueOf("sample-" + (fieldName == null ? "value" : fieldName)));
        };
    }

    private SampleNode buildJsonSchemaObject(
            JsonNode schema,
            JsonNode rootSchema,
            Set<String> activeRefs,
            int depth
    ) {
        if (!schema.has("properties") || !schema.get("properties").isObject()) {
            return SampleNode.object(List.of());
        }
        List<SampleEntry> entries = new ArrayList<>();
        Iterator<Map.Entry<String, JsonNode>> fields = schema.get("properties").fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            JsonNode propSchema = entry.getValue();
            String description = extractDescription(propSchema, rootSchema);
            SampleNode propSample = buildJsonSchemaSample(propSchema, rootSchema, entry.getKey(), activeRefs, depth + 1);
            entries.add(new SampleEntry(entry.getKey(), propSample, description));
        }
        return SampleNode.object(entries);
    }

    private static String extractDescription(JsonNode propSchema, JsonNode rootSchema) {
        if (propSchema != null && propSchema.has("description") && propSchema.get("description").isTextual()) {
            return cleanDoc(propSchema.get("description").textValue());
        }
        if (propSchema != null && propSchema.has("$ref") && propSchema.get("$ref").isTextual()) {
            JsonNode resolved = resolveJsonPointer(rootSchema, propSchema.get("$ref").textValue());
            if (resolved != null && resolved.has("description") && resolved.get("description").isTextual()) {
                return cleanDoc(resolved.get("description").textValue());
            }
        }
        return null;
    }

    private static JsonNode resolveJsonPointer(JsonNode rootSchema, String ref) {
        if (rootSchema == null || ref == null || !ref.startsWith("#/")) {
            return null;
        }
        String[] segments = ref.substring(2).split("/");
        JsonNode current = rootSchema;
        for (String raw : segments) {
            String segment = raw.replace("~1", "/").replace("~0", "~");
            if (current == null || !current.has(segment)) {
                return null;
            }
            current = current.get(segment);
        }
        return current;
    }

    private static JsonNode firstNonNullJsonSchemaOption(JsonNode options) {
        for (JsonNode option : options) {
            String type = extractPrimaryType(option);
            if (!"null".equals(type)) {
                return option;
            }
        }
        return options.get(0);
    }

    private static String extractPrimaryType(JsonNode schema) {
        JsonNode typeNode = schema.get("type");
        if (typeNode == null) {
            return null;
        }
        if (typeNode.isTextual()) {
            return typeNode.textValue();
        }
        if (typeNode.isArray()) {
            String fallback = null;
            for (JsonNode elem : typeNode) {
                if (elem.isTextual()) {
                    String t = elem.textValue();
                    if (!"null".equals(t)) {
                        return t;
                    }
                    fallback = t;
                }
            }
            return fallback;
        }
        return null;
    }

    private static String sampleJsonSchemaString(JsonNode schema, String fieldName) {
        String format = schema.has("format") && schema.get("format").isTextual()
                ? schema.get("format").textValue()
                : "";
        return switch (format) {
            case "uuid" -> "00000000-0000-0000-0000-000000000001";
            case "date" -> "2024-01-15";
            case "date-time" -> "2024-01-15T12:00:00Z";
            case "email" -> "user@example.com";
            case "uri", "url" -> "https://example.com";
            default -> fieldName == null || fieldName.isBlank() ? "sample-string" : "sample-" + fieldName;
        };
    }

    private static SampleNode fromJsonNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return SampleNode.leaf(NullNode.instance);
        }
        if (node.isObject()) {
            List<SampleEntry> entries = new ArrayList<>();
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                entries.add(new SampleEntry(entry.getKey(), fromJsonNode(entry.getValue()), null));
            }
            return SampleNode.object(entries);
        }
        if (node.isArray()) {
            List<SampleNode> items = new ArrayList<>();
            for (JsonNode item : node) {
                items.add(fromJsonNode(item));
            }
            return SampleNode.array(items);
        }
        return SampleNode.leaf(node);
    }

    private static String cleanDoc(String doc) {
        if (doc == null || doc.isBlank()) {
            return null;
        }
        return doc.trim();
    }

    private static String writeJson(JsonNode node) {
        try {
            return JSON_MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new KafkagenException("Failed to serialize sample JSON: " + e.getMessage(), e);
        }
    }

    private static String writeYaml(JsonNode node) {
        try {
            return YAML_MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new KafkagenException("Failed to serialize sample YAML: " + e.getMessage(), e);
        }
    }

    private static String renderJsonWithDocs(SampleNode root) {
        StringBuilder sb = new StringBuilder();
        appendSampleNode(sb, root, 0);
        return sb.toString();
    }

    private static void appendSampleNode(StringBuilder sb, SampleNode node, int indent) {
        switch (node.kind) {
            case LEAF -> sb.append(node.leaf.toString());
            case ARRAY -> {
                if (node.items.isEmpty()) {
                    sb.append("[]");
                    return;
                }
                sb.append("[\n");
                for (int i = 0; i < node.items.size(); i++) {
                    appendIndent(sb, indent + 2);
                    appendSampleNode(sb, node.items.get(i), indent + 2);
                    if (i + 1 < node.items.size()) {
                        sb.append(',');
                    }
                    sb.append('\n');
                }
                appendIndent(sb, indent);
                sb.append(']');
            }
            case OBJECT -> {
                if (node.entries.isEmpty()) {
                    sb.append("{}");
                    return;
                }
                sb.append("{\n");
                for (int i = 0; i < node.entries.size(); i++) {
                    SampleEntry entry = node.entries.get(i);
                    if (entry.doc != null) {
                        for (String line : entry.doc.split("\\R")) {
                            appendIndent(sb, indent + 2);
                            sb.append("// ").append(line).append('\n');
                        }
                    }
                    appendIndent(sb, indent + 2);
                    sb.append(TextNode.valueOf(entry.key)).append(": ");
                    appendSampleNode(sb, entry.value, indent + 2);
                    if (i + 1 < node.entries.size()) {
                        sb.append(',');
                    }
                    sb.append('\n');
                }
                appendIndent(sb, indent);
                sb.append('}');
            }
        }
    }

    private static void appendIndent(StringBuilder sb, int spaces) {
        sb.append(" ".repeat(spaces));
    }

    /**
     * Exposed for subclasses or tests wanting to verify the wired {@link AvroRandomSupport}.
     */
    AvroRandomSupport getAvroRandomSupport() {
        return avroRandomSupport;
    }

    private enum Kind {
        LEAF, OBJECT, ARRAY
    }

    private record SampleEntry(String key, SampleNode value, String doc) {
    }

    private record SampleNode(Kind kind, JsonNode leaf, List<SampleEntry> entries, List<SampleNode> items) {
        static SampleNode leaf(JsonNode node) {
            return new SampleNode(Kind.LEAF, node, List.of(), List.of());
        }

        static SampleNode object(List<SampleEntry> entries) {
            return new SampleNode(Kind.OBJECT, null, entries, List.of());
        }

        static SampleNode array(List<SampleNode> items) {
            return new SampleNode(Kind.ARRAY, null, List.of(), items);
        }

        JsonNode toJsonNode() {
            return switch (kind) {
                case LEAF -> leaf;
                case OBJECT -> {
                    ObjectNode obj = NODE_FACTORY.objectNode();
                    for (SampleEntry entry : entries) {
                        obj.set(entry.key, entry.value.toJsonNode());
                    }
                    yield obj;
                }
                case ARRAY -> {
                    ArrayNode arr = NODE_FACTORY.arrayNode();
                    for (SampleNode item : items) {
                        arr.add(item.toJsonNode());
                    }
                    yield arr;
                }
            };
        }
    }
}
