package io.kafkagen.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.TextNode;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializerConfig;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.SchemaService;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericContainer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Shared serialization, deserialization, header conversion, and plain-JSON helpers
 * for Kafka producer, assert, and dataset export services.
 */
final class RecordSerDeHelper {

    static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final byte CONFLUENT_MAGIC_BYTE = 0x0;

    private RecordSerDeHelper() {
    }

    static byte[] serializePlain(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isTextual()) {
            return node.textValue().getBytes(StandardCharsets.UTF_8);
        }
        try {
            return OBJECT_MAPPER.writeValueAsBytes(node);
        } catch (JsonProcessingException e) {
            throw new KafkagenException("Failed to serialize JSON payload: " + e.getMessage(), e);
        }
    }

    static JsonNode deserializePlain(byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        String text = new String(bytes, StandardCharsets.UTF_8);
        if (text.isEmpty()) {
            return TextNode.valueOf("");
        }
        try {
            return OBJECT_MAPPER.readTree(text);
        } catch (JsonProcessingException e) {
            return TextNode.valueOf(text);
        }
    }

    static String toCompactJson(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isTextual()) {
            return node.textValue();
        }
        try {
            return OBJECT_MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            return node.toString();
        }
    }

    static Headers toKafkaHeaders(Map<String, String> headers) {
        RecordHeaders kafkaHeaders = new RecordHeaders();
        if (headers == null || headers.isEmpty()) {
            return kafkaHeaders;
        }
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            byte[] valueBytes = entry.getValue() == null
                    ? null
                    : entry.getValue().getBytes(StandardCharsets.UTF_8);
            kafkaHeaders.add(new RecordHeader(entry.getKey(), valueBytes));
        }
        return kafkaHeaders;
    }

    static Map<String, String> fromKafkaHeaders(Headers headers) {
        if (headers == null) {
            return Map.of();
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (Header header : headers) {
            String value = header.value() == null
                    ? null
                    : new String(header.value(), StandardCharsets.UTF_8);
            result.put(header.key(), value);
        }
        return result;
    }

    static KafkaAvroSerializer createAvroSerializer(
            SchemaRegistryClient client,
            KafkagenContext context,
            SubjectSchemaInfo schemaInfo,
            boolean isKey,
            boolean autoRegister
    ) {
        Map<String, Object> props = new LinkedHashMap<>(KafkaPropertyFactory.buildRegistryProperties(context));
        props.put(AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS, autoRegister);
        if (!autoRegister && schemaInfo != null) {
            props.put(AbstractKafkaSchemaSerDeConfig.USE_SCHEMA_ID, schemaInfo.id());
            props.put(AbstractKafkaSchemaSerDeConfig.ID_COMPATIBILITY_STRICT, false);
        }
        KafkaAvroSerializer serializer = new KafkaAvroSerializer(client);
        serializer.configure(props, isKey);
        return serializer;
    }

    static KafkaJsonSchemaSerializer<Object> createJsonSchemaSerializer(
            SchemaRegistryClient client,
            KafkagenContext context,
            SubjectSchemaInfo schemaInfo,
            boolean isKey
    ) {
        Map<String, Object> props = new LinkedHashMap<>(KafkaPropertyFactory.buildRegistryProperties(context));
        props.put(AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS, false);
        if (schemaInfo != null) {
            props.put(AbstractKafkaSchemaSerDeConfig.USE_SCHEMA_ID, schemaInfo.id());
            props.put(AbstractKafkaSchemaSerDeConfig.ID_COMPATIBILITY_STRICT, false);
        }
        KafkaJsonSchemaSerializer<Object> serializer = new KafkaJsonSchemaSerializer<>(client);
        serializer.configure(props, isKey);
        return serializer;
    }

    static KafkaAvroDeserializer createAvroDeserializer(
            SchemaRegistryClient client,
            KafkagenContext context,
            boolean isKey
    ) {
        Map<String, Object> props = new LinkedHashMap<>(KafkaPropertyFactory.buildRegistryProperties(context));
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, false);
        KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client);
        deserializer.configure(props, isKey);
        return deserializer;
    }

    static KafkaJsonSchemaDeserializer<JsonNode> createJsonSchemaDeserializer(
            SchemaRegistryClient client,
            KafkagenContext context,
            boolean isKey
    ) {
        Map<String, Object> props = new LinkedHashMap<>(KafkaPropertyFactory.buildRegistryProperties(context));
        props.put(KafkaJsonSchemaDeserializerConfig.FAIL_UNKNOWN_PROPERTIES, false);
        props.put(
                isKey ? KafkaJsonSchemaDeserializerConfig.JSON_KEY_TYPE
                        : KafkaJsonSchemaDeserializerConfig.JSON_VALUE_TYPE,
                JsonNode.class.getName());
        KafkaJsonSchemaDeserializer<JsonNode> deserializer = new KafkaJsonSchemaDeserializer<>(client);
        deserializer.configure(props, isKey);
        return deserializer;
    }

    static Object envelopeJsonSchema(SubjectSchemaInfo schemaInfo, JsonNode payload) {
        JsonSchema jsonSchema = new JsonSchema(schemaInfo.rawSchema());
        return JsonSchemaUtils.envelope(jsonSchema, payload);
    }

    static JsonNode deserializeValue(
            KafkagenContext context,
            String topic,
            boolean isKey,
            byte[] bytes,
            Headers headers,
            SchemaFormat format,
            SchemaService schemaService,
            AvroJsonSupport avroJsonSupport,
            SchemaRegistryClient registryClient,
            boolean pretty,
            Map<String, KafkaAvroDeserializer> avroDeserializers,
            Map<String, KafkaJsonSchemaDeserializer<JsonNode>> jsonDeserializers
    ) {
        if (bytes == null) {
            return null;
        }
        if (format == SchemaFormat.PLAIN_JSON || format == SchemaFormat.STRING) {
            return deserializePlain(bytes);
        }
        String cacheKey = topic + ":" + (isKey ? "key" : "value");
        if (format == SchemaFormat.AVRO) {
            KafkaAvroDeserializer deserializer = avroDeserializers.computeIfAbsent(
                    cacheKey, k -> createAvroDeserializer(registryClient, context, isKey));
            Object avroValue = deserializer.deserialize(topic, headers, bytes);
            Schema schema = resolveAvroSchema(
                    avroValue, bytes, topic, isKey, context, schemaService, avroJsonSupport, registryClient);
            return avroJsonSupport.avroToJson(avroValue, schema, pretty);
        }
        if (format == SchemaFormat.JSON_SCHEMA) {
            KafkaJsonSchemaDeserializer<JsonNode> deserializer = jsonDeserializers.computeIfAbsent(
                    cacheKey, k -> createJsonSchemaDeserializer(registryClient, context, isKey));
            Object value = deserializer.deserialize(topic, headers, bytes);
            if (value == null) {
                return null;
            }
            if (value instanceof JsonNode node) {
                return node;
            }
            return OBJECT_MAPPER.valueToTree(value);
        }
        return deserializePlain(bytes);
    }

    private static Schema resolveAvroSchema(
            Object avroValue,
            byte[] bytes,
            String topic,
            boolean isKey,
            KafkagenContext context,
            SchemaService schemaService,
            AvroJsonSupport avroJsonSupport,
            SchemaRegistryClient registryClient
    ) {
        if (avroValue instanceof GenericContainer container && container.getSchema() != null) {
            return container.getSchema();
        }
        if (registryClient != null && bytes.length >= 5 && bytes[0] == CONFLUENT_MAGIC_BYTE) {
            int schemaId = ByteBuffer.wrap(bytes, 1, 4).getInt();
            try {
                var parsed = registryClient.getSchemaById(schemaId);
                if (parsed != null && parsed.rawSchema() instanceof Schema schema) {
                    return schema;
                }
                if (parsed != null && parsed.canonicalString() != null) {
                    return avroJsonSupport.parseAvroSchemaString(parsed.canonicalString());
                }
            } catch (Exception ignored) {
                // Fall back to latest registered schema below
            }
        }
        Optional<SubjectSchemaInfo> info = schemaService.getLatestOrVersionSchema(context, topic, isKey, null);
        if (info.isPresent() && info.get().rawSchema() != null) {
            return avroJsonSupport.parseAvroSchemaString(info.get().rawSchema());
        }
        throw new KafkagenException("Unable to determine Avro schema for topic '" + topic + "' ("
                + (isKey ? "key" : "value") + ").");
    }

    static void closeSilently(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Suppress close errors during cleanup
        }
    }
}
