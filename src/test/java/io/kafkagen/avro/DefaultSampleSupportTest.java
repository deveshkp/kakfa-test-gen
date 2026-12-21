package io.kafkagen.avro;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.OutputFormat;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import io.kafkagen.service.SchemaService;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DefaultSampleSupportTest {

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();
    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

    private final SchemaService schemaService = mock(SchemaService.class);

    private final KafkagenContext ctx = new KafkagenContext(
            "localhost:9092", null, null, null, Map.of(), "http://localhost:8081", Map.of(), null);

    @Test
    void generatesAvroSampleInJsonYamlWithDocsAndPrettyUnions() throws Exception {
        String keySchema = "\"string\"";
        String valueSchema = """
                {
                  "type": "record",
                  "name": "User",
                  "namespace": "io.test",
                  "fields": [
                    {"name": "id", "type": {"type": "string", "logicalType": "uuid"}, "doc": "Unique user id"},
                    {"name": "role", "type": {"type": "enum", "name": "Role", "symbols": ["ADMIN", "VIEWER"]}, "default": "VIEWER"},
                    {"name": "nickname", "type": ["null", "string"], "doc": "Optional display name"},
                    {"name": "createdAt", "type": {"type": "long", "logicalType": "timestamp-millis"}}
                  ]
                }
                """;
        when(schemaService.isRegistryConfigured(ctx)).thenReturn(true);
        when(schemaService.getLatestOrVersionSchema(ctx, "users", true, null))
                .thenReturn(Optional.of(new SubjectSchemaInfo("users-key", 1, 1, SchemaFormat.AVRO, keySchema, "AVRO")));
        when(schemaService.getLatestOrVersionSchema(ctx, "users", false, null))
                .thenReturn(Optional.of(new SubjectSchemaInfo("users-value", 1, 2, SchemaFormat.AVRO, valueSchema, "AVRO")));

        DefaultSampleSupport support = new DefaultSampleSupport(
                schemaService, new DefaultAvroJsonSupport(), new DefaultAvroRandomSupport());

        // Plain JSON (no docs, unwrapped unions)
        String json = support.generateSample(ctx, "users", OutputFormat.JSON, false, false, false);
        JsonNode root = JSON_MAPPER.readTree(json);
        assertTrue(root.isArray());
        assertEquals(1, root.size());
        JsonNode value = root.get(0).get("value");
        assertEquals("00000000-0000-0000-0000-000000000001", value.get("id").textValue());
        assertEquals("VIEWER", value.get("role").textValue());
        assertEquals("sample-nickname", value.get("nickname").textValue());
        assertEquals("2024-01-15T12:00:00Z", value.get("createdAt").textValue());

        // With doc comments and pretty union wrapping
        String docPrettyJson = support.generateSample(ctx, "users", OutputFormat.JSON, true, true, false);
        assertTrue(docPrettyJson.contains("// Unique user id"));
        assertTrue(docPrettyJson.contains("// Optional display name"));
        assertTrue(docPrettyJson.contains("\"string\": \"sample-nickname\""));

        // YAML output (no comment headers)
        String yaml = support.generateSample(ctx, "users", OutputFormat.YAML, true, true, false);
        assertFalse(yaml.contains("// Unique user id"));
        JsonNode yamlNode = YAML_MAPPER.readTree(yaml);
        assertTrue(yamlNode.isArray());
        assertEquals("sample-nickname", yamlNode.get(0).get("value").get("nickname").get("string").textValue());
    }

    @Test
    void generatesJsonSchemaSampleWithDefsEnumsDefaultsAndDescriptions() throws Exception {
        String jsonSchema = """
                {
                  "$schema": "https://json-schema.org/draft/2020-12/schema",
                  "type": "object",
                  "required": ["orderId", "address"],
                  "properties": {
                    "orderId": {"type": "string", "format": "uuid", "description": "Order identifier"},
                    "status": {"type": "string", "enum": ["PENDING", "SHIPPED"], "description": "Current status"},
                    "quantity": {"type": "integer", "default": 5},
                    "address": {"$ref": "#/$defs/Address"},
                    "tags": {"type": "array", "items": {"type": "string"}}
                  },
                  "$defs": {
                    "Address": {
                      "type": "object",
                      "description": "Shipping address",
                      "properties": {
                        "city": {"type": "string", "examples": ["Lyon"]},
                        "country": {"type": "string", "default": "FR"}
                      }
                    }
                  }
                }
                """;
        when(schemaService.isRegistryConfigured(ctx)).thenReturn(true);
        when(schemaService.getLatestOrVersionSchema(ctx, "orders", true, null)).thenReturn(Optional.empty());
        when(schemaService.getLatestOrVersionSchema(ctx, "orders", false, null))
                .thenReturn(Optional.of(new SubjectSchemaInfo(
                        "orders-value", 1, 5, SchemaFormat.JSON_SCHEMA, jsonSchema, "JSON")));

        DefaultSampleSupport support = new DefaultSampleSupport(
                schemaService, new DefaultAvroJsonSupport(), new DefaultAvroRandomSupport());

        String output = support.generateSample(ctx, "orders", OutputFormat.JSON, true, false, false);
        assertTrue(output.contains("// Order identifier"));
        assertTrue(output.contains("// Current status"));
        assertTrue(output.contains("// Shipping address"));

        String withoutDocs = support.generateSample(ctx, "orders", OutputFormat.JSON, false, false, false);
        JsonNode root = JSON_MAPPER.readTree(withoutDocs);
        JsonNode val = root.get(0).get("value");
        assertEquals("sample-key", root.get(0).get("key").textValue());
        assertEquals("00000000-0000-0000-0000-000000000001", val.get("orderId").textValue());
        assertEquals("PENDING", val.get("status").textValue());
        assertEquals(5, val.get("quantity").intValue());
        assertEquals("Lyon", val.get("address").get("city").textValue());
        assertEquals("FR", val.get("address").get("country").textValue());
        assertTrue(val.get("tags").isArray());
    }

    @Test
    void fallsBackToPlainPlaceholderWhenPlainOrNoSchemaFound() throws Exception {
        DefaultSampleSupport support = new DefaultSampleSupport(
                schemaService, new DefaultAvroJsonSupport(), new DefaultAvroRandomSupport());

        String plain = support.generateSample(ctx, "raw-topic", OutputFormat.JSON, false, false, true);
        JsonNode root = JSON_MAPPER.readTree(plain);
        assertEquals("sample-key", root.get(0).get("key").textValue());
        assertEquals("value", root.get(0).get("value").get("field").textValue());
        verifyNoInteractions(schemaService);

        when(schemaService.isRegistryConfigured(ctx)).thenReturn(true);
        when(schemaService.getLatestOrVersionSchema(ctx, "empty-topic", true, null)).thenReturn(Optional.empty());
        when(schemaService.getLatestOrVersionSchema(ctx, "empty-topic", false, null)).thenReturn(Optional.empty());
        String missing = support.generateSample(ctx, "empty-topic", OutputFormat.YAML, false, false, false);
        JsonNode yamlRoot = YAML_MAPPER.readTree(missing);
        assertEquals("sample-key", yamlRoot.get(0).get("key").textValue());
        assertEquals("value", yamlRoot.get(0).get("value").get("field").textValue());
    }
}
