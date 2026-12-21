package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class RecordSerDeHelperTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String KEY_SCHEMA = """
            {
              "$schema": "http://json-schema.org/draft-07/schema#",
              "type": "object",
              "properties": {
                "id": {"type": "string"}
              },
              "required": ["id"]
            }
            """;
    private static final String VALUE_SCHEMA = """
            {
              "$schema": "http://json-schema.org/draft-07/schema#",
              "type": "object",
              "properties": {
                "name": {"type": "string"},
                "count": {"type": "integer"}
              },
              "required": ["name", "count"]
            }
            """;

    @Test
    void jsonSchemaDeserializerReturnsJsonNodeForBothKeyAndValue() throws Exception {
        SchemaRegistryClient client = new MockSchemaRegistryClient();
        int keyId = client.register("items-key", new JsonSchema(KEY_SCHEMA));
        int valId = client.register("items-value", new JsonSchema(VALUE_SCHEMA));
        SubjectSchemaInfo keyInfo = new SubjectSchemaInfo(
                "items-key", 1, keyId, SchemaFormat.JSON_SCHEMA, KEY_SCHEMA, "JSON");
        SubjectSchemaInfo valInfo = new SubjectSchemaInfo(
                "items-value", 1, valId, SchemaFormat.JSON_SCHEMA, VALUE_SCHEMA, "JSON");
        KafkagenContext ctx = new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), "http://mock-sr:8081", Map.of(), null);

        JsonNode keyPayload = MAPPER.readTree("{\"id\":\"sku-1\"}");
        JsonNode valPayload = MAPPER.readTree("{\"name\":\"widget\",\"count\":3}");

        try (KafkaJsonSchemaSerializer<Object> keySer =
                     RecordSerDeHelper.createJsonSchemaSerializer(client, ctx, keyInfo, true);
             KafkaJsonSchemaSerializer<Object> valSer =
                     RecordSerDeHelper.createJsonSchemaSerializer(client, ctx, valInfo, false);
             KafkaJsonSchemaDeserializer<JsonNode> keyDeser =
                     RecordSerDeHelper.createJsonSchemaDeserializer(client, ctx, true);
             KafkaJsonSchemaDeserializer<JsonNode> valDeser =
                     RecordSerDeHelper.createJsonSchemaDeserializer(client, ctx, false)) {

            byte[] keyBytes = keySer.serialize("items", RecordSerDeHelper.envelopeJsonSchema(keyInfo, keyPayload));
            byte[] valBytes = valSer.serialize("items", RecordSerDeHelper.envelopeJsonSchema(valInfo, valPayload));

            Object rawKey = keyDeser.deserialize("items", keyBytes);
            Object rawVal = valDeser.deserialize("items", valBytes);

            JsonNode keyResult = assertInstanceOf(JsonNode.class, rawKey);
            JsonNode valResult = assertInstanceOf(JsonNode.class, rawVal);
            assertEquals("sku-1", keyResult.get("id").textValue());
            assertEquals("widget", valResult.get("name").textValue());
            assertEquals(3, valResult.get("count").intValue());
        }
    }
}
