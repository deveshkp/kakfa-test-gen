package io.kafkagen.avro;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.kafkagen.model.KafkagenException;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultAvroJsonSupportTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final DefaultAvroJsonSupport support = new DefaultAvroJsonSupport();

    @Test
    void parsesSchemaFromFileAndString(@TempDir Path tempDir) throws Exception {
        String raw = """
                {
                  "type": "record",
                  "name": "Simple",
                  "namespace": "io.test",
                  "fields": [{"name": "id", "type": "int"}]
                }
                """;
        Path file = tempDir.resolve("simple.avsc");
        Files.writeString(file, raw, StandardCharsets.UTF_8);

        Schema fromFile = support.parseAvroSchema(file);
        Schema fromString = support.parseAvroSchemaString(raw);
        assertEquals(fromString, fromFile);
        assertEquals("io.test.Simple", fromFile.getFullName());

        assertThrows(KafkagenException.class, () -> support.parseAvroSchemaString("{not valid"));
        assertThrows(KafkagenException.class, () -> support.parseAvroSchemaString("  "));
    }

    @Test
    void roundTripsPrimitivesCollectionsEnumsFixedBytesDefaultsAndNestedRecords() throws Exception {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "Order",
                  "namespace": "io.test",
                  "fields": [
                    {"name": "id", "type": "long"},
                    {"name": "count", "type": "int"},
                    {"name": "weight", "type": "float"},
                    {"name": "total", "type": "double"},
                    {"name": "paid", "type": "boolean"},
                    {"name": "note", "type": "string", "default": "none"},
                    {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "DONE"]}},
                    {"name": "payload", "type": "bytes"},
                    {"name": "checksum", "type": {"type": "fixed", "name": "Hash4", "size": 4}},
                    {"name": "tags", "type": {"type": "array", "items": "string"}},
                    {"name": "attrs", "type": {"type": "map", "values": "int"}},
                    {
                      "name": "address",
                      "type": {
                        "type": "record",
                        "name": "Address",
                        "fields": [
                          {"name": "city", "type": "string"},
                          {"name": "zip", "type": "string", "default": "00000"}
                        ]
                      }
                    }
                  ]
                }
                """;
        Schema schema = support.parseAvroSchemaString(schemaJson);
        byte[] rawBytes = new byte[]{0, 1, 2, (byte) 0xFE, (byte) 0xFF};
        byte[] fixedBytes = new byte[]{10, 20, 30, 40};
        String rawBase64 = Base64.getEncoder().encodeToString(rawBytes);
        String fixedBase64 = Base64.getEncoder().encodeToString(fixedBytes);

        JsonNode input = MAPPER.readTree("""
                {
                  "id": 9000000001,
                  "count": 3,
                  "weight": 1.25,
                  "total": 99.95,
                  "paid": true,
                  "status": "DONE",
                  "payload": "%s",
                  "checksum": "%s",
                  "tags": ["fast", "vip"],
                  "attrs": {"priority": 1, "retry": 2},
                  "address": {"city": "Paris"}
                }
                """.formatted(rawBase64, fixedBase64));

        GenericRecord record = (GenericRecord) support.jsonToAvro(input, schema);
        assertEquals(9000000001L, record.get("id"));
        assertEquals(3, record.get("count"));
        assertEquals(1.25f, record.get("weight"));
        assertEquals(99.95, record.get("total"));
        assertEquals(true, record.get("paid"));
        assertEquals("none", record.get("note").toString());
        assertEquals("DONE", record.get("status").toString());
        assertEquals(List.of("fast", "vip"), record.get("tags"));
        assertEquals(Map.of("priority", 1, "retry", 2), record.get("attrs"));

        ByteBuffer payload = (ByteBuffer) record.get("payload");
        byte[] decodedPayload = new byte[payload.remaining()];
        payload.duplicate().get(decodedPayload);
        assertArrayEquals(rawBytes, decodedPayload);

        GenericFixed checksum = (GenericFixed) record.get("checksum");
        assertArrayEquals(fixedBytes, checksum.bytes());

        GenericRecord address = (GenericRecord) record.get("address");
        assertEquals("Paris", address.get("city"));
        assertEquals("00000", address.get("zip").toString());

        // Exercise Utf8 compatibility on output
        record.put("note", new Utf8("updated"));
        JsonNode output = support.avroToJson(record, schema, false);
        assertEquals("updated", output.get("note").textValue());
        assertEquals("DONE", output.get("status").textValue());
        assertEquals(rawBase64, output.get("payload").textValue());
        assertEquals(fixedBase64, output.get("checksum").textValue());
        assertEquals("00000", output.get("address").get("zip").textValue());
    }

    @Test
    void handlesNullableAndMultiTypeUnionsWrappedAndUnwrappedWithPrettyFlag() throws Exception {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "Event",
                  "namespace": "io.test",
                  "fields": [
                    {"name": "optName", "type": ["null", "string"], "default": null},
                    {
                      "name": "payload",
                      "type": [
                        "null",
                        "string",
                        "int",
                        {
                          "type": "record",
                          "name": "Detail",
                          "fields": [{"name": "code", "type": "string"}]
                        }
                      ]
                    }
                  ]
                }
                """;
        Schema schema = support.parseAvroSchemaString(schemaJson);

        // Unwrapped nullable + record
        JsonNode unwrappedRecord = MAPPER.readTree("""
                {"optName": "alice", "payload": {"code": "OK"}}
                """);
        GenericRecord rec1 = (GenericRecord) support.jsonToAvro(unwrappedRecord, schema);
        assertEquals("alice", rec1.get("optName"));
        assertInstanceOf(GenericRecord.class, rec1.get("payload"));

        JsonNode plainOut = support.avroToJson(rec1, schema, false);
        assertEquals("alice", plainOut.get("optName").textValue());
        assertEquals("OK", plainOut.get("payload").get("code").textValue());

        JsonNode prettyOut = support.avroToJson(rec1, schema, true);
        assertEquals("alice", prettyOut.get("optName").get("string").textValue());
        assertEquals("OK", prettyOut.get("payload").get("io.test.Detail").get("code").textValue());

        // Wrapped pretty output round-trips back to identical GenericRecord
        GenericRecord roundTripped = (GenericRecord) support.jsonToAvro(prettyOut, schema);
        assertEquals(rec1.get("optName"), roundTripped.get("optName"));
        assertEquals(((GenericRecord) rec1.get("payload")).get("code"),
                ((GenericRecord) roundTripped.get("payload")).get("code"));

        // Unwrapped primitive branches in multi-type union
        GenericRecord recStr = (GenericRecord) support.jsonToAvro(
                MAPPER.readTree("{\"payload\": \"hello\"}"), schema);
        assertNull(recStr.get("optName"));
        assertEquals("hello", recStr.get("payload"));

        GenericRecord recInt = (GenericRecord) support.jsonToAvro(
                MAPPER.readTree("{\"payload\": 42}"), schema);
        assertEquals(42, recInt.get("payload"));
        JsonNode prettyInt = support.avroToJson(recInt, schema, true);
        assertTrue(prettyInt.get("optName").isNull());
        assertEquals(42, prettyInt.get("payload").get("int").intValue());
    }

    @Test
    void supportsAllLogicalTypesAndRoundTrips() throws Exception {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "Ledger",
                  "namespace": "io.test",
                  "fields": [
                    {"name": "id", "type": {"type": "string", "logicalType": "uuid"}},
                    {"name": "bookingDate", "type": {"type": "int", "logicalType": "date"}},
                    {"name": "createdAt", "type": {"type": "long", "logicalType": "timestamp-millis"}},
                    {"name": "preciseAt", "type": {"type": "long", "logicalType": "timestamp-micros"}},
                    {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}},
                    {"name": "tax", "type": {"type": "fixed", "name": "Dec8", "size": 8, "logicalType": "decimal", "precision": 12, "scale": 3}}
                  ]
                }
                """;
        Schema schema = support.parseAvroSchemaString(schemaJson);
        JsonNode input = MAPPER.readTree("""
                {
                  "id": "123e4567-e89b-12d3-a456-426614174000",
                  "bookingDate": "2024-06-15",
                  "createdAt": "2024-06-15T10:20:30.456Z",
                  "preciseAt": "2024-06-15T10:20:30.456789Z",
                  "amount": "1234.5",
                  "tax": 42.125
                }
                """);

        GenericRecord record = (GenericRecord) support.jsonToAvro(input, schema);
        assertEquals("123e4567-e89b-12d3-a456-426614174000", record.get("id"));
        assertEquals((int) LocalDate.of(2024, 6, 15).toEpochDay(), record.get("bookingDate"));
        assertEquals(Instant.parse("2024-06-15T10:20:30.456Z").toEpochMilli(), record.get("createdAt"));

        Instant expectedMicros = Instant.parse("2024-06-15T10:20:30.456789Z");
        assertEquals(expectedMicros.getEpochSecond() * 1_000_000L + 456_789L, record.get("preciseAt"));

        Conversions.DecimalConversion conv = new Conversions.DecimalConversion();
        Schema amountSchema = schema.getField("amount").schema();
        BigDecimal amount = conv.fromBytes(
                ((ByteBuffer) record.get("amount")).duplicate(),
                amountSchema,
                (LogicalTypes.Decimal) amountSchema.getLogicalType()
        );
        assertEquals(new BigDecimal("1234.50"), amount);

        JsonNode output = support.avroToJson(record, schema, false);
        assertEquals("123e4567-e89b-12d3-a456-426614174000", output.get("id").textValue());
        assertEquals("2024-06-15", output.get("bookingDate").textValue());
        assertEquals("2024-06-15T10:20:30.456Z", output.get("createdAt").textValue());
        assertEquals("2024-06-15T10:20:30.456789Z", output.get("preciseAt").textValue());
        assertEquals(new BigDecimal("1234.50"), output.get("amount").decimalValue());
        assertEquals(new BigDecimal("42.125"), output.get("tax").decimalValue());

        // Numeric epoch inputs are also accepted
        JsonNode epochInput = MAPPER.readTree("""
                {
                  "id": "123e4567-e89b-12d3-a456-426614174000",
                  "bookingDate": 19889,
                  "createdAt": 1718446830456,
                  "preciseAt": 1718446830456789,
                  "amount": 10,
                  "tax": "0.001"
                }
                """);
        GenericRecord fromEpoch = (GenericRecord) support.jsonToAvro(epochInput, schema);
        assertEquals(19889, fromEpoch.get("bookingDate"));
    }

    @Test
    void validatesRequiredFieldsEnumsFixedSizeAndLogicalTypes() throws Exception {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "Strict",
                  "namespace": "io.test",
                  "fields": [
                    {"name": "name", "type": "string"},
                    {"name": "color", "type": {"type": "enum", "name": "Color", "symbols": ["RED", "BLUE"]}},
                    {"name": "uid", "type": {"type": "string", "logicalType": "uuid"}},
                    {"name": "code", "type": {"type": "fixed", "name": "Code2", "size": 2}}
                  ]
                }
                """;
        Schema schema = support.parseAvroSchemaString(schemaJson);

        KafkagenException missing = assertThrows(KafkagenException.class,
                () -> support.jsonToAvro(MAPPER.readTree("{\"color\":\"RED\",\"uid\":\"123e4567-e89b-12d3-a456-426614174000\",\"code\":\"ab\"}"), schema));
        assertTrue(missing.getMessage().contains("name"));

        KafkagenException badEnum = assertThrows(KafkagenException.class,
                () -> support.jsonToAvro(MAPPER.readTree("{\"name\":\"x\",\"color\":\"GREEN\",\"uid\":\"123e4567-e89b-12d3-a456-426614174000\",\"code\":\"ab\"}"), schema));
        assertTrue(badEnum.getMessage().contains("GREEN"));

        KafkagenException badUuid = assertThrows(KafkagenException.class,
                () -> support.jsonToAvro(MAPPER.readTree("{\"name\":\"x\",\"color\":\"RED\",\"uid\":\"not-a-uuid\",\"code\":\"ab\"}"), schema));
        assertTrue(badUuid.getMessage().contains("UUID"));

        KafkagenException badFixed = assertThrows(KafkagenException.class,
                () -> support.jsonToAvro(MAPPER.readTree("{\"name\":\"x\",\"color\":\"RED\",\"uid\":\"123e4567-e89b-12d3-a456-426614174000\",\"code\":\"abc\"}"), schema));
        assertTrue(badFixed.getMessage().contains("2 bytes"));
    }
}
