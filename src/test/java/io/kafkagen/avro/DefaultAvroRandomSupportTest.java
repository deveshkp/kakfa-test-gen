package io.kafkagen.avro;

import io.kafkagen.model.KafkagenException;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultAvroRandomSupportTest {

    private final DefaultAvroJsonSupport jsonSupport = new DefaultAvroJsonSupport();

    @Test
    void seededGenerationIsDeterministicAcrossAllTypesAndLogicalTypes() {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "AllTypes",
                  "namespace": "io.test",
                  "fields": [
                    {"name": "b", "type": "boolean"},
                    {"name": "i", "type": "int"},
                    {"name": "l", "type": "long"},
                    {"name": "f", "type": "float"},
                    {"name": "d", "type": "double"},
                    {"name": "s", "type": "string"},
                    {"name": "by", "type": "bytes"},
                    {"name": "fx", "type": {"type": "fixed", "name": "Fx4", "size": 4}},
                    {"name": "en", "type": {"type": "enum", "name": "Kind", "symbols": ["A", "B", "C"]}},
                    {"name": "arr", "type": {"type": "array", "items": "int"}},
                    {"name": "mp", "type": {"type": "map", "values": "string"}},
                    {"name": "opt", "type": ["null", "string"]},
                    {"name": "uid", "type": {"type": "string", "logicalType": "uuid"}},
                    {"name": "dt", "type": {"type": "int", "logicalType": "date"}},
                    {"name": "tsMs", "type": {"type": "long", "logicalType": "timestamp-millis"}},
                    {"name": "tsUs", "type": {"type": "long", "logicalType": "timestamp-micros"}},
                    {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 8, "scale": 2}},
                    {"name": "tax", "type": {"type": "fixed", "name": "Dec6", "size": 6, "logicalType": "decimal", "precision": 8, "scale": 2}}
                  ]
                }
                """;
        Schema schema = jsonSupport.parseAvroSchemaString(schemaJson);

        List<Object> run1 = new DefaultAvroRandomSupport(new Random(42L)).generateRandom(schema, 5, "topic");
        List<Object> run2 = new DefaultAvroRandomSupport(new Random(42L)).generateRandom(schema, 5, "topic");
        assertEquals(5, run1.size());
        assertEquals(run1, run2);

        GenericRecord first = (GenericRecord) run1.get(0);
        assertInstanceOf(Boolean.class, first.get("b"));
        assertInstanceOf(Integer.class, first.get("i"));
        assertInstanceOf(Long.class, first.get("l"));
        assertInstanceOf(Float.class, first.get("f"));
        assertInstanceOf(Double.class, first.get("d"));
        assertInstanceOf(String.class, first.get("s"));
        assertInstanceOf(ByteBuffer.class, first.get("by"));
        assertEquals(4, ((GenericFixed) first.get("fx")).bytes().length);
        assertTrue(Set.of("A", "B", "C").contains(first.get("en").toString()));
        assertInstanceOf(List.class, first.get("arr"));
        assertInstanceOf(Map.class, first.get("mp"));
        assertNotNull(UUID.fromString(first.get("uid").toString()));

        Conversions.DecimalConversion conv = new Conversions.DecimalConversion();
        Schema amtSchema = schema.getField("amt").schema();
        BigDecimal amt = conv.fromBytes(
                ((ByteBuffer) first.get("amt")).duplicate(),
                amtSchema,
                (LogicalTypes.Decimal) amtSchema.getLogicalType()
        );
        assertEquals(2, amt.scale());
    }

    @Test
    void honorsArgPropertiesAndAliasOptions() {
        String schemaJson = """
                {
                  "type": "record",
                  "name": "Constrained",
                  "namespace": "io.test",
                  "fields": [
                    {
                      "name": "country",
                      "type": "string",
                      "arg.properties": {"options": ["US", "FR", "DE"]}
                    },
                    {
                      "name": "tier",
                      "type": "string",
                      "avro-random-generator.options": ["GOLD", "SILVER"]
                    },
                    {
                      "name": "age",
                      "type": "int",
                      "arg.properties": {"range": {"min": 18, "max": 25}}
                    },
                    {
                      "name": "token",
                      "type": "string",
                      "arg.properties": {"length": {"min": 8, "max": 8}}
                    },
                    {
                      "name": "sku",
                      "type": "string",
                      "arg.properties": {"regex": "[A-Z]{3}-[0-9]{4}"}
                    },
                    {
                      "name": "items",
                      "type": {"type": "array", "items": "string"},
                      "arg.properties": {"iteration": 3}
                    },
                    {
                      "name": "meta",
                      "type": {"type": "map", "values": "int"},
                      "arg.properties": {"iteration": {"min": 2, "max": 2}}
                    }
                  ]
                }
                """;
        Schema schema = jsonSupport.parseAvroSchemaString(schemaJson);
        List<Object> records = new DefaultAvroRandomSupport(new Random(7L)).generateRandom(schema, 20, "orders");

        for (Object obj : records) {
            GenericRecord rec = (GenericRecord) obj;
            assertTrue(Set.of("US", "FR", "DE").contains(rec.get("country").toString()));
            assertTrue(Set.of("GOLD", "SILVER").contains(rec.get("tier").toString()));
            int age = (Integer) rec.get("age");
            assertTrue(age >= 18 && age <= 25, "age out of range: " + age);
            assertEquals(8, rec.get("token").toString().length());
            assertTrue(rec.get("sku").toString().matches("[A-Z]{3}-[0-9]{4}"),
                    "sku did not match regex: " + rec.get("sku"));
            assertEquals(3, ((List<?>) rec.get("items")).size());
            assertEquals(2, ((Map<?, ?>) rec.get("meta")).size());
        }
    }

    @Test
    void guardsRecursiveSchemasAndValidatesIterations() {
        String recursiveJson = """
                {
                  "type": "record",
                  "name": "TreeNode",
                  "namespace": "io.test",
                  "fields": [
                    {"name": "label", "type": "string"},
                    {"name": "child", "type": ["null", "TreeNode"], "default": null}
                  ]
                }
                """;
        Schema recursiveSchema = jsonSupport.parseAvroSchemaString(recursiveJson);
        List<Object> generated = new DefaultAvroRandomSupport(new Random(123L))
                .generateRandom(recursiveSchema, 5, "tree");
        assertEquals(5, generated.size());
        for (Object item : generated) {
            assertInstanceOf(GenericRecord.class, item);
        }

        assertEquals(0, new DefaultAvroRandomSupport().generateRandom(recursiveSchema, 0, "tree").size());
        KafkagenException ex = assertThrows(KafkagenException.class,
                () -> new DefaultAvroRandomSupport().generateRandom(recursiveSchema, -1, "tree"));
        assertEquals(2, ex.getExitCode());
    }
}
