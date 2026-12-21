package io.kafkagen.data;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultTemplateRendererTest {

    private final DefaultTemplateRenderer renderer = new DefaultTemplateRenderer();

    @TempDir
    Path tempDir;

    @Test
    void rendersJsonTemplateWithTypedValuesInlineInterpolationAndEscaping() throws IOException {
        Path template = tempDir.resolve("order.json");
        Files.writeString(template, """
                {
                  "key": "order-${id}",
                  "headers": {
                    "x-trace": "${id}",
                    "x-${headerSuffix}": "val-${label}"
                  },
                  "timestamp": "${ts}",
                  "partition": "${part}",
                  "value": {
                    "id": "${id}",
                    "active": "${active}",
                    "discount": "${discount}",
                    "note": "${note}",
                    "greeting": "Hello \\"${note}\\" from ${id}-${label}!",
                    "nested": "${nested}",
                    "tags": "${tags}"
                  }
                }
                """);

        Map<String, Object> vars1 = new LinkedHashMap<>();
        vars1.put("id", 42);
        vars1.put("headerSuffix", "env");
        vars1.put("label", "prod$1\\us");
        vars1.put("ts", 1700000000123L);
        vars1.put("part", 1);
        vars1.put("active", true);
        vars1.put("discount", null);
        vars1.put("note", "line1\n\"quoted\"\\${notReplaced}");
        vars1.put("nested", Map.of("city", "Paris", "zip", 75001));
        vars1.put("tags", List.of("vip", "express"));

        Map<String, Object> vars2 = new LinkedHashMap<>();
        vars2.put("id", 99);
        vars2.put("headerSuffix", "region");
        vars2.put("label", "eu");
        vars2.put("ts", 1700000000999L);
        vars2.put("part", 0);
        vars2.put("active", false);
        vars2.put("discount", 12.5);
        vars2.put("note", "ok");
        vars2.put("nested", Map.of("city", "Lyon", "zip", 69000));
        vars2.put("tags", List.of());

        Map<String, Map<String, Object>> instances = new LinkedHashMap<>();
        instances.put("first", vars1);
        instances.put("second", vars2);

        List<DatasetRecord> rendered = renderer.render(template, instances, "orders-topic");
        assertEquals(2, rendered.size());

        DatasetRecord r1 = rendered.get(0);
        assertEquals("orders-topic", r1.topic());
        assertEquals("order-42", r1.key().asText());
        assertEquals("42", r1.headers().get("x-trace"));
        assertEquals("val-prod$1\\us", r1.headers().get("x-env"));
        assertEquals(1700000000123L, r1.timestamp());
        assertEquals(1, r1.partition());
        assertTrue(r1.value().get("id").isInt());
        assertEquals(42, r1.value().get("id").asInt());
        assertTrue(r1.value().get("active").isBoolean());
        assertTrue(r1.value().get("active").asBoolean());
        assertTrue(r1.value().get("discount").isNull());
        assertEquals("line1\n\"quoted\"\\${notReplaced}", r1.value().get("note").asText());
        assertEquals(
                "Hello \"line1\n\"quoted\"\\${notReplaced}\" from 42-prod$1\\us!",
                r1.value().get("greeting").asText()
        );
        assertEquals("Paris", r1.value().get("nested").get("city").asText());
        assertEquals(75001, r1.value().get("nested").get("zip").asInt());
        assertTrue(r1.value().get("tags").isArray());
        assertEquals("vip", r1.value().get("tags").get(0).asText());

        DatasetRecord r2 = rendered.get(1);
        assertEquals("order-99", r2.key().asText());
        assertEquals("val-eu", r2.headers().get("x-region"));
        assertFalse(r2.value().get("active").asBoolean());
        assertEquals(12.5, r2.value().get("discount").asDouble());
        assertEquals(0, r2.value().get("tags").size());
    }

    @Test
    void rendersYamlArrayTemplatePreservingExplicitRecordTopic() throws IOException {
        Path template = tempDir.resolve("events.yaml");
        Files.writeString(template, """
                - topic: explicit-topic
                  key: "${id}"
                  value: "${payload}"
                - key: "audit-${id}"
                  value:
                    event: "created-${id}"
                    meta: "meta=${payload}"
                """);

        Map<String, Map<String, Object>> instances = new LinkedHashMap<>();
        instances.put("item1", Map.of("id", "A1", "payload", Map.of("ok", true)));
        Map<String, Object> tombstoneVars = new LinkedHashMap<>();
        tombstoneVars.put("id", "A2");
        tombstoneVars.put("payload", null);
        instances.put("item2", tombstoneVars);

        List<DatasetRecord> rendered = renderer.render(template, instances, "default-topic");
        assertEquals(4, rendered.size());

        assertEquals("explicit-topic", rendered.get(0).topic());
        assertEquals("A1", rendered.get(0).key().asText());
        assertTrue(rendered.get(0).value().get("ok").asBoolean());

        assertEquals("default-topic", rendered.get(1).topic());
        assertEquals("audit-A1", rendered.get(1).key().asText());
        assertEquals("created-A1", rendered.get(1).value().get("event").asText());
        assertEquals("meta={\"ok\":true}", rendered.get(1).value().get("meta").asText());

        assertTrue(rendered.get(2).value().isNull());
        assertEquals("meta=null", rendered.get(3).value().get("meta").asText());
    }

    @Test
    void reportsMissingVariableWithVariableAndEntryNames() throws IOException {
        Path template = tempDir.resolve("tpl.json");
        Files.writeString(template, """
                { "key": "${id}", "value": { "name": "${missingField}" } }
                """);

        Map<String, Map<String, Object>> instances = Map.of(
                "case-alpha", Map.of("id", 1)
        );
        KafkagenException ex = assertThrows(
                KafkagenException.class,
                () -> renderer.render(template, instances, "orders")
        );
        assertTrue(ex.getMessage().contains("missingField"));
        assertTrue(ex.getMessage().contains("case-alpha"));

        Map<String, Map<String, Object>> nullEntry = new LinkedHashMap<>();
        nullEntry.put("case-null", null);
        KafkagenException nullEx = assertThrows(
                KafkagenException.class,
                () -> renderer.render(template, nullEntry, "orders")
        );
        assertTrue(nullEx.getMessage().contains("id"));
        assertTrue(nullEx.getMessage().contains("case-null"));
    }

    @Test
    void handlesEmptyVariablesAndInvalidTemplates() throws IOException {
        Path template = tempDir.resolve("valid.json");
        Files.writeString(template, "{ \"key\": \"k\", \"value\": \"v\" }");
        assertTrue(renderer.render(template, Map.of(), "topic").isEmpty());
        assertTrue(renderer.render(template, null, "topic").isEmpty());

        assertThrows(KafkagenException.class, () -> renderer.render(tempDir.resolve("nope.json"), Map.of("a", Map.of()), "t"));

        Path empty = tempDir.resolve("empty.json");
        Files.writeString(empty, "  ");
        assertThrows(KafkagenException.class, () -> renderer.render(empty, Map.of("a", Map.of()), "t"));

        Path scalar = tempDir.resolve("scalar.json");
        Files.writeString(scalar, "\"hello\"");
        assertThrows(KafkagenException.class, () -> renderer.render(scalar, Map.of("a", Map.of()), "t"));

        Path badArray = tempDir.resolve("bad-array.json");
        Files.writeString(badArray, "[123]");
        assertThrows(KafkagenException.class, () -> renderer.render(badArray, Map.of("a", Map.of()), "t"));
    }
}
