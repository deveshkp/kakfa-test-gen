package io.kafkagen.data;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.OutputFormat;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultDatasetIOTest {

    private final DefaultDatasetIO io = new DefaultDatasetIO();
    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path tempDir;

    @Test
    void roundtripsJsonWithTombstonesHeadersMetadataAndVersions() throws IOException {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("trace-id", "abc-123");
        headers.put("source", "unit-test");

        List<DatasetRecord> input = List.of(
                new DatasetRecord(
                        "orders",
                        mapper.readTree("\"k1\""),
                        mapper.readTree("{\"id\":1,\"total\":99.5,\"active\":true}"),
                        headers,
                        1700000000000L,
                        2,
                        1,
                        3
                ),
                new DatasetRecord(
                        null,
                        NullNode.getInstance(),
                        null,
                        Map.of(),
                        null,
                        null,
                        null,
                        null
                )
        );

        String compact = io.writeDataset(input, OutputFormat.JSON, false);
        assertFalse(compact.contains("\n"));
        var compactArray = mapper.readTree(compact);
        var tombstoneJson = compactArray.get(1);
        assertTrue(tombstoneJson.has("key") && tombstoneJson.get("key").isNull());
        assertTrue(tombstoneJson.has("value") && tombstoneJson.get("value").isNull());
        assertFalse(tombstoneJson.has("headers"));
        assertFalse(tombstoneJson.has("timestamp"));
        assertFalse(tombstoneJson.has("partition"));

        Path jsonFile = tempDir.resolve("nested/orders.json");
        io.writeDatasetToFile(input, jsonFile, OutputFormat.JSON, true);
        String pretty = Files.readString(jsonFile);
        assertTrue(pretty.contains("\n"));
        assertTrue(pretty.contains("\"value\" : null") || pretty.contains("\"value\": null"));

        List<DatasetRecord> readBack = io.readDataset(jsonFile);
        assertEquals(2, readBack.size());

        DatasetRecord first = readBack.get(0);
        assertEquals("orders", first.topic());
        assertEquals("k1", first.key().asText());
        assertEquals(1, first.value().get("id").asInt());
        assertEquals(99.5, first.value().get("total").asDouble());
        assertTrue(first.value().get("active").asBoolean());
        assertEquals(headers, first.headers());
        assertEquals(1700000000000L, first.timestamp());
        assertEquals(2, first.partition());
        assertEquals(1, first.keySubjectVersion());
        assertEquals(3, first.valueSubjectVersion());

        DatasetRecord tombstone = readBack.get(1);
        assertTrue(tombstone.key().isNull());
        assertTrue(tombstone.value().isNull());
        assertTrue(tombstone.headers().isEmpty());
    }

    @Test
    void roundtripsYamlWithTombstonesAndHeaders() {
        List<DatasetRecord> input = List.of(
                new DatasetRecord(
                        "users",
                        mapper.getNodeFactory().textNode("u-1"),
                        mapper.createObjectNode().put("name", "Alice").put("age", 30),
                        Map.of("h1", "v1"),
                        1700000001234L,
                        0,
                        2,
                        4
                ),
                new DatasetRecord(
                        "users",
                        mapper.getNodeFactory().textNode("u-2"),
                        NullNode.getInstance(),
                        Map.of(),
                        null,
                        null,
                        null,
                        null
                )
        );

        Path yamlFile = tempDir.resolve("users.yaml");
        io.writeDatasetToFile(input, yamlFile, OutputFormat.YAML, true);

        String yaml = io.writeDataset(input, OutputFormat.YAML, false);
        assertFalse(yaml.startsWith("---"));
        assertTrue(yaml.contains("value: null"));
        String secondEntry = yaml.substring(yaml.indexOf("u-2"));
        assertFalse(secondEntry.contains("headers:"));
        assertFalse(secondEntry.contains("timestamp:"));

        List<DatasetRecord> readBack = io.readDataset(yamlFile);
        assertEquals(2, readBack.size());
        assertEquals("Alice", readBack.get(0).value().get("name").asText());
        assertEquals("v1", readBack.get(0).headers().get("h1"));
        assertEquals(1700000001234L, readBack.get(0).timestamp());
        assertEquals(0, readBack.get(0).partition());
        assertEquals(2, readBack.get(0).keySubjectVersion());
        assertEquals(4, readBack.get(0).valueSubjectVersion());
        assertEquals("u-2", readBack.get(1).key().asText());
        assertTrue(readBack.get(1).value().isNull());
    }

    @Test
    void handlesEmptyArrayAndContentSniffing() throws IOException {
        Path emptyJson = tempDir.resolve("empty.json");
        Files.writeString(emptyJson, "[]");
        assertEquals(List.of(), io.readDataset(emptyJson));

        Path emptyYaml = tempDir.resolve("empty.yml");
        Files.writeString(emptyYaml, "[]\n");
        assertEquals(List.of(), io.readDataset(emptyYaml));

        Path sniffJson = tempDir.resolve("data.txt");
        Files.writeString(sniffJson, "  [{\"key\": \"k\", \"value\": \"v\"}]");
        List<DatasetRecord> sniffedJson = io.readDataset(sniffJson);
        assertEquals(1, sniffedJson.size());
        assertEquals("v", sniffedJson.get(0).value().asText());

        Path sniffYaml = tempDir.resolve("data.dat");
        Files.writeString(sniffYaml, "- key: k2\n  value: null\n");
        List<DatasetRecord> sniffedYaml = io.readDataset(sniffYaml);
        assertEquals(1, sniffedYaml.size());
        assertEquals("k2", sniffedYaml.get(0).key().asText());
        assertNotNull(sniffedYaml.get(0).value());
        assertTrue(sniffedYaml.get(0).value().isNull());
    }

    @Test
    void rejectsMissingEmptyMalformedAndNullElements() throws IOException {
        assertThrows(KafkagenException.class, () -> io.readDataset(tempDir.resolve("missing.json")));

        Path blank = tempDir.resolve("blank.json");
        Files.writeString(blank, "   \n");
        assertThrows(KafkagenException.class, () -> io.readDataset(blank));

        Path singleObject = tempDir.resolve("object.json");
        Files.writeString(singleObject, "{\"key\": \"k\", \"value\": \"v\"}");
        assertThrows(KafkagenException.class, () -> io.readDataset(singleObject));

        Path malformed = tempDir.resolve("bad.json");
        Files.writeString(malformed, "[{\"key\": ]");
        assertThrows(KafkagenException.class, () -> io.readDataset(malformed));

        Path trailing = tempDir.resolve("trailing.json");
        Files.writeString(trailing, "[] garbage");
        assertThrows(KafkagenException.class, () -> io.readDataset(trailing));

        Path withNull = tempDir.resolve("null-entry.json");
        Files.writeString(withNull, "[null]");
        assertThrows(KafkagenException.class, () -> io.readDataset(withNull));

        Path badYaml = tempDir.resolve("bad.yaml");
        Files.writeString(badYaml, "- key: [unclosed");
        assertThrows(KafkagenException.class, () -> io.readDataset(badYaml));
    }
}
