package io.kafkagen.data;

import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.LoadedScenario;
import io.kafkagen.model.Scenario;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultScenarioLoaderTest {

    private final DefaultScenarioLoader loader = new DefaultScenarioLoader();

    @TempDir
    Path tempDir;

    @Test
    void loadsSingleDocumentScenario() throws IOException {
        Path file = tempDir.resolve("single.yaml");
        Files.writeString(file, """
                apiVersion: v1
                metadata:
                  description: Load orders
                spec:
                  topic: orders
                  maxInterval: 250
                  datasetFile: datasets/orders.json
                """);

        List<LoadedScenario> loaded = loader.loadScenarios(file);
        assertEquals(1, loaded.size());
        assertEquals(file.toAbsolutePath().normalize(), loaded.get(0).sourceFile());
        assertEquals("Load orders", loaded.get(0).scenario().metadata().description());
        assertEquals("orders", loaded.get(0).scenario().spec().topic());
        assertEquals(250L, loaded.get(0).scenario().spec().maxInterval());
        assertEquals("datasets/orders.json", loaded.get(0).scenario().spec().datasetFile());
    }

    @Test
    void loadsMultiDocumentYamlSkippingEmptyDocuments() throws IOException {
        Path file = tempDir.resolve("multi.yaml");
        Files.writeString(file, """
                ---
                # leading comment-only doc
                ---
                apiVersion: v1
                metadata:
                  description: First
                spec:
                  datasetFile: datasets/one.yaml
                ---
                ---
                apiVersion: v1
                metadata:
                  description: Second
                spec:
                  topic: users
                  templateFile: templates/user.json
                  variables:
                    u1:
                      id: 1
                ---
                apiVersion: v1
                metadata:
                  description: Third
                spec:
                  topic: events
                  avroFile: avro/event.avsc
                  iterations: 5
                ---
                """);

        List<LoadedScenario> loaded = loader.loadScenarios(file);
        assertEquals(3, loaded.size());
        assertEquals("First", loaded.get(0).scenario().metadata().description());
        assertEquals("Second", loaded.get(1).scenario().metadata().description());
        assertEquals(1, loaded.get(1).scenario().spec().variables().get("u1").get("id"));
        assertEquals("Third", loaded.get(2).scenario().metadata().description());
        assertEquals(5, loaded.get(2).scenario().spec().iterations());
    }

    @Test
    void scansDirectoryInLexicographicOrderIgnoringHiddenAndNonYamlFiles() throws IOException {
        Path root = tempDir.resolve(".hidden-ancestor/scenarios");
        Files.createDirectories(root.resolve("sub"));
        Files.createDirectories(root.resolve(".hidden-dir"));

        Files.writeString(root.resolve("02-second.yml"), """
                apiVersion: v1
                metadata: { description: "02" }
                spec:
                  topic: t2
                  datasetFile: d2.json
                """);
        Files.writeString(root.resolve("01-first.yaml"), """
                apiVersion: v1
                metadata: { description: "01" }
                spec:
                  topic: t1
                  datasetFile: d1.json
                """);
        Files.writeString(root.resolve("sub/03-third.yaml"), """
                apiVersion: v1
                metadata: { description: "03" }
                spec:
                  topic: t3
                  datasetFile: d3.json
                """);
        Files.writeString(root.resolve(".ignored.yaml"), "invalid: [yaml");
        Files.writeString(root.resolve(".hidden-dir/secret.yaml"), "invalid: [yaml");
        Files.writeString(root.resolve("notes.txt"), "not yaml");

        List<LoadedScenario> loaded = loader.loadScenarios(root);
        assertEquals(List.of("01", "02", "03"),
                loaded.stream().map(s -> s.scenario().metadata().description()).toList());
    }

    @Test
    void validatesMutuallyExclusiveModesTopicAndIterations() throws IOException {
        assertInvalidScenario("apiVersion: v1\nmetadata:\n  description: no spec\n");

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  topic: orders
                """);

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  topic: orders
                  datasetFile: a.json
                  templateFile: b.json
                """);

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  topic: orders
                  datasetFile: a.json
                  templateFile: b.json
                  avroFile: c.avsc
                  iterations: 1
                """);

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  templateFile: b.json
                """);

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  avroFile: c.avsc
                  iterations: 10
                """);

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  topic: events
                  avroFile: c.avsc
                """);

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  topic: events
                  avroFile: c.avsc
                  iterations: 0
                """);

        assertInvalidScenario("""
                apiVersion: v1
                spec:
                  topic: orders
                  maxInterval: -5
                  datasetFile: a.json
                """);

        assertThrows(KafkagenException.class, () -> loader.loadScenarios(tempDir.resolve("missing.yaml")));
    }

    @Test
    void resolvesRelativeWindowsAndAbsolutePaths() throws IOException {
        Path scenariosDir = tempDir.resolve("scenarios");
        Files.createDirectories(scenariosDir);
        Path scenarioFile = scenariosDir.resolve("play.yaml");
        Scenario scenario = new Scenario("v1", null, new Scenario.ScenarioSpec(
                "orders", null, "datasets/orders.json", null, null, null, null));
        LoadedScenario loaded = new LoadedScenario(scenarioFile, scenario);

        assertEquals(
                scenariosDir.resolve("datasets/orders.json").normalize(),
                loader.resolveRelativePath(loaded, "datasets/orders.json")
        );
        assertEquals(
                scenariosDir.resolve("datasets/orders.json").normalize(),
                loader.resolveRelativePath(loaded, "datasets\\orders.json")
        );

        Path abs = tempDir.resolve("abs/data.json").toAbsolutePath().normalize();
        assertEquals(abs, loader.resolveRelativePath(loaded, abs.toString()));

        LoadedScenario noParent = new LoadedScenario(Path.of("play.yaml"), scenario);
        assertEquals(
                Path.of("").toAbsolutePath().resolve("datasets/orders.json").normalize(),
                loader.resolveRelativePath(noParent, "datasets/orders.json")
        );

        LoadedScenario missingParent = new LoadedScenario(tempDir.resolve("nonexistent/play.yaml"), scenario);
        assertEquals(
                Path.of("").toAbsolutePath().resolve("datasets/orders.json").normalize(),
                loader.resolveRelativePath(missingParent, "datasets/orders.json")
        );
    }

    @Test
    void emptyFileAndDirectoryReturnEmptyList() throws IOException {
        Path emptyFile = tempDir.resolve("empty.yaml");
        Files.writeString(emptyFile, "   \n");
        assertTrue(loader.loadScenarios(emptyFile).isEmpty());

        Path emptyDir = tempDir.resolve("empty-dir");
        Files.createDirectories(emptyDir);
        assertTrue(loader.loadScenarios(emptyDir).isEmpty());
    }

    private void assertInvalidScenario(String yaml) throws IOException {
        Path file = tempDir.resolve("invalid-" + System.nanoTime() + ".yaml");
        Files.writeString(file, yaml);
        assertThrows(KafkagenException.class, () -> loader.loadScenarios(file), "Expected failure for:\n" + yaml);
    }
}
