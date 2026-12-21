package io.kafkagen.data;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLParser;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.LoadedScenario;
import io.kafkagen.model.Scenario;
import io.kafkagen.service.ScenarioLoader;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Default {@link ScenarioLoader} parsing single- or multi-document YAML files and directories
 * in deterministic lexicographic order.
 */
public class DefaultScenarioLoader implements ScenarioLoader {

    private final YAMLFactory yamlFactory;
    private final ObjectMapper yamlMapper;

    public DefaultScenarioLoader() {
        this.yamlFactory = new YAMLFactory();
        this.yamlMapper = new YAMLMapper(yamlFactory);
    }

    @Override
    public List<LoadedScenario> loadScenarios(Path fileOrDir) {
        if (fileOrDir == null) {
            throw new KafkagenException("Scenario path must not be null.");
        }
        if (!Files.exists(fileOrDir)) {
            throw new KafkagenException("Scenario path not found: " + fileOrDir);
        }

        if (Files.isDirectory(fileOrDir)) {
            return loadDirectory(fileOrDir);
        }
        return loadFile(fileOrDir);
    }

    @Override
    public Path resolveRelativePath(LoadedScenario scenario, String relativePath) {
        Objects.requireNonNull(scenario, "scenario must not be null");
        if (relativePath == null || relativePath.isBlank()) {
            throw new KafkagenException("Scenario asset path must not be empty.");
        }

        String normalized = normalizeSeparators(relativePath.trim());
        Path candidate = Path.of(normalized);
        if (candidate.isAbsolute()) {
            return candidate.normalize();
        }

        Path parent = scenario.sourceFile().getParent();
        if (parent != null && Files.isDirectory(parent)) {
            return parent.resolve(candidate).normalize();
        }
        return Path.of("").toAbsolutePath().resolve(candidate).normalize();
    }

    private List<LoadedScenario> loadDirectory(Path dir) {
        List<Path> yamlFiles;
        try (Stream<Path> stream = Files.walk(dir)) {
            yamlFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(path -> !isHiddenRelativeTo(dir, path))
                    .filter(DefaultScenarioLoader::isYamlFile)
                    .sorted(Comparator.comparing(path -> sortableKey(dir, path)))
                    .toList();
        } catch (IOException e) {
            throw new KafkagenException("Failed to scan scenario directory '" + dir + "': " + e.getMessage(), e);
        }

        List<LoadedScenario> result = new ArrayList<>();
        for (Path yamlFile : yamlFiles) {
            result.addAll(loadFile(yamlFile));
        }
        return result;
    }

    private List<LoadedScenario> loadFile(Path file) {
        final String content;
        try {
            content = Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new KafkagenException("Failed to read scenario file '" + file + "': " + e.getMessage(), e);
        }

        Path normalizedFile = file.toAbsolutePath().normalize();
        if (content.isBlank()) {
            return List.of();
        }

        List<LoadedScenario> loaded = new ArrayList<>();
        int docIndex = 0;

        try (YAMLParser parser = yamlFactory.createParser(content);
             MappingIterator<JsonNode> iterator = yamlMapper.readerFor(JsonNode.class).readValues(parser)) {
            while (iterator.hasNext()) {
                JsonNode node = iterator.next();
                docIndex++;
                if (node == null || node.isNull() || node.isMissingNode()) {
                    continue;
                }
                Scenario scenario = yamlMapper.treeToValue(node, Scenario.class);
                validateScenario(scenario, file + " (document #" + docIndex + ")");
                loaded.add(new LoadedScenario(normalizedFile, scenario));
            }
        } catch (IOException e) {
            throw new KafkagenException(
                    "Failed to parse scenario YAML file '" + file + "' (document #" + (docIndex + 1) + "): "
                            + e.getMessage(),
                    e
            );
        }

        return loaded;
    }

    private static void validateScenario(Scenario scenario, String location) {
        if (scenario == null || scenario.spec() == null) {
            throw new KafkagenException("Invalid scenario in " + location + ": missing required 'spec' section.");
        }

        Scenario.ScenarioSpec spec = scenario.spec();
        boolean hasDataset = isNonBlank(spec.datasetFile());
        boolean hasTemplate = isNonBlank(spec.templateFile());
        boolean hasAvro = isNonBlank(spec.avroFile());

        List<String> modes = new ArrayList<>(3);
        if (hasDataset) {
            modes.add("datasetFile");
        }
        if (hasTemplate) {
            modes.add("templateFile");
        }
        if (hasAvro) {
            modes.add("avroFile");
        }

        if (modes.isEmpty()) {
            throw new KafkagenException(
                    "Invalid scenario in " + location
                            + ": must specify exactly one of 'datasetFile', 'templateFile', or 'avroFile'."
            );
        }
        if (modes.size() > 1) {
            throw new KafkagenException(
                    "Invalid scenario in " + location
                            + ": 'datasetFile', 'templateFile', and 'avroFile' are mutually exclusive; found: "
                            + String.join(", ", modes) + "."
            );
        }

        if (!hasDataset && !isNonBlank(spec.topic())) {
            throw new KafkagenException(
                    "Invalid scenario in " + location + ": 'spec.topic' is required when using '" + modes.get(0) + "'."
            );
        }

        if (hasAvro && (spec.iterations() == null || spec.iterations() <= 0)) {
            throw new KafkagenException(
                    "Invalid scenario in " + location
                            + ": 'spec.iterations' must be a positive integer when 'avroFile' is specified."
            );
        }

        if (spec.maxInterval() != null && spec.maxInterval() < 0) {
            throw new KafkagenException(
                    "Invalid scenario in " + location + ": 'spec.maxInterval' must be non-negative."
            );
        }
    }

    private static boolean isNonBlank(String value) {
        return value != null && !value.isBlank();
    }

    private static boolean isYamlFile(Path path) {
        String name = path.getFileName() == null ? "" : path.getFileName().toString().toLowerCase(Locale.ROOT);
        return name.endsWith(".yaml") || name.endsWith(".yml");
    }

    private static boolean isHiddenRelativeTo(Path root, Path path) {
        Path relative = root.relativize(path);
        for (Path segment : relative) {
            if (segment.toString().startsWith(".")) {
                return true;
            }
        }
        return false;
    }

    private static String sortableKey(Path root, Path path) {
        return root.relativize(path).toString().replace('\\', '/');
    }

    private static String normalizeSeparators(String path) {
        return File.separatorChar == '/' ? path.replace('\\', '/') : path;
    }
}
