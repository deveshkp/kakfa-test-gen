package io.kafkagen.data;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.OutputFormat;
import io.kafkagen.service.DatasetIO;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Default Jackson-based {@link DatasetIO} supporting JSON and YAML arrays of {@link DatasetRecord}
 * while preserving {@code key: null} and {@code value: null} tombstones.
 */
public class DefaultDatasetIO implements DatasetIO {

    private final ObjectMapper jsonMapper;
    private final ObjectMapper yamlMapper;
    private final JavaType recordListType;

    public DefaultDatasetIO() {
        this.jsonMapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .serializationInclusion(JsonInclude.Include.NON_NULL)
                .build();

        this.yamlMapper = YAMLMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER)
                .enable(YAMLGenerator.Feature.MINIMIZE_QUOTES)
                .serializationInclusion(JsonInclude.Include.NON_NULL)
                .build();

        this.recordListType = jsonMapper.getTypeFactory()
                .constructCollectionType(List.class, DatasetRecord.class);
    }

    @Override
    public List<DatasetRecord> readDataset(Path file) {
        if (file == null) {
            throw new KafkagenException("Dataset file path must not be null.");
        }
        if (!Files.exists(file) || !Files.isRegularFile(file)) {
            throw new KafkagenException("Dataset file not found: " + file);
        }

        final String content;
        try {
            content = Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new KafkagenException("Failed to read dataset file '" + file + "': " + e.getMessage(), e);
        }

        if (content.isBlank()) {
            throw new KafkagenException("Dataset file is empty: " + file);
        }

        OutputFormat format = detectFormat(file, content);
        ObjectMapper mapper = format == OutputFormat.YAML ? yamlMapper : jsonMapper;

        try {
            List<DatasetRecord> records = mapper.readValue(content, recordListType);
            if (records == null) {
                throw new KafkagenException("Dataset file '" + file + "' did not contain a record array.");
            }
            for (int i = 0; i < records.size(); i++) {
                if (records.get(i) == null) {
                    throw new KafkagenException(
                            "Dataset file '" + file + "' contains a null record entry at index " + i + "."
                    );
                }
            }
            return records;
        } catch (IOException e) {
            throw new KafkagenException(
                    "Failed to parse " + format.getValue().toUpperCase(Locale.ROOT)
                            + " dataset file '" + file + "': " + e.getMessage(),
                    e
            );
        }
    }

    @Override
    public String writeDataset(List<DatasetRecord> records, OutputFormat format, boolean pretty) {
        Objects.requireNonNull(format, "format must not be null");
        List<DatasetRecord> safeRecords = records == null ? List.of() : records;
        try {
            if (format == OutputFormat.YAML) {
                return yamlMapper.writeValueAsString(safeRecords);
            }
            if (pretty) {
                return jsonMapper.writerWithDefaultPrettyPrinter().writeValueAsString(safeRecords);
            }
            return jsonMapper.writeValueAsString(safeRecords);
        } catch (IOException e) {
            throw new KafkagenException(
                    "Failed to serialize dataset as " + format.getValue().toUpperCase(Locale.ROOT) + ": " + e.getMessage(),
                    e
            );
        }
    }

    @Override
    public void writeDatasetToFile(List<DatasetRecord> records, Path outputFile, OutputFormat format, boolean pretty) {
        Objects.requireNonNull(outputFile, "outputFile must not be null");
        String content = writeDataset(records, format, pretty);
        try {
            Path parent = outputFile.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.writeString(outputFile, content, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new KafkagenException("Failed to write dataset file '" + outputFile + "': " + e.getMessage(), e);
        }
    }

    static OutputFormat detectFormat(Path file, String content) {
        String name = file.getFileName() == null ? "" : file.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".yaml") || name.endsWith(".yml")) {
            return OutputFormat.YAML;
        }
        if (name.endsWith(".json")) {
            return OutputFormat.JSON;
        }
        String trimmed = content.stripLeading();
        if (trimmed.startsWith("[") || trimmed.startsWith("{")) {
            return OutputFormat.JSON;
        }
        return OutputFormat.YAML;
    }
}
