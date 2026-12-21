package io.kafkagen.service;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.OutputFormat;

import java.nio.file.Path;
import java.util.List;

/**
 * Reads and serializes JSON/YAML dataset files.
 */
public interface DatasetIO {

    List<DatasetRecord> readDataset(Path file);

    String writeDataset(List<DatasetRecord> records, OutputFormat format, boolean pretty);

    void writeDatasetToFile(List<DatasetRecord> records, Path outputFile, OutputFormat format, boolean pretty);
}
