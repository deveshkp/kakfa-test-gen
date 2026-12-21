package io.kafkagen.service;

import io.kafkagen.model.LoadedScenario;

import java.nio.file.Path;
import java.util.List;

/**
 * Loads single- or multi-document YAML scenario definitions from a file or directory.
 */
public interface ScenarioLoader {

    /**
     * Loads scenarios from a YAML file or recursively/lexicographically from a directory.
     */
    List<LoadedScenario> loadScenarios(Path fileOrDir);

    /**
     * Resolves a relative asset path (dataset, template, or Avro schema) against the
     * scenario source file's parent directory, falling back to the current working directory.
     */
    Path resolveRelativePath(LoadedScenario scenario, String relativePath);
}
