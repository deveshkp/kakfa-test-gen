package io.kafkagen.model;

import java.nio.file.Path;
import java.util.Objects;

/**
 * A parsed {@link Scenario} paired with the source file it was loaded from,
 * used to resolve relative paths against the scenario file's parent directory.
 */
public record LoadedScenario(Path sourceFile, Scenario scenario) {
    public LoadedScenario {
        Objects.requireNonNull(sourceFile, "sourceFile must not be null");
        Objects.requireNonNull(scenario, "scenario must not be null");
    }
}
