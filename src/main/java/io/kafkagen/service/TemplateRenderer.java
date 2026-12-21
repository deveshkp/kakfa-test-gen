package io.kafkagen.service;

import io.kafkagen.model.DatasetRecord;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * Renders JSON or YAML record templates containing {@code ${variableName}} placeholders.
 */
public interface TemplateRenderer {

    /**
     * Renders {@code templateFile} once per entry in {@code variables}, applying {@code defaultTopic}
     * when a rendered record does not declare its own {@code topic}.
     */
    List<DatasetRecord> render(
            Path templateFile,
            Map<String, Map<String, Object>> variables,
            String defaultTopic
    );
}
