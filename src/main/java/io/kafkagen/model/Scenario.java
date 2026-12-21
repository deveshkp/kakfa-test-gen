package io.kafkagen.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kubernetes-style YAML scenario definition consumed by {@code kafkagen play}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Scenario(
        String apiVersion,
        ScenarioMetadata metadata,
        ScenarioSpec spec
) {
    /**
     * Scenario metadata block.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ScenarioMetadata(String description) {
    }

    /**
     * Scenario execution specification. Exactly one of {@code datasetFile},
     * {@code templateFile}, or {@code avroFile} is typically configured.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ScenarioSpec(
            String topic,
            Long maxInterval,
            String datasetFile,
            String templateFile,
            @JsonInclude(JsonInclude.Include.NON_EMPTY)
            Map<String, Map<String, Object>> variables,
            String avroFile,
            Integer iterations
    ) {
        public ScenarioSpec {
            if (variables == null || variables.isEmpty()) {
                variables = Map.of();
            } else {
                Map<String, Map<String, Object>> outer = new LinkedHashMap<>();
                for (Map.Entry<String, Map<String, Object>> entry : variables.entrySet()) {
                    Map<String, Object> inner = entry.getValue() == null
                            ? Map.of()
                            : Collections.unmodifiableMap(new LinkedHashMap<>(entry.getValue()));
                    outer.put(entry.getKey(), inner);
                }
                variables = Collections.unmodifiableMap(outer);
            }
        }
    }
}
