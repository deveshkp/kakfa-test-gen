package io.kafkagen.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Single Kafka record entry in a JSON/YAML dataset file or export result.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public record DatasetRecord(
        String topic,
        @JsonInclude(JsonInclude.Include.ALWAYS) JsonNode key,
        @JsonInclude(JsonInclude.Include.ALWAYS) JsonNode value,
        @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, String> headers,
        Long timestamp,
        Integer partition,
        Integer keySubjectVersion,
        Integer valueSubjectVersion
) {
    public DatasetRecord {
        headers = (headers == null || headers.isEmpty())
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    /**
     * Returns a copy of this record with the supplied topic if this record's topic is blank.
     */
    public DatasetRecord withDefaultTopic(String defaultTopic) {
        if (topic != null && !topic.isBlank()) {
            return this;
        }
        return new DatasetRecord(
                defaultTopic, key, value, headers, timestamp, partition, keySubjectVersion, valueSubjectVersion);
    }
}
