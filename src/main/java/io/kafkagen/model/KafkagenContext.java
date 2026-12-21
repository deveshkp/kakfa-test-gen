package io.kafkagen.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Connection and Schema Registry configuration for a single named kafkagen context.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public record KafkagenContext(
        @JsonProperty("bootstrap-servers") String bootstrapServers,
        @JsonProperty("security-protocol") String securityProtocol,
        @JsonProperty("sasl-mechanism") String saslMechanism,
        @JsonProperty("sasl-jaas-config") String saslJaasConfig,
        @JsonProperty("kafka-properties")
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        Map<String, Object> kafkaProperties,
        @JsonProperty("registry-url") String registryUrl,
        @JsonProperty("registry-properties")
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        Map<String, Object> registryProperties,
        @JsonProperty("group-id-prefix") String groupIdPrefix
) {
    public KafkagenContext {
        kafkaProperties = immutableMap(kafkaProperties);
        registryProperties = immutableMap(registryProperties);
    }

    @JsonIgnore
    public boolean hasRegistry() {
        return registryUrl != null && !registryUrl.isBlank();
    }

    private static Map<String, Object> immutableMap(Map<String, Object> source) {
        if (source == null || source.isEmpty()) {
            return Map.of();
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }
}
