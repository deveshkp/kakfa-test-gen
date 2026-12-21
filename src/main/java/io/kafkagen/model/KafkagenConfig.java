package io.kafkagen.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Optional;

/**
 * Root configuration model matching {@code ~/.kafkagen/config.yml}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public record KafkagenConfig(
        @JsonProperty("kafkagen") KafkagenRoot kafkagen
) {
    public KafkagenConfig(
            String truststoreLocation,
            Boolean insecureSsl,
            String currentContext,
            List<NamedContext> contexts
    ) {
        this(new KafkagenRoot(truststoreLocation, insecureSsl, currentContext, contexts));
    }

    @JsonIgnore
    public String truststoreLocation() {
        return kafkagen == null ? null : kafkagen.truststoreLocation();
    }

    @JsonIgnore
    public Boolean insecureSsl() {
        return kafkagen == null ? null : kafkagen.insecureSsl();
    }

    @JsonIgnore
    public boolean isInsecureSsl() {
        return kafkagen != null && kafkagen.isInsecureSsl();
    }

    @JsonIgnore
    public String currentContext() {
        return kafkagen == null ? null : kafkagen.currentContext();
    }

    @JsonIgnore
    public List<NamedContext> contexts() {
        return kafkagen == null ? List.of() : kafkagen.contexts();
    }

    @JsonIgnore
    public Optional<NamedContext> findContext(String name) {
        if (name == null || kafkagen == null) {
            return Optional.empty();
        }
        return kafkagen.contexts().stream()
                .filter(c -> name.equals(c.name()))
                .findFirst();
    }

    @JsonIgnore
    public KafkagenConfig withCurrentContext(String newCurrentContext) {
        KafkagenRoot root = kafkagen == null
                ? new KafkagenRoot(null, null, newCurrentContext, List.of())
                : new KafkagenRoot(
                        kafkagen.truststoreLocation(),
                        kafkagen.insecureSsl(),
                        newCurrentContext,
                        kafkagen.contexts()
                );
        return new KafkagenConfig(root);
    }

    /**
     * Body of the top-level {@code kafkagen:} YAML section.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record KafkagenRoot(
            @JsonProperty("truststore-location") String truststoreLocation,
            @JsonProperty("insecure-ssl") Boolean insecureSsl,
            @JsonProperty("current-context") String currentContext,
            @JsonProperty("contexts") List<NamedContext> contexts
    ) {
        public KafkagenRoot {
            contexts = contexts == null ? List.of() : List.copyOf(contexts);
        }

        @JsonIgnore
        public boolean isInsecureSsl() {
            return Boolean.TRUE.equals(insecureSsl);
        }
    }

    /**
     * Named entry inside {@code kafkagen.contexts}.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record NamedContext(
            @JsonProperty("name") String name,
            @JsonProperty("context") KafkagenContext context
    ) {
    }
}
