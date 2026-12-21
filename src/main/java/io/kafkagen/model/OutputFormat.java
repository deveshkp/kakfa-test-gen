package io.kafkagen.model;

import java.util.Locale;

/**
 * Output serialization format for generated samples and exported datasets.
 */
public enum OutputFormat {
    JSON("json"),
    YAML("yaml");

    private final String value;

    OutputFormat(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Parses a format string case-insensitively (accepts {@code json}, {@code yaml}, {@code yml}).
     */
    public static OutputFormat fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new KafkagenException(2, "Output format must not be empty. Expected 'json' or 'yaml'.");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "json" -> JSON;
            case "yaml", "yml" -> YAML;
            default -> throw new KafkagenException(
                    2, "Unsupported output format '" + value + "'. Expected 'json' or 'yaml'.");
        };
    }
}
