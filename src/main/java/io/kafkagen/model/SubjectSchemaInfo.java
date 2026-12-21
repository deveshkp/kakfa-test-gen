package io.kafkagen.model;

import java.util.Objects;

/**
 * Metadata and raw definition for a Schema Registry subject version.
 */
public record SubjectSchemaInfo(
        String subject,
        int version,
        int id,
        SchemaFormat format,
        String rawSchema,
        String schemaType
) {
    public SubjectSchemaInfo {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(format, "format must not be null");
    }
}
