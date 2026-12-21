package io.kafkagen.service;

import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;

import java.util.Optional;

/**
 * Queries Schema Registry and resolves key/value serialization formats.
 */
public interface SchemaService {

    boolean isRegistryConfigured(KafkagenContext context);

    SchemaFormat resolveKeyFormat(KafkagenContext context, String topic, Integer version, boolean plain);

    SchemaFormat resolveValueFormat(KafkagenContext context, String topic, Integer version, boolean plain);

    Optional<SubjectSchemaInfo> getSubjectSchema(KafkagenContext context, String subject, Integer version);

    Optional<SubjectSchemaInfo> getLatestOrVersionSchema(
            KafkagenContext context,
            String topic,
            boolean isKey,
            Integer version
    );
}
