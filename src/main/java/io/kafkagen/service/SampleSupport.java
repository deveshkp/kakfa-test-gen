package io.kafkagen.service;

import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.OutputFormat;

/**
 * Builds sample JSON or YAML dataset skeletons from a topic's registered schemas.
 */
public interface SampleSupport {

    String generateSample(
            KafkagenContext context,
            String topic,
            OutputFormat format,
            boolean doc,
            boolean pretty,
            boolean plain
    );
}
