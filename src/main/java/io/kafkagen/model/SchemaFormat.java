package io.kafkagen.model;

/**
 * Serialization format resolved for a Kafka record key or value.
 */
public enum SchemaFormat {
    AVRO,
    JSON_SCHEMA,
    PLAIN_JSON,
    STRING
}
