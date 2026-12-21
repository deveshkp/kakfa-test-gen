package io.kafkagen.service;

import org.apache.avro.Schema;

import java.util.List;

/**
 * Generates randomized Avro datum instances (e.g. {@code GenericRecord}) from an Avro schema.
 */
public interface AvroRandomSupport {

    List<Object> generateRandom(Schema schema, int iterations, String topic);
}
