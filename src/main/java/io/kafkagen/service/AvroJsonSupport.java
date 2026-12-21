package io.kafkagen.service;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.avro.Schema;

import java.nio.file.Path;

/**
 * Converts between Jackson {@link JsonNode} values and Apache Avro objects, and parses Avro schemas.
 */
public interface AvroJsonSupport {

    Object jsonToAvro(JsonNode json, Schema schema);

    JsonNode avroToJson(Object avroValue, Schema schema, boolean pretty);

    Schema parseAvroSchema(Path schemaFile);

    Schema parseAvroSchemaString(String schemaJson);
}
