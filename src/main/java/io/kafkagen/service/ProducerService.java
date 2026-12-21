package io.kafkagen.service;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import org.apache.avro.Schema;

import java.util.List;

/**
 * Produces dataset records or generated Avro records to Kafka topics.
 */
public interface ProducerService {

    void produce(
            KafkagenContext context,
            List<DatasetRecord> records,
            String defaultTopic,
            Integer keyVersion,
            Integer valueVersion,
            boolean plain,
            long maxIntervalMs,
            boolean verbose
    );

    void produceAvroRecords(
            KafkagenContext context,
            String topic,
            Schema schema,
            List<Object> records,
            long maxIntervalMs,
            boolean verbose
    );
}
