package io.kafkagen.service;

import io.kafkagen.model.AssertionResult;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;

import java.util.List;

/**
 * Consumes Kafka records and asserts them against expected dataset entries.
 */
public interface AssertService {

    AssertionResult assertDataset(
            KafkagenContext context,
            List<DatasetRecord> expectedRecords,
            String defaultTopic,
            boolean strict,
            Long startTimestamp,
            long timeoutMs,
            boolean verbose
    );
}
