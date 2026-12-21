package io.kafkagen.service;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.OffsetSpec;

import java.util.List;

/**
 * Exports Kafka topic records selected by partition/offset specs into {@link DatasetRecord} form.
 */
public interface DatasetExportService {

    List<DatasetRecord> exportDataset(
            KafkagenContext context,
            String topic,
            List<OffsetSpec> offsets,
            String keyFilter,
            boolean compact,
            boolean pretty,
            boolean plain,
            boolean verbose
    );
}
