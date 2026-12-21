package io.kafkagen.kafka;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.OffsetSpec;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.SchemaService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DefaultDatasetExportServiceTest {

    private static final KafkagenContext PLAIN_CTX =
            new KafkagenContext("localhost:9092", null, null, null, Map.of(), null, Map.of(), null);

    private static ConsumerRecord<byte[], byte[]> rec(
            String topic, int partition, long offset, long ts, String key, String value
    ) {
        RecordHeaders headers = new RecordHeaders();
        headers.add(new RecordHeader("src", "export-test".getBytes(StandardCharsets.UTF_8)));
        return new ConsumerRecord<>(
                topic, partition, offset, ts, TimestampType.CREATE_TIME, -1, -1,
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value == null ? null : value.getBytes(StandardCharsets.UTF_8),
                headers, Optional.empty());
    }

    private static SchemaService plainSchemaService() {
        SchemaService schemaService = mock(SchemaService.class);
        when(schemaService.resolveKeyFormat(any(), any(), any(), any(Boolean.class)))
                .thenReturn(SchemaFormat.PLAIN_JSON);
        when(schemaService.resolveValueFormat(any(), any(), any(), any(Boolean.class)))
                .thenReturn(SchemaFormat.PLAIN_JSON);
        return schemaService;
    }

    @Test
    @SuppressWarnings("unchecked")
    void exportsAllOffsetSpecModes() {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        TopicPartition p0 = new TopicPartition("t", 0);
        TopicPartition p1 = new TopicPartition("t", 1);
        TopicPartition p2 = new TopicPartition("t", 2);
        TopicPartition p3 = new TopicPartition("t", 3);

        when(consumer.partitionsFor("t")).thenReturn(List.of(
                new PartitionInfo("t", 0, null, null, null),
                new PartitionInfo("t", 1, null, null, null),
                new PartitionInfo("t", 2, null, null, null),
                new PartitionInfo("t", 3, null, null, null)
        ));
        when(consumer.beginningOffsets(any())).thenReturn(Map.of(p0, 0L, p1, 0L, p2, 0L, p3, 0L));
        when(consumer.endOffsets(any())).thenReturn(Map.of(p0, 4L, p1, 4L, p2, 4L, p3, 2L));

        ConsumerRecords<byte[], byte[]> batch = new ConsumerRecords<>(Map.of(
                p0, List.of(
                        rec("t", 0, 1, 10L, "a", "{\"n\":1}"),
                        rec("t", 0, 2, 20L, "a", "{\"n\":2}")
                ),
                p1, List.of(
                        rec("t", 1, 0, 30L, "b", "{\"n\":10}"),
                        rec("t", 1, 1, 40L, "b", "{\"n\":11}"),
                        rec("t", 1, 2, 50L, "b", "{\"n\":12}")
                ),
                p2, List.of(rec("t", 2, 3, 60L, "c", "{\"n\":20}")),
                p3, List.of(
                        rec("t", 3, 0, 70L, "d", "{\"n\":30}"),
                        rec("t", 3, 1, 80L, "d", "{\"n\":31}")
                )
        ));
        when(consumer.poll(any(Duration.class))).thenReturn(batch);

        List<OffsetSpec> specs = List.of(
                OffsetSpec.parse("0=1-2"),
                OffsetSpec.parse("1=0,2"),
                OffsetSpec.parse("2=3"),
                OffsetSpec.parse("3")
        );

        DefaultDatasetExportService service = new DefaultDatasetExportService(
                plainSchemaService(), mock(AvroJsonSupport.class), cfg -> consumer);
        List<DatasetRecord> exported = service.exportDataset(PLAIN_CTX, "t", specs, null, false, false, true, false);

        assertEquals(7, exported.size());
        verify(consumer).seek(p0, 1L);
        verify(consumer).seek(p1, 0L);
        verify(consumer).seek(p2, 3L);
        verify(consumer).seek(p3, 0L);
        assertEquals("export-test", exported.get(0).headers().get("src"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void appliesKeyFilterAndCompactDropsTombstones() {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        TopicPartition p0 = new TopicPartition("users", 0);
        when(consumer.partitionsFor("users")).thenReturn(List.of(new PartitionInfo("users", 0, null, null, null)));
        when(consumer.beginningOffsets(any())).thenReturn(Map.of(p0, 0L));
        when(consumer.endOffsets(any())).thenReturn(Map.of(p0, 4L));

        ConsumerRecords<byte[], byte[]> batch = new ConsumerRecords<>(Map.of(p0, List.of(
                rec("users", 0, 0, 1L, "k1", "{\"v\":1}"),
                rec("users", 0, 1, 2L, "k2", "{\"v\":2}"),
                rec("users", 0, 2, 3L, "k1", "{\"v\":3}"),
                rec("users", 0, 3, 4L, "k2", null)
        )));
        when(consumer.poll(any(Duration.class))).thenReturn(batch);

        DefaultDatasetExportService service = new DefaultDatasetExportService(
                plainSchemaService(), mock(AvroJsonSupport.class), cfg -> consumer);

        List<DatasetRecord> compacted = service.exportDataset(
                PLAIN_CTX, "users", List.of(), null, true, false, true, false);
        assertEquals(1, compacted.size());
        assertEquals("k1", compacted.get(0).key().textValue());
        assertEquals(3, compacted.get(0).value().get("v").intValue());

        List<DatasetRecord> filtered = service.exportDataset(
                PLAIN_CTX, "users", List.of(), "k2", false, false, true, false);
        assertEquals(2, filtered.size());
        assertNull(filtered.get(1).value());
    }

    @Test
    @SuppressWarnings("unchecked")
    void rejectsUnknownPartitionWithExitCode2() {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        when(consumer.partitionsFor("t")).thenReturn(List.of(new PartitionInfo("t", 0, null, null, null)));
        DefaultDatasetExportService service = new DefaultDatasetExportService(
                plainSchemaService(), mock(AvroJsonSupport.class), cfg -> consumer);

        KafkagenException ex = assertThrows(
                KafkagenException.class,
                () -> service.exportDataset(PLAIN_CTX, "t", List.of(OffsetSpec.all(5)), null, false, false, true, false));
        assertEquals(2, ex.getExitCode());
    }
}
