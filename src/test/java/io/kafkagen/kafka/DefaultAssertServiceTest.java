package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import io.kafkagen.model.AssertionResult;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.SchemaService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DefaultAssertServiceTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final KafkagenContext PLAIN_CTX =
            new KafkagenContext("localhost:9092", null, null, null, Map.of(), null, Map.of(), null);

    private static JsonNode json(String raw) {
        try {
            return MAPPER.readTree(raw);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static ConsumerRecord<byte[], byte[]> consumerRecord(
            String topic, int partition, long offset, long timestamp,
            String key, String value, Map<String, String> headers
    ) {
        RecordHeaders rh = new RecordHeaders();
        headers.forEach((k, v) -> rh.add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8))));
        return new ConsumerRecord<>(
                topic, partition, offset, timestamp, TimestampType.CREATE_TIME,
                -1, -1,
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value == null ? null : value.getBytes(StandardCharsets.UTF_8),
                rh, Optional.empty());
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
    void passesLazyMatchAndRespectsTimestampFilter() {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        TopicPartition tp = new TopicPartition("orders", 0);
        ConsumerRecords<byte[], byte[]> batch = new ConsumerRecords<>(Map.of(tp, List.of(
                consumerRecord("orders", 0, 0, 100L, "k1", "{\"status\":\"OLD\"}", Map.of()),
                consumerRecord("orders", 0, 1, 500L, "k1", "{\"status\":\"NEW\",\"extra\":123}",
                        Map.of("h1", "v1", "h2", "v2"))
        )));
        when(consumer.poll(any(Duration.class))).thenReturn(batch);

        DefaultAssertService service = new DefaultAssertService(
                plainSchemaService(), mock(AvroJsonSupport.class), cfg -> consumer);
        DatasetRecord expected = new DatasetRecord(
                null, json("\"k1\""), json("{\"status\":\"NEW\"}"), Map.of("h1", "v1"),
                null, null, null, null);

        AssertionResult result = service.assertDataset(PLAIN_CTX, List.of(expected), "orders", false, 200L, 1000L, false);
        assertTrue(result.passed());
        assertEquals(1, result.matchedCount());
        assertEquals(1, result.expectedCount());
    }

    @Test
    @SuppressWarnings("unchecked")
    void failsStrictMatchWithClosestMismatchDiff() {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        TopicPartition tp = new TopicPartition("orders", 0);
        ConsumerRecords<byte[], byte[]> batch = new ConsumerRecords<>(Map.of(tp, List.of(
                consumerRecord("orders", 0, 0, 500L, "k1", "{\"status\":\"NEW\",\"extra\":123}", Map.of())
        )));
        when(consumer.poll(any(Duration.class))).thenReturn(batch, ConsumerRecords.empty());

        DefaultAssertService service = new DefaultAssertService(
                plainSchemaService(), mock(AvroJsonSupport.class), cfg -> consumer);
        DatasetRecord expected = new DatasetRecord(
                "orders", json("\"k1\""), json("{\"status\":\"NEW\"}"), Map.of(), null, null, null, null);

        AssertionResult result = service.assertDataset(PLAIN_CTX, List.of(expected), null, true, null, 200L, false);
        assertFalse(result.passed());
        assertEquals(0, result.matchedCount());
        assertEquals(1, result.unmatchedDescriptions().size());
        assertTrue(result.unmatchedDescriptions().get(0).contains("value.extra"),
                result.unmatchedDescriptions().get(0));
    }

    @Test
    @SuppressWarnings("unchecked")
    void matchesTombstoneRecord() {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        TopicPartition tp = new TopicPartition("users", 0);
        ConsumerRecords<byte[], byte[]> batch = new ConsumerRecords<>(Map.of(tp, List.of(
                consumerRecord("users", 0, 0, 100L, "u1", null, Map.of())
        )));
        when(consumer.poll(any(Duration.class))).thenReturn(batch);

        DefaultAssertService service = new DefaultAssertService(
                plainSchemaService(), mock(AvroJsonSupport.class), cfg -> consumer);
        DatasetRecord expected = new DatasetRecord(
                "users", json("\"u1\""), NullNode.instance, Map.of(), null, null, null, null);

        AssertionResult result = service.assertDataset(PLAIN_CTX, List.of(expected), null, true, null, 500L, false);
        assertTrue(result.passed());
    }

    @Test
    @SuppressWarnings("unchecked")
    void failsOnTimeoutWhenNoRecordsArrive() {
        Consumer<byte[], byte[]> consumer = mock(Consumer.class);
        when(consumer.poll(any(Duration.class))).thenReturn(ConsumerRecords.empty());

        DefaultAssertService service = new DefaultAssertService(
                plainSchemaService(), mock(AvroJsonSupport.class), cfg -> consumer);
        DatasetRecord expected = new DatasetRecord(
                "empty-topic", json("\"k1\""), json("{\"x\":1}"), Map.of(), null, null, null, null);

        AssertionResult result = service.assertDataset(PLAIN_CTX, List.of(expected), null, false, null, 150L, false);
        assertFalse(result.passed());
        assertEquals(0, result.matchedCount());
        assertTrue(result.unmatchedDescriptions().get(0).contains("timeout"));
    }
}
