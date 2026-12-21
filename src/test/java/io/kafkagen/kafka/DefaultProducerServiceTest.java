package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.kafkagen.avro.DefaultAvroJsonSupport;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.SchemaService;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DefaultProducerServiceTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String USER_AVSC = """
            {
              "type": "record",
              "name": "User",
              "namespace": "io.kafkagen.test",
              "fields": [
                {"name": "id", "type": "int"},
                {"name": "name", "type": "string"}
              ]
            }
            """;

    private static JsonNode json(String raw) {
        try {
            return MAPPER.readTree(raw);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static RecordMetadata metadata(String topic, int partition, long offset) {
        return new RecordMetadata(new TopicPartition(topic, partition), offset, 0, 0L, 0, 0);
    }

    @Test
    @SuppressWarnings("unchecked")
    void producesPlainJsonTombstonesHeadersPartitionAndTimestamp() {
        SchemaService schemaService = mock(SchemaService.class);
        AvroJsonSupport avroJson = mock(AvroJsonSupport.class);
        Producer<byte[], byte[]> producer = mock(Producer.class);

        when(schemaService.resolveKeyFormat(any(), any(), any(), any(Boolean.class)))
                .thenReturn(SchemaFormat.PLAIN_JSON);
        when(schemaService.resolveValueFormat(any(), any(), any(), any(Boolean.class)))
                .thenReturn(SchemaFormat.PLAIN_JSON);
        when(producer.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            ProducerRecord<byte[], byte[]> rec = inv.getArgument(0);
            return CompletableFuture.completedFuture(metadata(rec.topic(), rec.partition() == null ? 0 : rec.partition(), 1L));
        });

        KafkagenContext ctx = new KafkagenContext("localhost:9092", null, null, null, Map.of(), null, Map.of(), null);
        DefaultProducerService service = new DefaultProducerService(schemaService, avroJson, cfg -> producer);

        List<DatasetRecord> records = List.of(
                new DatasetRecord(null, json("\"k1\""), json("{\"hello\":\"world\"}"),
                        Map.of("h1", "v1"), 1700000000000L, 2, null, null),
                new DatasetRecord("override-topic", json("\"k2\""), NullNode.instance,
                        Map.of(), null, null, null, null)
        );

        service.produce(ctx, records, "default-topic", null, null, true, 0L, false);

        ArgumentCaptor<ProducerRecord<byte[], byte[]>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer, times(2)).send(captor.capture());
        verify(producer).flush();

        List<ProducerRecord<byte[], byte[]>> sent = captor.getAllValues();
        ProducerRecord<byte[], byte[]> first = sent.get(0);
        assertEquals("default-topic", first.topic());
        assertEquals(2, first.partition());
        assertEquals(1700000000000L, first.timestamp());
        assertEquals("k1", new String(first.key(), StandardCharsets.UTF_8));
        assertEquals("{\"hello\":\"world\"}", new String(first.value(), StandardCharsets.UTF_8));
        assertEquals("v1", new String(first.headers().lastHeader("h1").value(), StandardCharsets.UTF_8));

        ProducerRecord<byte[], byte[]> second = sent.get(1);
        assertEquals("override-topic", second.topic());
        assertEquals("k2", new String(second.key(), StandardCharsets.UTF_8));
        assertNull(second.value());
    }

    @Test
    @SuppressWarnings("unchecked")
    void producesAvroRecordsUsingSchemaRegistryClient() throws Exception {
        SchemaRegistryClient registryClient = new MockSchemaRegistryClient();
        Schema schema = new Schema.Parser().parse(USER_AVSC);
        int schemaId = registryClient.register("users-value", new AvroSchema(schema));

        SchemaService schemaService = mock(SchemaService.class);
        when(schemaService.resolveKeyFormat(any(), any(), any(), any(Boolean.class)))
                .thenReturn(SchemaFormat.PLAIN_JSON);
        when(schemaService.resolveValueFormat(any(), any(), any(), any(Boolean.class)))
                .thenReturn(SchemaFormat.AVRO);
        when(schemaService.getLatestOrVersionSchema(any(), any(), any(Boolean.class), any()))
                .thenReturn(Optional.of(new SubjectSchemaInfo(
                        "users-value", 1, schemaId, SchemaFormat.AVRO, USER_AVSC, "AVRO")));

        Producer<byte[], byte[]> producer = mock(Producer.class);
        when(producer.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(metadata("users", 0, 5L)));

        KafkagenContext ctx = new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), "http://mock-sr:8081", Map.of(), null);
        DefaultProducerService service = new DefaultProducerService(
                schemaService,
                new DefaultAvroJsonSupport(),
                cfg -> producer,
                c -> registryClient
        );

        DatasetRecord rec = new DatasetRecord(
                "users", json("\"u1\""), json("{\"id\":7,\"name\":\"Grace\"}"), Map.of(), null, null, null, 1);
        service.produce(ctx, List.of(rec), null, null, null, false, 0L, false);

        ArgumentCaptor<ProducerRecord<byte[], byte[]>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(captor.capture());
        byte[] valueBytes = captor.getValue().value();
        assertNotNull(valueBytes);
        assertTrue(valueBytes.length > 5);
        assertEquals(0x0, valueBytes[0]); // Confluent magic byte
    }

    @Test
    @SuppressWarnings("unchecked")
    void produceAvroRecordsAutoRegistersAndSendsNullKey() {
        SchemaRegistryClient registryClient = new MockSchemaRegistryClient();
        Schema schema = new Schema.Parser().parse(USER_AVSC);
        GenericRecord record = new GenericData.Record(schema);
        record.put("id", 99);
        record.put("name", "Linus");

        Producer<byte[], byte[]> producer = mock(Producer.class);
        when(producer.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(metadata("gen-users", 0, 0L)));

        KafkagenContext ctx = new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), "http://mock-sr:8081", Map.of(), null);
        DefaultProducerService service = new DefaultProducerService(
                mock(SchemaService.class),
                new DefaultAvroJsonSupport(),
                cfg -> producer,
                c -> registryClient
        );

        service.produceAvroRecords(ctx, "gen-users", schema, List.of(record), 0L, false);

        ArgumentCaptor<ProducerRecord<byte[], byte[]>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(captor.capture());
        assertEquals("gen-users", captor.getValue().topic());
        assertNull(captor.getValue().key());
        assertNotNull(captor.getValue().value());
        assertEquals(0x0, captor.getValue().value()[0]);
    }

    @Test
    @SuppressWarnings("unchecked")
    void missingTopicThrowsExitCode2() {
        KafkagenContext ctx = new KafkagenContext("localhost:9092", null, null, null, Map.of(), null, Map.of(), null);
        DefaultProducerService service = new DefaultProducerService(
                mock(SchemaService.class), mock(AvroJsonSupport.class), cfg -> mock(Producer.class));
        DatasetRecord rec = new DatasetRecord(null, json("\"k\""), json("\"v\""), Map.of(), null, null, null, null);

        KafkagenException ex = assertThrows(
                KafkagenException.class,
                () -> service.produce(ctx, List.of(rec), null, null, null, true, 0L, false));
        assertEquals(2, ex.getExitCode());
    }
}
