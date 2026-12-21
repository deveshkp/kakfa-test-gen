package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.kafkagen.avro.DefaultAvroJsonSupport;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import io.kafkagen.schema.DefaultSchemaService;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.ProducerService;
import io.kafkagen.service.SchemaService;
import org.apache.avro.Schema;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Headers;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

/**
 * Default {@link ProducerService} implementation supporting Avro, JSON Schema,
 * and plain JSON/String payloads within the same dataset using a byte-array producer.
 */
public class DefaultProducerService implements ProducerService {

    private final SchemaService schemaService;
    private final AvroJsonSupport avroJsonSupport;
    private final Function<Map<String, Object>, Producer<byte[], byte[]>> producerFactory;
    private final Function<KafkagenContext, SchemaRegistryClient> registryClientFactory;

    public DefaultProducerService() {
        this(new DefaultSchemaService(), new DefaultAvroJsonSupport());
    }

    public DefaultProducerService(SchemaService schemaService, AvroJsonSupport avroJsonSupport) {
        this(
                schemaService,
                avroJsonSupport,
                KafkaProducer::new,
                KafkaPropertyFactory::createSchemaRegistryClient
        );
    }

    public DefaultProducerService(
            SchemaService schemaService,
            AvroJsonSupport avroJsonSupport,
            Function<Map<String, Object>, Producer<byte[], byte[]>> producerFactory
    ) {
        this(
                schemaService,
                avroJsonSupport,
                producerFactory,
                KafkaPropertyFactory::createSchemaRegistryClient
        );
    }

    public DefaultProducerService(
            SchemaService schemaService,
            AvroJsonSupport avroJsonSupport,
            Function<Map<String, Object>, Producer<byte[], byte[]>> producerFactory,
            Function<KafkagenContext, SchemaRegistryClient> registryClientFactory
    ) {
        this.schemaService = Objects.requireNonNull(schemaService, "schemaService must not be null");
        this.avroJsonSupport = Objects.requireNonNull(avroJsonSupport, "avroJsonSupport must not be null");
        this.producerFactory = Objects.requireNonNull(producerFactory, "producerFactory must not be null");
        this.registryClientFactory = Objects.requireNonNull(
                registryClientFactory, "registryClientFactory must not be null");
    }

    @Override
    public void produce(
            KafkagenContext context,
            List<DatasetRecord> records,
            String defaultTopic,
            Integer keyVersion,
            Integer valueVersion,
            boolean plain,
            long maxIntervalMs,
            boolean verbose
    ) {
        if (context == null) {
            throw new KafkagenException(2, "Active Kafka context must not be null.");
        }
        if (records == null || records.isEmpty()) {
            if (verbose) {
                System.err.println("[verbose] No records to produce.");
            }
            return;
        }
        if (maxIntervalMs < 0) {
            throw new KafkagenException(2, "maxIntervalMs must be >= 0, got: " + maxIntervalMs);
        }

        List<DatasetRecord> resolvedRecords = resolveAndValidateTopics(records, defaultTopic);
        Properties props = KafkaPropertyFactory.buildProducerProperties(context, verbose);
        Map<String, Object> producerConfig = KafkaPropertyFactory.toMap(props);

        Map<CodecKey, ResolvedCodec> codecCache = new LinkedHashMap<>();
        List<AutoCloseable> closeables = new ArrayList<>();
        SchemaRegistryClient[] registryClientHolder = new SchemaRegistryClient[1];

        try (Producer<byte[], byte[]> producer = producerFactory.apply(producerConfig)) {
            for (int i = 0; i < resolvedRecords.size(); i++) {
                DatasetRecord record = resolvedRecords.get(i);
                Integer effectiveKeyVer = record.keySubjectVersion() != null
                        ? record.keySubjectVersion() : keyVersion;
                Integer effectiveValVer = record.valueSubjectVersion() != null
                        ? record.valueSubjectVersion() : valueVersion;

                Headers kafkaHeaders = RecordSerDeHelper.toKafkaHeaders(record.headers());

                byte[] keyBytes = null;
                if (record.key() != null && !record.key().isNull()) {
                    ResolvedCodec keyCodec = resolveCodec(
                            context, record.topic(), true, effectiveKeyVer, plain,
                            codecCache, registryClientHolder, closeables);
                    keyBytes = keyCodec.serialize(record.topic(), kafkaHeaders, record.key(), avroJsonSupport);
                }

                byte[] valueBytes = null;
                if (record.value() != null && !record.value().isNull()) {
                    ResolvedCodec valueCodec = resolveCodec(
                            context, record.topic(), false, effectiveValVer, plain,
                            codecCache, registryClientHolder, closeables);
                    valueBytes = valueCodec.serialize(record.topic(), kafkaHeaders, record.value(), avroJsonSupport);
                }

                ProducerRecord<byte[], byte[]> producerRecord = new ProducerRecord<>(
                        record.topic(),
                        record.partition(),
                        record.timestamp(),
                        keyBytes,
                        valueBytes,
                        kafkaHeaders
                );

                RecordMetadata metadata = sendAndAwait(producer, producerRecord, i);
                if (verbose) {
                    System.err.println("[verbose] Produced record #" + i
                            + " -> topic=" + metadata.topic()
                            + " partition=" + metadata.partition()
                            + " offset=" + metadata.offset()
                            + (valueBytes == null ? " (tombstone)" : ""));
                }

                if (maxIntervalMs > 0 && i < resolvedRecords.size() - 1) {
                    sleepRandom(maxIntervalMs);
                }
            }
            producer.flush();
        } finally {
            closeables.forEach(RecordSerDeHelper::closeSilently);
        }
    }

    @Override
    public void produceAvroRecords(
            KafkagenContext context,
            String topic,
            Schema schema,
            List<Object> records,
            long maxIntervalMs,
            boolean verbose
    ) {
        if (context == null) {
            throw new KafkagenException(2, "Active Kafka context must not be null.");
        }
        if (topic == null || topic.isBlank()) {
            throw new KafkagenException(2, "Target topic must be provided for Avro record production.");
        }
        if (schema == null) {
            throw new KafkagenException(2, "Avro schema must not be null.");
        }
        if (records == null || records.isEmpty()) {
            if (verbose) {
                System.err.println("[verbose] No Avro records to produce for topic '" + topic + "'.");
            }
            return;
        }
        if (maxIntervalMs < 0) {
            throw new KafkagenException(2, "maxIntervalMs must be >= 0, got: " + maxIntervalMs);
        }
        if (!context.hasRegistry()) {
            throw new KafkagenException(
                    "Schema Registry (registry-url) is required to produce generated Avro records.");
        }

        Properties props = KafkaPropertyFactory.buildProducerProperties(context, verbose);
        Map<String, Object> producerConfig = KafkaPropertyFactory.toMap(props);
        SchemaRegistryClient registryClient = registryClientFactory.apply(context);
        KafkaAvroSerializer serializer = RecordSerDeHelper.createAvroSerializer(
                registryClient, context, null, false, true);

        try (Producer<byte[], byte[]> producer = producerFactory.apply(producerConfig)) {
            for (int i = 0; i < records.size(); i++) {
                Object datum = records.get(i);
                byte[] valueBytes = datum == null ? null : serializer.serialize(topic, datum);
                ProducerRecord<byte[], byte[]> producerRecord = new ProducerRecord<>(topic, null, valueBytes);
                RecordMetadata metadata = sendAndAwait(producer, producerRecord, i);
                if (verbose) {
                    System.err.println("[verbose] Produced Avro record #" + i
                            + " -> topic=" + metadata.topic()
                            + " partition=" + metadata.partition()
                            + " offset=" + metadata.offset());
                }
                if (maxIntervalMs > 0 && i < records.size() - 1) {
                    sleepRandom(maxIntervalMs);
                }
            }
            producer.flush();
        } finally {
            RecordSerDeHelper.closeSilently(serializer);
        }
    }

    private List<DatasetRecord> resolveAndValidateTopics(List<DatasetRecord> records, String defaultTopic) {
        List<DatasetRecord> resolved = new ArrayList<>(records.size());
        for (int i = 0; i < records.size(); i++) {
            DatasetRecord record = records.get(i).withDefaultTopic(defaultTopic);
            if (record.topic() == null || record.topic().isBlank()) {
                throw new KafkagenException(
                        2,
                        "No topic specified for record #" + i
                                + ". Provide a <topic> argument or set 'topic' on each dataset record.");
            }
            resolved.add(record);
        }
        return resolved;
    }

    private ResolvedCodec resolveCodec(
            KafkagenContext context,
            String topic,
            boolean isKey,
            Integer version,
            boolean plain,
            Map<CodecKey, ResolvedCodec> cache,
            SchemaRegistryClient[] registryClientHolder,
            List<AutoCloseable> closeables
    ) {
        CodecKey cacheKey = new CodecKey(topic, isKey, version, plain);
        ResolvedCodec existing = cache.get(cacheKey);
        if (existing != null) {
            return existing;
        }

        SchemaFormat format = isKey
                ? schemaService.resolveKeyFormat(context, topic, version, plain)
                : schemaService.resolveValueFormat(context, topic, version, plain);

        ResolvedCodec codec;
        if (format == SchemaFormat.PLAIN_JSON || format == SchemaFormat.STRING) {
            codec = ResolvedCodec.plain();
        } else {
            SubjectSchemaInfo schemaInfo = schemaService.getLatestOrVersionSchema(context, topic, isKey, version)
                    .orElseThrow(() -> new KafkagenException(
                            "Schema format " + format + " resolved for topic '" + topic + "' ("
                                    + (isKey ? "key" : "value") + "), but schema metadata was not found."));
            if (registryClientHolder[0] == null) {
                registryClientHolder[0] = registryClientFactory.apply(context);
            }
            SchemaRegistryClient client = registryClientHolder[0];
            if (format == SchemaFormat.AVRO) {
                Schema avroSchema = avroJsonSupport.parseAvroSchemaString(schemaInfo.rawSchema());
                KafkaAvroSerializer serializer = RecordSerDeHelper.createAvroSerializer(
                        client, context, schemaInfo, isKey, false);
                closeables.add(serializer);
                codec = ResolvedCodec.avro(avroSchema, serializer);
            } else if (format == SchemaFormat.JSON_SCHEMA) {
                KafkaJsonSchemaSerializer<Object> serializer = RecordSerDeHelper.createJsonSchemaSerializer(
                        client, context, schemaInfo, isKey);
                closeables.add(serializer);
                codec = ResolvedCodec.jsonSchema(schemaInfo, serializer);
            } else {
                codec = ResolvedCodec.plain();
            }
        }

        cache.put(cacheKey, codec);
        return codec;
    }

    private RecordMetadata sendAndAwait(
            Producer<byte[], byte[]> producer,
            ProducerRecord<byte[], byte[]> producerRecord,
            int index
    ) {
        try {
            return producer.send(producerRecord).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkagenException(
                    "Interrupted while producing record #" + index + " to topic '" + producerRecord.topic() + "'.", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new KafkagenException(
                    "Failed to produce record #" + index + " to topic '" + producerRecord.topic()
                            + "': " + cause.getMessage(),
                    cause);
        } catch (RuntimeException e) {
            throw new KafkagenException(
                    "Failed to produce record #" + index + " to topic '" + producerRecord.topic()
                            + "': " + e.getMessage(),
                    e);
        }
    }

    private void sleepRandom(long maxIntervalMs) {
        long delay = ThreadLocalRandom.current().nextLong(maxIntervalMs + 1);
        if (delay <= 0) {
            return;
        }
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkagenException("Interrupted while waiting between produced records.", e);
        }
    }

    private record CodecKey(String topic, boolean isKey, Integer version, boolean plain) {
    }

    private static final class ResolvedCodec {
        private final SchemaFormat format;
        private final Schema avroSchema;
        private final KafkaAvroSerializer avroSerializer;
        private final SubjectSchemaInfo jsonSchemaInfo;
        private final KafkaJsonSchemaSerializer<Object> jsonSchemaSerializer;

        private ResolvedCodec(
                SchemaFormat format,
                Schema avroSchema,
                KafkaAvroSerializer avroSerializer,
                SubjectSchemaInfo jsonSchemaInfo,
                KafkaJsonSchemaSerializer<Object> jsonSchemaSerializer
        ) {
            this.format = format;
            this.avroSchema = avroSchema;
            this.avroSerializer = avroSerializer;
            this.jsonSchemaInfo = jsonSchemaInfo;
            this.jsonSchemaSerializer = jsonSchemaSerializer;
        }

        static ResolvedCodec plain() {
            return new ResolvedCodec(SchemaFormat.PLAIN_JSON, null, null, null, null);
        }

        static ResolvedCodec avro(Schema schema, KafkaAvroSerializer serializer) {
            return new ResolvedCodec(SchemaFormat.AVRO, schema, serializer, null, null);
        }

        static ResolvedCodec jsonSchema(
                SubjectSchemaInfo schemaInfo,
                KafkaJsonSchemaSerializer<Object> serializer
        ) {
            return new ResolvedCodec(SchemaFormat.JSON_SCHEMA, null, null, schemaInfo, serializer);
        }

        byte[] serialize(String topic, Headers headers, JsonNode node, AvroJsonSupport avroJsonSupport) {
            if (node == null || node.isNull()) {
                return null;
            }
            return switch (format) {
                case AVRO -> {
                    Object avroDatum = avroJsonSupport.jsonToAvro(node, avroSchema);
                    yield avroSerializer.serialize(topic, headers, avroDatum);
                }
                case JSON_SCHEMA -> {
                    Object envelope = RecordSerDeHelper.envelopeJsonSchema(jsonSchemaInfo, node);
                    yield jsonSchemaSerializer.serialize(topic, headers, envelope);
                }
                case PLAIN_JSON, STRING -> RecordSerDeHelper.serializePlain(node);
            };
        }
    }
}
