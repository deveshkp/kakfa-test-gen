package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.kafkagen.avro.DefaultAvroJsonSupport;
import io.kafkagen.model.AssertionResult;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.schema.DefaultSchemaService;
import io.kafkagen.service.AssertService;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.SchemaService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;

/**
 * Default {@link AssertService} implementation that polls target topics and matches
 * consumed records against expected dataset entries using {@link RecordMatcher}.
 */
public class DefaultAssertService implements AssertService {

    private static final long POLL_SLICE_MS = 250L;

    private final SchemaService schemaService;
    private final AvroJsonSupport avroJsonSupport;
    private final Function<Map<String, Object>, Consumer<byte[], byte[]>> consumerFactory;
    private final Function<KafkagenContext, SchemaRegistryClient> registryClientFactory;

    public DefaultAssertService() {
        this(new DefaultSchemaService(), new DefaultAvroJsonSupport());
    }

    public DefaultAssertService(SchemaService schemaService, AvroJsonSupport avroJsonSupport) {
        this(
                schemaService,
                avroJsonSupport,
                KafkaConsumer::new,
                KafkaPropertyFactory::createSchemaRegistryClient
        );
    }

    public DefaultAssertService(
            SchemaService schemaService,
            AvroJsonSupport avroJsonSupport,
            Function<Map<String, Object>, Consumer<byte[], byte[]>> consumerFactory
    ) {
        this(
                schemaService,
                avroJsonSupport,
                consumerFactory,
                KafkaPropertyFactory::createSchemaRegistryClient
        );
    }

    public DefaultAssertService(
            SchemaService schemaService,
            AvroJsonSupport avroJsonSupport,
            Function<Map<String, Object>, Consumer<byte[], byte[]>> consumerFactory,
            Function<KafkagenContext, SchemaRegistryClient> registryClientFactory
    ) {
        this.schemaService = Objects.requireNonNull(schemaService, "schemaService must not be null");
        this.avroJsonSupport = Objects.requireNonNull(avroJsonSupport, "avroJsonSupport must not be null");
        this.consumerFactory = Objects.requireNonNull(consumerFactory, "consumerFactory must not be null");
        this.registryClientFactory = Objects.requireNonNull(
                registryClientFactory, "registryClientFactory must not be null");
    }

    @Override
    public AssertionResult assertDataset(
            KafkagenContext context,
            List<DatasetRecord> expectedRecords,
            String defaultTopic,
            boolean strict,
            Long startTimestamp,
            long timeoutMs,
            boolean verbose
    ) {
        if (context == null) {
            throw new KafkagenException(2, "Active Kafka context must not be null.");
        }
        if (expectedRecords == null || expectedRecords.isEmpty()) {
            return AssertionResult.pass(0, List.of("No expected records to assert."));
        }
        if (timeoutMs <= 0) {
            throw new KafkagenException(2, "Assertion timeout must be > 0 ms, got: " + timeoutMs);
        }

        List<PendingExpectation> pending = new ArrayList<>(expectedRecords.size());
        Set<String> topics = new LinkedHashSet<>();
        for (int i = 0; i < expectedRecords.size(); i++) {
            DatasetRecord resolved = expectedRecords.get(i).withDefaultTopic(defaultTopic);
            if (resolved.topic() == null || resolved.topic().isBlank()) {
                throw new KafkagenException(
                        2,
                        "No topic specified for expected record #" + i
                                + ". Provide a <topic> argument or set 'topic' on each dataset record.");
            }
            pending.add(new PendingExpectation(i, resolved));
            topics.add(resolved.topic());
        }

        Properties props = KafkaPropertyFactory.buildConsumerProperties(context, verbose);
        Map<String, Object> consumerConfig = KafkaPropertyFactory.toMap(props);

        Map<String, SchemaFormat> formatCache = new LinkedHashMap<>();
        Map<String, KafkaAvroDeserializer> avroDeserializers = new LinkedHashMap<>();
        Map<String, KafkaJsonSchemaDeserializer<JsonNode>> jsonDeserializers = new LinkedHashMap<>();
        SchemaRegistryClient registryClient = null;
        List<String> details = new ArrayList<>();

        long deadlineNanos = System.nanoTime() + Duration.ofMillis(timeoutMs).toNanos();

        try (Consumer<byte[], byte[]> consumer = consumerFactory.apply(consumerConfig)) {
            consumer.subscribe(List.copyOf(topics));
            if (verbose) {
                System.err.println("[verbose] Asserting " + pending.size() + " expected record(s) on topic(s) "
                        + topics + " (mode=" + (strict ? "strict" : "lazy") + ", timeoutMs=" + timeoutMs + ").");
            }

            while (!pending.isEmpty()) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    break;
                }
                long remainingMs = Math.max(1L, Duration.ofNanos(remainingNanos).toMillis());
                ConsumerRecords<byte[], byte[]> batch =
                        consumer.poll(Duration.ofMillis(Math.min(remainingMs, POLL_SLICE_MS)));

                for (ConsumerRecord<byte[], byte[]> record : batch) {
                    if (startTimestamp != null && record.timestamp() < startTimestamp) {
                        continue;
                    }

                    SchemaFormat keyFormat = resolveFormat(context, record.topic(), true, formatCache);
                    SchemaFormat valueFormat = resolveFormat(context, record.topic(), false, formatCache);
                    if (registryClient == null && (needsRegistry(keyFormat) || needsRegistry(valueFormat))) {
                        registryClient = registryClientFactory.apply(context);
                    }

                    JsonNode keyNode = RecordSerDeHelper.deserializeValue(
                            context, record.topic(), true, record.key(), record.headers(), keyFormat,
                            schemaService, avroJsonSupport, registryClient, false,
                            avroDeserializers, jsonDeserializers);
                    JsonNode valueNode = RecordSerDeHelper.deserializeValue(
                            context, record.topic(), false, record.value(), record.headers(), valueFormat,
                            schemaService, avroJsonSupport, registryClient, false,
                            avroDeserializers, jsonDeserializers);
                    Map<String, String> headers = RecordSerDeHelper.fromKafkaHeaders(record.headers());

                    DatasetRecord actual = new DatasetRecord(
                            record.topic(), keyNode, valueNode, headers,
                            record.timestamp(), record.partition(), null, null);

                    boolean matchedAny = false;
                    for (int p = 0; p < pending.size(); p++) {
                        PendingExpectation expectation = pending.get(p);
                        if (!expectation.record.topic().equals(actual.topic())) {
                            continue;
                        }
                        RecordMatcher.MatchResult result = RecordMatcher.match(expectation.record, actual, strict);
                        if (result.matched()) {
                            details.add("Matched expected #" + expectation.index
                                    + " on topic '" + record.topic()
                                    + "' (partition=" + record.partition()
                                    + ", offset=" + record.offset() + ")");
                            pending.remove(p);
                            matchedAny = true;
                            break;
                        }
                        expectation.recordClosestMismatch(result, record.partition(), record.offset());
                    }

                    if (verbose && !matchedAny) {
                        System.err.println("[verbose] Unmatched record consumed on topic='" + record.topic()
                                + "' partition=" + record.partition() + " offset=" + record.offset());
                    }

                    if (pending.isEmpty()) {
                        break;
                    }
                }
            }
        } finally {
            avroDeserializers.values().forEach(RecordSerDeHelper::closeSilently);
            jsonDeserializers.values().forEach(RecordSerDeHelper::closeSilently);
        }

        if (pending.isEmpty()) {
            return AssertionResult.pass(expectedRecords.size(), details);
        }

        List<String> unmatchedDescriptions = new ArrayList<>(pending.size());
        for (PendingExpectation expectation : pending) {
            String base = "Expected #" + expectation.index + " on topic '" + expectation.record.topic() + "'";
            if (expectation.closestDiffs == null) {
                unmatchedDescriptions.add(base + ": no matching candidate record consumed before timeout ("
                        + timeoutMs + " ms).");
            } else {
                unmatchedDescriptions.add(base + ": closest mismatch at partition="
                        + expectation.closestPartition + " offset=" + expectation.closestOffset
                        + " -> " + String.join("; ", expectation.closestDiffs));
            }
        }
        int matchedCount = expectedRecords.size() - pending.size();
        return AssertionResult.fail(expectedRecords.size(), matchedCount, unmatchedDescriptions, details);
    }

    private SchemaFormat resolveFormat(
            KafkagenContext context,
            String topic,
            boolean isKey,
            Map<String, SchemaFormat> cache
    ) {
        String key = topic + ":" + (isKey ? "key" : "value");
        return cache.computeIfAbsent(key, k -> isKey
                ? schemaService.resolveKeyFormat(context, topic, null, false)
                : schemaService.resolveValueFormat(context, topic, null, false));
    }

    private static boolean needsRegistry(SchemaFormat format) {
        return format == SchemaFormat.AVRO || format == SchemaFormat.JSON_SCHEMA;
    }

    private static final class PendingExpectation {
        private final int index;
        private final DatasetRecord record;
        private List<String> closestDiffs;
        private int closestPartition;
        private long closestOffset;

        private PendingExpectation(int index, DatasetRecord record) {
            this.index = index;
            this.record = record;
        }

        private void recordClosestMismatch(RecordMatcher.MatchResult result, int partition, long offset) {
            if (closestDiffs == null || result.diffs().size() < closestDiffs.size()) {
                this.closestDiffs = result.diffs();
                this.closestPartition = partition;
                this.closestOffset = offset;
            }
        }
    }
}
