package io.kafkagen.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.kafkagen.avro.DefaultAvroJsonSupport;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.OffsetSpec;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.schema.DefaultSchemaService;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.DatasetExportService;
import io.kafkagen.service.SchemaService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;

/**
 * Default {@link DatasetExportService} implementation supporting partition/offset specs,
 * key filtering, compaction (latest non-tombstone per key), and schema-aware decoding.
 */
public class DefaultDatasetExportService implements DatasetExportService {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(250);
    private static final int MAX_CONSECUTIVE_EMPTY_POLLS = 20;

    private final SchemaService schemaService;
    private final AvroJsonSupport avroJsonSupport;
    private final Function<Map<String, Object>, Consumer<byte[], byte[]>> consumerFactory;
    private final Function<KafkagenContext, SchemaRegistryClient> registryClientFactory;

    public DefaultDatasetExportService() {
        this(new DefaultSchemaService(), new DefaultAvroJsonSupport());
    }

    public DefaultDatasetExportService(SchemaService schemaService, AvroJsonSupport avroJsonSupport) {
        this(
                schemaService,
                avroJsonSupport,
                KafkaConsumer::new,
                KafkaPropertyFactory::createSchemaRegistryClient
        );
    }

    public DefaultDatasetExportService(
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

    public DefaultDatasetExportService(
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
    public List<DatasetRecord> exportDataset(
            KafkagenContext context,
            String topic,
            List<OffsetSpec> offsets,
            String keyFilter,
            boolean compact,
            boolean pretty,
            boolean plain,
            boolean verbose
    ) {
        if (context == null) {
            throw new KafkagenException(2, "Active Kafka context must not be null.");
        }
        if (topic == null || topic.isBlank()) {
            throw new KafkagenException(2, "Topic name must not be empty.");
        }

        Properties props = KafkaPropertyFactory.buildConsumerProperties(context, verbose);
        Map<String, Object> consumerConfig = KafkaPropertyFactory.toMap(props);

        SchemaFormat keyFormat = schemaService.resolveKeyFormat(context, topic, null, plain);
        SchemaFormat valueFormat = schemaService.resolveValueFormat(context, topic, null, plain);
        SchemaRegistryClient registryClient = (needsRegistry(keyFormat) || needsRegistry(valueFormat))
                ? registryClientFactory.apply(context)
                : null;

        Map<String, KafkaAvroDeserializer> avroDeserializers = new LinkedHashMap<>();
        Map<String, KafkaJsonSchemaDeserializer<JsonNode>> jsonDeserializers = new LinkedHashMap<>();
        List<DatasetRecord> exported = new ArrayList<>();
        Set<String> seenOffsets = new HashSet<>();

        try (Consumer<byte[], byte[]> consumer = consumerFactory.apply(consumerConfig)) {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic);
            if (partitionInfos == null || partitionInfos.isEmpty()) {
                throw new KafkagenException("Topic '" + topic + "' was not found or has no partitions.");
            }
            Set<Integer> availablePartitions = new HashSet<>();
            for (PartitionInfo info : partitionInfos) {
                availablePartitions.add(info.partition());
            }

            Map<Integer, List<OffsetSpec>> specsByPartition = buildSpecsByPartition(
                    topic, offsets, availablePartitions);

            List<TopicPartition> targetPartitions = specsByPartition.keySet().stream()
                    .map(p -> new TopicPartition(topic, p))
                    .toList();

            consumer.assign(targetPartitions);
            Map<TopicPartition, Long> beginningOffsets = consumer.beginningOffsets(targetPartitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(targetPartitions);

            Map<TopicPartition, Long> stopExclusive = new LinkedHashMap<>();
            for (TopicPartition tp : targetPartitions) {
                long begin = beginningOffsets.getOrDefault(tp, 0L);
                long end = endOffsets.getOrDefault(tp, 0L);
                if (end <= begin) {
                    continue;
                }
                List<OffsetSpec> partSpecs = specsByPartition.get(tp.partition());
                long seekTo = computeSeekOffset(partSpecs, begin);
                long stopAt = computeStopExclusive(partSpecs, end);
                if (seekTo < stopAt) {
                    consumer.seek(tp, seekTo);
                    stopExclusive.put(tp, stopAt);
                    if (verbose) {
                        System.err.println("[verbose] Partition " + tp.partition()
                                + ": seeking to offset " + seekTo + " (stop before " + stopAt + ")");
                    }
                }
            }

            int emptyPolls = 0;
            while (!stopExclusive.isEmpty()) {
                ConsumerRecords<byte[], byte[]> batch = consumer.poll(POLL_TIMEOUT);
                if (batch.isEmpty()) {
                    emptyPolls++;
                    stopExclusive.entrySet().removeIf(entry -> consumer.position(entry.getKey()) >= entry.getValue());
                    if (emptyPolls >= MAX_CONSECUTIVE_EMPTY_POLLS) {
                        if (verbose) {
                            System.err.println("[verbose] Stopping export after " + emptyPolls
                                    + " consecutive empty polls.");
                        }
                        break;
                    }
                    continue;
                }
                emptyPolls = 0;

                for (ConsumerRecord<byte[], byte[]> record : batch) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    Long limit = stopExclusive.get(tp);
                    if (limit == null) {
                        continue;
                    }
                    if (record.offset() >= limit) {
                        stopExclusive.remove(tp);
                        continue;
                    }

                    List<OffsetSpec> partSpecs = specsByPartition.get(record.partition());
                    if (partSpecs != null && matchesAny(partSpecs, record.offset())) {
                        String dedupKey = record.partition() + ":" + record.offset();
                        if (seenOffsets.add(dedupKey)) {
                            JsonNode keyNode = RecordSerDeHelper.deserializeValue(
                                    context, record.topic(), true, record.key(), record.headers(), keyFormat,
                                    schemaService, avroJsonSupport, registryClient, pretty,
                                    avroDeserializers, jsonDeserializers);
                            if (matchesKeyFilter(keyNode, keyFilter)) {
                                JsonNode valueNode = RecordSerDeHelper.deserializeValue(
                                        context, record.topic(), false, record.value(), record.headers(), valueFormat,
                                        schemaService, avroJsonSupport, registryClient, pretty,
                                        avroDeserializers, jsonDeserializers);
                                Map<String, String> headers = RecordSerDeHelper.fromKafkaHeaders(record.headers());
                                exported.add(new DatasetRecord(
                                        record.topic(),
                                        keyNode,
                                        valueNode,
                                        headers,
                                        record.timestamp(),
                                        record.partition(),
                                        null,
                                        null
                                ));
                            }
                        }
                    }

                    if (record.offset() + 1 >= limit) {
                        stopExclusive.remove(tp);
                    }
                }
            }
        } finally {
            avroDeserializers.values().forEach(RecordSerDeHelper::closeSilently);
            jsonDeserializers.values().forEach(RecordSerDeHelper::closeSilently);
        }

        return compact ? compactRecords(exported) : exported;
    }

    private Map<Integer, List<OffsetSpec>> buildSpecsByPartition(
            String topic,
            List<OffsetSpec> offsets,
            Set<Integer> availablePartitions
    ) {
        Map<Integer, List<OffsetSpec>> specsByPartition = new LinkedHashMap<>();
        if (offsets == null || offsets.isEmpty()) {
            availablePartitions.stream()
                    .sorted()
                    .forEach(p -> specsByPartition.put(p, List.of(OffsetSpec.all(p))));
            return specsByPartition;
        }
        for (OffsetSpec spec : offsets) {
            if (!availablePartitions.contains(spec.partition())) {
                throw new KafkagenException(
                        2,
                        "Partition " + spec.partition() + " does not exist on topic '" + topic
                                + "'. Available partitions: " + availablePartitions.stream().sorted().toList());
            }
            specsByPartition.computeIfAbsent(spec.partition(), k -> new ArrayList<>()).add(spec);
        }
        return specsByPartition;
    }

    private static long computeSeekOffset(List<OffsetSpec> specs, long beginningOffset) {
        long min = Long.MAX_VALUE;
        for (OffsetSpec spec : specs) {
            OptionalLong specMin = spec.minOffset();
            if (specMin.isEmpty()) {
                return beginningOffset;
            }
            min = Math.min(min, specMin.getAsLong());
        }
        return Math.max(beginningOffset, min);
    }

    private static long computeStopExclusive(List<OffsetSpec> specs, long endOffset) {
        long max = -1L;
        for (OffsetSpec spec : specs) {
            OptionalLong specMax = spec.maxOffset();
            if (specMax.isEmpty()) {
                return endOffset;
            }
            max = Math.max(max, specMax.getAsLong());
        }
        return Math.min(endOffset, max + 1);
    }

    private static boolean matchesAny(List<OffsetSpec> specs, long offset) {
        for (OffsetSpec spec : specs) {
            if (spec.matches(offset)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesKeyFilter(JsonNode keyNode, String keyFilter) {
        if (keyFilter == null || keyFilter.isEmpty()) {
            return true;
        }
        if (keyNode == null || keyNode.isNull()) {
            return false;
        }
        String rendered = RecordSerDeHelper.toCompactJson(keyNode);
        return keyFilter.equals(rendered);
    }

    private static List<DatasetRecord> compactRecords(List<DatasetRecord> records) {
        Map<JsonNode, DatasetRecord> latestByKey = new LinkedHashMap<>();
        for (DatasetRecord record : records) {
            JsonNode mapKey = record.key() == null ? NullNode.instance : record.key();
            if (record.value() == null || record.value().isNull()) {
                latestByKey.remove(mapKey);
            } else {
                latestByKey.put(mapKey, record);
            }
        }
        return new ArrayList<>(latestByKey.values());
    }

    private static boolean needsRegistry(SchemaFormat format) {
        return format == SchemaFormat.AVRO || format == SchemaFormat.JSON_SCHEMA;
    }
}
