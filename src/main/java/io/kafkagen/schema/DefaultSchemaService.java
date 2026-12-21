package io.kafkagen.schema;

import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import io.kafkagen.service.SchemaService;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

/**
 * Default {@link SchemaService} backed by Confluent {@link CachedSchemaRegistryClient}.
 *
 * <p>When {@code plain} is {@code true}, no Schema Registry URL is configured, or a subject is
 * not found (HTTP 404 / error code 40401), {@link #resolveKeyFormat} and
 * {@link #resolveValueFormat} fall back to {@link SchemaFormat#PLAIN_JSON} so JSON objects
 * serialize as JSON strings and plain text values serialize as UTF-8 strings.
 */
public class DefaultSchemaService implements SchemaService {

    public static final String INSECURE_SSL_PROPERTY = "kafkagen.insecure.ssl";
    public static final String KEY_SUBJECT_NAME_STRATEGY = "key.subject.name.strategy";
    public static final String VALUE_SUBJECT_NAME_STRATEGY = "value.subject.name.strategy";

    private static final String TOPIC_NAME_STRATEGY = "TopicNameStrategy";
    private static final String RECORD_NAME_STRATEGY = "RecordNameStrategy";
    private static final String TOPIC_RECORD_NAME_STRATEGY = "TopicRecordNameStrategy";

    private static final int DEFAULT_IDENTITY_MAP_CAPACITY = 100;
    private static final int HTTP_NOT_FOUND = 404;
    private static final int HTTP_UNAUTHORIZED = 401;
    private static final int HTTP_FORBIDDEN = 403;
    private static final int ERROR_CODE_SUBJECT_NOT_FOUND = 40401;
    private static final int ERROR_CODE_VERSION_NOT_FOUND = 40402;

    private final Function<KafkagenContext, SchemaRegistryClient> clientFactory;
    private final ConcurrentMap<CacheKey, SchemaRegistryClient> clientCache = new ConcurrentHashMap<>();

    public DefaultSchemaService() {
        this.clientFactory = this::getOrCreateDefaultClient;
    }

    /**
     * Creates a service using a custom {@link SchemaRegistryClient} factory (e.g. for unit tests).
     */
    public DefaultSchemaService(Function<KafkagenContext, SchemaRegistryClient> clientFactory) {
        this.clientFactory = Objects.requireNonNull(clientFactory, "clientFactory must not be null");
    }

    @Override
    public boolean isRegistryConfigured(KafkagenContext context) {
        return context != null && context.hasRegistry();
    }

    @Override
    public SchemaFormat resolveKeyFormat(KafkagenContext context, String topic, Integer version, boolean plain) {
        return resolveFormat(context, topic, true, version, plain);
    }

    @Override
    public SchemaFormat resolveValueFormat(KafkagenContext context, String topic, Integer version, boolean plain) {
        return resolveFormat(context, topic, false, version, plain);
    }

    @Override
    public Optional<SubjectSchemaInfo> getSubjectSchema(KafkagenContext context, String subject, Integer version) {
        if (!isRegistryConfigured(context)) {
            return Optional.empty();
        }
        if (subject == null || subject.isBlank()) {
            throw new KafkagenException(2, "Schema Registry subject must not be blank.");
        }
        if (version != null && version <= 0) {
            throw new KafkagenException(2, "Schema version must be a positive integer, got: " + version);
        }

        SchemaRegistryClient client = createClient(context);
        try {
            SchemaMetadata metadata = version == null
                    ? client.getLatestSchemaMetadata(subject)
                    : client.getSchemaMetadata(subject, version);
            if (metadata == null) {
                return Optional.empty();
            }
            String schemaType = normalizeSchemaType(metadata.getSchemaType());
            SchemaFormat format = mapSchemaType(schemaType, subject);
            return Optional.of(new SubjectSchemaInfo(
                    subject,
                    metadata.getVersion(),
                    metadata.getId(),
                    format,
                    metadata.getSchema(),
                    schemaType
            ));
        } catch (RestClientException e) {
            if (isNotFound(e)) {
                return Optional.empty();
            }
            if (e.getStatus() == HTTP_UNAUTHORIZED || e.getStatus() == HTTP_FORBIDDEN) {
                throw new KafkagenException(
                        "Schema Registry authentication/authorization failed (HTTP " + e.getStatus()
                                + ") for subject '" + subject + "' at " + context.registryUrl()
                                + ". Verify basic.auth.* or bearer.auth.* in registry-properties. "
                                + e.getMessage(),
                        e
                );
            }
            throw new KafkagenException(
                    "Schema Registry request failed (HTTP " + e.getStatus()
                            + ", error code " + e.getErrorCode()
                            + ") for subject '" + subject + "' at " + context.registryUrl()
                            + ": " + e.getMessage(),
                    e
            );
        } catch (IOException e) {
            throw new KafkagenException(
                    "Failed to connect to Schema Registry at " + context.registryUrl()
                            + " for subject '" + subject + "': " + e.getMessage(),
                    e
            );
        }
    }

    @Override
    public Optional<SubjectSchemaInfo> getLatestOrVersionSchema(
            KafkagenContext context,
            String topic,
            boolean isKey,
            Integer version
    ) {
        if (!isRegistryConfigured(context)) {
            return Optional.empty();
        }
        String subject = resolveSubject(context, topic, isKey);
        return getSubjectSchema(context, subject, version);
    }

    /**
     * Resolves the Schema Registry subject name for the given topic and key/value role.
     * Defaults to {@code TopicNameStrategy} ({@code <topic>-key} / {@code <topic>-value}).
     */
    public String resolveSubject(KafkagenContext context, String topic, boolean isKey) {
        if (topic == null || topic.isBlank()) {
            throw new KafkagenException(2, "Topic name must not be blank.");
        }
        String propertyKey = isKey ? KEY_SUBJECT_NAME_STRATEGY : VALUE_SUBJECT_NAME_STRATEGY;
        String strategy = lookupStrategy(context, propertyKey);
        if (strategy == null || strategy.isBlank() || matchesStrategy(strategy, TOPIC_NAME_STRATEGY)) {
            return topic + (isKey ? "-key" : "-value");
        }
        if (matchesStrategy(strategy, RECORD_NAME_STRATEGY) || matchesStrategy(strategy, TOPIC_RECORD_NAME_STRATEGY)) {
            throw new KafkagenException(
                    "Subject name strategy '" + strategy + "' cannot be resolved from topic '" + topic
                            + "' alone because no record name is available. "
                            + "Use TopicNameStrategy or query the subject explicitly with getSubjectSchema()."
            );
        }
        throw new KafkagenException(
                "Unsupported subject name strategy '" + strategy + "' configured via '" + propertyKey
                        + "' for topic '" + topic + "'. Supported strategy: TopicNameStrategy."
        );
    }

    /**
     * Returns a sanitized copy of {@code registry-properties} with synthetic kafkagen keys
     * (such as {@value #INSECURE_SSL_PROPERTY}) removed so the map can be passed directly to
     * Confluent clients and serializers.
     */
    public Map<String, Object> buildRegistryProperties(KafkagenContext context) {
        if (context == null || context.registryProperties().isEmpty()) {
            return Map.of();
        }
        Map<String, Object> props = new LinkedHashMap<>(context.registryProperties());
        props.remove(INSECURE_SSL_PROPERTY);
        return Collections.unmodifiableMap(props);
    }

    /**
     * Returns {@code true} when {@value #INSECURE_SSL_PROPERTY} is set to boolean {@code true}
     * or string {@code "true"} (case-insensitive) in {@code registry-properties}.
     */
    public boolean isInsecureSsl(KafkagenContext context) {
        if (context == null || context.registryProperties().isEmpty()) {
            return false;
        }
        Object raw = context.registryProperties().get(INSECURE_SSL_PROPERTY);
        if (raw instanceof Boolean b) {
            return b;
        }
        return raw != null && "true".equalsIgnoreCase(raw.toString().trim());
    }

    /**
     * Obtains a {@link SchemaRegistryClient} for the given context using the configured factory.
     */
    public SchemaRegistryClient createClient(KafkagenContext context) {
        if (!isRegistryConfigured(context)) {
            throw new KafkagenException("Schema Registry URL is not configured in the active context.");
        }
        return clientFactory.apply(context);
    }

    private SchemaFormat resolveFormat(
            KafkagenContext context,
            String topic,
            boolean isKey,
            Integer version,
            boolean plain
    ) {
        if (plain || !isRegistryConfigured(context)) {
            return SchemaFormat.PLAIN_JSON;
        }
        return getLatestOrVersionSchema(context, topic, isKey, version)
                .map(SubjectSchemaInfo::format)
                .orElse(SchemaFormat.PLAIN_JSON);
    }

    private SchemaRegistryClient getOrCreateDefaultClient(KafkagenContext context) {
        List<String> urls = parseRegistryUrls(context.registryUrl());
        Map<String, Object> props = buildRegistryProperties(context);
        boolean insecureSsl = isInsecureSsl(context);
        CacheKey cacheKey = new CacheKey(urls, props, insecureSsl);
        return clientCache.computeIfAbsent(cacheKey, this::buildDefaultClient);
    }

    private SchemaRegistryClient buildDefaultClient(CacheKey key) {
        RestService restService = new RestService(key.urls());
        List<SchemaProvider> providers = List.of(new AvroSchemaProvider(), new JsonSchemaProvider());
        CachedSchemaRegistryClient client = new CachedSchemaRegistryClient(
                restService,
                DEFAULT_IDENTITY_MAP_CAPACITY,
                providers,
                key.properties(),
                null
        );
        if (key.insecureSsl()) {
            configureInsecureSsl(restService);
        }
        return client;
    }

    private static void configureInsecureSsl(RestService restService) {
        try {
            TrustManager[] trustAll = new TrustManager[]{
                    new X509TrustManager() {
                        @Override
                        public void checkClientTrusted(X509Certificate[] chain, String authType) {
                        }

                        @Override
                        public void checkServerTrusted(X509Certificate[] chain, String authType) {
                        }

                        @Override
                        public X509Certificate[] getAcceptedIssuers() {
                            return new X509Certificate[0];
                        }
                    }
            };
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, trustAll, new SecureRandom());
            SSLSocketFactory socketFactory = sslContext.getSocketFactory();
            HostnameVerifier allowAll = (hostname, session) -> true;
            restService.setSslSocketFactory(socketFactory);
            restService.setHostnameVerifier(allowAll);
        } catch (GeneralSecurityException e) {
            throw new KafkagenException("Failed to initialize insecure SSL context for Schema Registry.", e);
        }
    }

    private static List<String> parseRegistryUrls(String registryUrl) {
        List<String> urls = Arrays.stream(registryUrl.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
        if (urls.isEmpty()) {
            throw new KafkagenException("Schema Registry URL must not be blank.");
        }
        return urls;
    }

    private static String lookupStrategy(KafkagenContext context, String propertyKey) {
        if (context == null) {
            return null;
        }
        Object fromKafka = context.kafkaProperties().get(propertyKey);
        if (fromKafka != null && !fromKafka.toString().isBlank()) {
            return fromKafka.toString().trim();
        }
        Object fromRegistry = context.registryProperties().get(propertyKey);
        if (fromRegistry != null && !fromRegistry.toString().isBlank()) {
            return fromRegistry.toString().trim();
        }
        return null;
    }

    private static boolean matchesStrategy(String configured, String simpleName) {
        return configured.equals(simpleName) || configured.endsWith("." + simpleName);
    }

    private static String normalizeSchemaType(String schemaType) {
        if (schemaType == null || schemaType.isBlank()) {
            return "AVRO";
        }
        return schemaType.trim().toUpperCase(Locale.ROOT);
    }

    private static SchemaFormat mapSchemaType(String schemaType, String subject) {
        return switch (schemaType) {
            case "AVRO" -> SchemaFormat.AVRO;
            case "JSON" -> SchemaFormat.JSON_SCHEMA;
            default -> throw new KafkagenException(
                    "Unsupported schema type '" + schemaType + "' for subject '" + subject
                            + "'. Supported types: AVRO, JSON."
            );
        };
    }

    private static boolean isNotFound(RestClientException e) {
        return e.getStatus() == HTTP_NOT_FOUND
                || e.getErrorCode() == ERROR_CODE_SUBJECT_NOT_FOUND
                || e.getErrorCode() == ERROR_CODE_VERSION_NOT_FOUND;
    }

    private record CacheKey(List<String> urls, Map<String, Object> properties, boolean insecureSsl) {
    }
}
