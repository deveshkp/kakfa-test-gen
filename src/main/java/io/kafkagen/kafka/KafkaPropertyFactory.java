package io.kafkagen.kafka;

import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

/**
 * Builds Kafka producer/consumer {@link Properties} and Schema Registry client configs
 * from a {@link KafkagenContext}.
 */
public final class KafkaPropertyFactory {

    public static final String INSECURE_SSL_KEY = "kafkagen.insecure.ssl";
    public static final String SCHEMA_REGISTRY_URL_KEY = "schema.registry.url";
    private static final int DEFAULT_IDENTITY_MAP_CAPACITY = 100;

    private KafkaPropertyFactory() {
    }

    /**
     * Builds Kafka Producer properties with {@link ByteArraySerializer} so mixed formats
     * and per-record subject versions can be serialized independently.
     */
    public static Properties buildProducerProperties(KafkagenContext context, boolean verbose) {
        if (context == null) {
            throw new KafkagenException(2, "Active Kafka context must not be null.");
        }
        Properties props = buildCommonProperties(context);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        applyKafkaOverrides(context, props);
        handleInsecureSsl(context, props, verbose);
        return props;
    }

    /**
     * Builds Kafka Consumer properties with {@link ByteArrayDeserializer}, a unique ephemeral
     * {@code group.id}, {@code auto.offset.reset=earliest}, and {@code enable.auto.commit=false}.
     */
    public static Properties buildConsumerProperties(KafkagenContext context, boolean verbose) {
        if (context == null) {
            throw new KafkagenException(2, "Active Kafka context must not be null.");
        }
        Properties props = buildCommonProperties(context);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, generateGroupId(context.groupIdPrefix()));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        applyKafkaOverrides(context, props);
        handleInsecureSsl(context, props, verbose);
        return props;
    }

    /**
     * Builds a clean configuration map suitable for Confluent Schema Registry clients,
     * serializers, and deserializers with {@value #INSECURE_SSL_KEY} stripped.
     */
    public static Map<String, Object> buildRegistryProperties(KafkagenContext context) {
        if (context == null) {
            throw new KafkagenException(2, "Active Kafka context must not be null.");
        }
        Map<String, Object> props = new LinkedHashMap<>();
        if (context.hasRegistry()) {
            props.put(SCHEMA_REGISTRY_URL_KEY, context.registryUrl());
        }
        for (Map.Entry<String, Object> entry : context.registryProperties().entrySet()) {
            if (entry.getValue() != null && !INSECURE_SSL_KEY.equals(entry.getKey())) {
                props.put(entry.getKey(), entry.getValue());
            }
        }
        copyIfPresent(context.kafkaProperties(), props, "key.subject.name.strategy");
        copyIfPresent(context.kafkaProperties(), props, "value.subject.name.strategy");
        return props;
    }

    /**
     * Returns {@code true} when {@value #INSECURE_SSL_KEY} is enabled in either
     * {@code kafka-properties} or {@code registry-properties}.
     */
    public static boolean isInsecureSsl(KafkagenContext context) {
        if (context == null) {
            return false;
        }
        return isTruthy(context.kafkaProperties().get(INSECURE_SSL_KEY))
                || isTruthy(context.registryProperties().get(INSECURE_SSL_KEY));
    }

    /**
     * Converts {@link Properties} into a string-keyed map for Kafka client constructors/factories.
     */
    public static Map<String, Object> toMap(Properties properties) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (String name : properties.stringPropertyNames()) {
            map.put(name, properties.getProperty(name));
        }
        for (Map.Entry<Object, Object> entry : properties.entrySet()) {
            if (entry.getKey() instanceof String key && !map.containsKey(key)) {
                map.put(key, entry.getValue());
            }
        }
        return map;
    }

    /**
     * Creates a Confluent {@link SchemaRegistryClient} supporting both Avro and JSON Schema,
     * honoring {@code registry-properties} and {@value #INSECURE_SSL_KEY}.
     */
    public static SchemaRegistryClient createSchemaRegistryClient(KafkagenContext context) {
        if (context == null || !context.hasRegistry()) {
            throw new KafkagenException("Schema Registry URL (registry-url) is not configured in the active context.");
        }
        List<String> urls = Arrays.stream(context.registryUrl().split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
        if (urls.isEmpty()) {
            throw new KafkagenException("Schema Registry URL (registry-url) is blank in the active context.");
        }
        Map<String, Object> cleanProps = buildRegistryProperties(context);
        RestService restService = new RestService(urls);
        restService.configure(cleanProps);
        if (isInsecureSsl(context)) {
            configureTrustAllSsl(restService);
        }
        return new CachedSchemaRegistryClient(
                restService,
                DEFAULT_IDENTITY_MAP_CAPACITY,
                List.of(new AvroSchemaProvider(), new JsonSchemaProvider()),
                cleanProps,
                null
        );
    }

    /**
     * Generates a consumer group id using {@code <prefix>-kafkagen-<uuid>} when a prefix is set.
     */
    public static String generateGroupId(String groupIdPrefix) {
        String suffix = "kafkagen-" + UUID.randomUUID();
        if (groupIdPrefix != null && !groupIdPrefix.isBlank()) {
            return groupIdPrefix.trim() + "-" + suffix;
        }
        return suffix;
    }

    private static Properties buildCommonProperties(KafkagenContext context) {
        Properties props = new Properties();
        putIfNonBlank(props, CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, context.bootstrapServers());
        putIfNonBlank(props, CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, context.securityProtocol());
        putIfNonBlank(props, SaslConfigs.SASL_MECHANISM, context.saslMechanism());
        putIfNonBlank(props, SaslConfigs.SASL_JAAS_CONFIG, context.saslJaasConfig());
        if (context.hasRegistry()) {
            props.put(SCHEMA_REGISTRY_URL_KEY, context.registryUrl());
        }
        for (Map.Entry<String, Object> entry : context.registryProperties().entrySet()) {
            if (entry.getValue() != null) {
                props.put(entry.getKey(), String.valueOf(entry.getValue()));
            }
        }
        return props;
    }

    private static void applyKafkaOverrides(KafkagenContext context, Properties props) {
        for (Map.Entry<String, Object> entry : context.kafkaProperties().entrySet()) {
            if (entry.getValue() != null) {
                props.put(entry.getKey(), String.valueOf(entry.getValue()));
            }
        }
    }

    private static void handleInsecureSsl(KafkagenContext context, Properties props, boolean verbose) {
        boolean insecure = isInsecureSsl(context) || isTruthy(props.get(INSECURE_SSL_KEY));
        props.remove(INSECURE_SSL_KEY);
        if (insecure) {
            props.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "");
            if (verbose) {
                System.err.println(
                        "[verbose] insecure-ssl enabled: disabled SSL hostname verification for Kafka client "
                                + "(ssl.endpoint.identification.algorithm=\"\"). Note: Kafka clients do not include "
                                + "a built-in trust-all TrustManager; configure truststore-location or a custom "
                                + "SslEngineFactory for self-signed broker certificates. Schema Registry client "
                                + "trust-all SSL is enabled.");
            }
        }
    }

    private static void configureTrustAllSsl(RestService restService) {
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
            throw new KafkagenException("Failed to initialize trust-all SSL context for Schema Registry.", e);
        }
    }

    private static void putIfNonBlank(Properties props, String key, String value) {
        if (value != null && !value.isBlank()) {
            props.put(key, value);
        }
    }

    private static void copyIfPresent(Map<String, Object> source, Map<String, Object> target, String key) {
        Object value = source.get(key);
        if (value != null && !target.containsKey(key)) {
            target.put(key, value);
        }
    }

    private static boolean isTruthy(Object value) {
        if (value == null) {
            return false;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        return "true".equalsIgnoreCase(String.valueOf(value).trim());
    }
}
