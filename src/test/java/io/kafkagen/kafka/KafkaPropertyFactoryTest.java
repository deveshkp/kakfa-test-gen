package io.kafkagen.kafka;

import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaPropertyFactoryTest {

    @Test
    void buildsProducerPropertiesWithSaslRegistryAndOverrides() {
        KafkagenContext context = new KafkagenContext(
                "broker1:9092,broker2:9092",
                "SASL_SSL",
                "SCRAM-SHA-512",
                "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"u\" password=\"p\";",
                Map.of(
                        "acks", "all",
                        "security.protocol", "SSL",
                        "kafkagen.insecure.ssl", "true"
                ),
                "https://registry.local:8081",
                Map.of(
                        "basic.auth.credentials.source", "USER_INFO",
                        "basic.auth.user.info", "u:p",
                        "kafkagen.insecure.ssl", "true"
                ),
                "team-a"
        );

        Properties props = KafkaPropertyFactory.buildProducerProperties(context, false);

        assertEquals("broker1:9092,broker2:9092", props.getProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        // kafka-properties overrides standard fields
        assertEquals("SSL", props.getProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
        assertEquals("SCRAM-SHA-512", props.getProperty(SaslConfigs.SASL_MECHANISM));
        assertNotNull(props.getProperty(SaslConfigs.SASL_JAAS_CONFIG));
        assertEquals("all", props.getProperty("acks"));
        assertEquals("https://registry.local:8081", props.getProperty(KafkaPropertyFactory.SCHEMA_REGISTRY_URL_KEY));
        assertEquals("USER_INFO", props.getProperty("basic.auth.credentials.source"));
        assertEquals("u:p", props.getProperty("basic.auth.user.info"));
        assertEquals(ByteArraySerializer.class.getName(), props.getProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG));
        assertEquals(ByteArraySerializer.class.getName(), props.getProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG));
        // Synthetic key stripped, endpoint identification disabled
        assertNull(props.getProperty(KafkaPropertyFactory.INSECURE_SSL_KEY));
        assertEquals("", props.getProperty(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG));
    }

    @Test
    void buildsConsumerPropertiesWithPrefixedAndDefaultGroupId() {
        KafkagenContext withPrefix = new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), null, Map.of(), "myPrefix");
        Properties prefixed = KafkaPropertyFactory.buildConsumerProperties(withPrefix, false);
        assertTrue(prefixed.getProperty(ConsumerConfig.GROUP_ID_CONFIG).startsWith("myPrefix-kafkagen-"));
        assertEquals("earliest", prefixed.getProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG));
        assertEquals("false", prefixed.getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
        assertEquals(ByteArrayDeserializer.class.getName(), prefixed.getProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG));
        assertEquals(ByteArrayDeserializer.class.getName(), prefixed.getProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG));

        KafkagenContext withoutPrefix = new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), null, Map.of(), "   ");
        Properties unprefixed = KafkaPropertyFactory.buildConsumerProperties(withoutPrefix, false);
        assertTrue(unprefixed.getProperty(ConsumerConfig.GROUP_ID_CONFIG).startsWith("kafkagen-"));
        assertFalse(unprefixed.containsKey(KafkaPropertyFactory.SCHEMA_REGISTRY_URL_KEY));
    }

    @Test
    void buildRegistryPropertiesStripsInsecureFlagAndCopiesStrategies() {
        KafkagenContext context = new KafkagenContext(
                "localhost:9092",
                null,
                null,
                null,
                Map.of(
                        "key.subject.name.strategy", "io.confluent.kafka.serializers.subject.RecordNameStrategy",
                        "acks", "1"
                ),
                "https://sr:8081",
                Map.of(
                        "kafkagen.insecure.ssl", true,
                        "bearer.auth.token", "secret"
                ),
                null
        );

        Map<String, Object> registryProps = KafkaPropertyFactory.buildRegistryProperties(context);

        assertEquals("https://sr:8081", registryProps.get(KafkaPropertyFactory.SCHEMA_REGISTRY_URL_KEY));
        assertEquals("secret", registryProps.get("bearer.auth.token"));
        assertEquals(
                "io.confluent.kafka.serializers.subject.RecordNameStrategy",
                registryProps.get("key.subject.name.strategy"));
        assertFalse(registryProps.containsKey(KafkaPropertyFactory.INSECURE_SSL_KEY));
        assertFalse(registryProps.containsKey("acks"));
        assertTrue(KafkaPropertyFactory.isInsecureSsl(context));
    }

    @Test
    void rejectsNullContextWithExitCode2() {
        KafkagenException ex = assertThrows(
                KafkagenException.class,
                () -> KafkaPropertyFactory.buildProducerProperties(null, false));
        assertEquals(2, ex.getExitCode());
    }
}
