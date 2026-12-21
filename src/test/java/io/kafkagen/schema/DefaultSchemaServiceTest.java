package io.kafkagen.schema;

import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.SchemaFormat;
import io.kafkagen.model.SubjectSchemaInfo;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DefaultSchemaServiceTest {

    private final SchemaRegistryClient mockClient = mock(SchemaRegistryClient.class);

    private KafkagenContext contextWithRegistry(
            Map<String, Object> kafkaProps,
            Map<String, Object> registryProps
    ) {
        return new KafkagenContext(
                "localhost:9092",
                null,
                null,
                null,
                kafkaProps,
                "http://localhost:8081",
                registryProps,
                null
        );
    }

    @Test
    void isRegistryConfiguredChecksUrlPresence() {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        assertFalse(service.isRegistryConfigured(null));
        assertFalse(service.isRegistryConfigured(new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), null, Map.of(), null)));
        assertFalse(service.isRegistryConfigured(new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), "   ", Map.of(), null)));
        assertTrue(service.isRegistryConfigured(contextWithRegistry(Map.of(), Map.of())));
    }

    @Test
    void resolvesAvroSchemaAndNormalizesEmptySchemaTypeToAvro() throws Exception {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        KafkagenContext ctx = contextWithRegistry(Map.of(), Map.of());

        SchemaMetadata explicitAvro = new SchemaMetadata(10, 2, "AVRO", List.of(), "\"string\"");
        SchemaMetadata emptyType = new SchemaMetadata(11, 1, null, List.of(), "{\"type\":\"string\"}");

        when(mockClient.getLatestSchemaMetadata("orders-value")).thenReturn(explicitAvro);
        when(mockClient.getLatestSchemaMetadata("orders-key")).thenReturn(emptyType);

        assertEquals(SchemaFormat.AVRO, service.resolveValueFormat(ctx, "orders", null, false));
        assertEquals(SchemaFormat.AVRO, service.resolveKeyFormat(ctx, "orders", null, false));

        Optional<SubjectSchemaInfo> info = service.getLatestOrVersionSchema(ctx, "orders", false, null);
        assertTrue(info.isPresent());
        assertEquals("orders-value", info.get().subject());
        assertEquals(2, info.get().version());
        assertEquals(10, info.get().id());
        assertEquals(SchemaFormat.AVRO, info.get().format());
        assertEquals("AVRO", info.get().schemaType());

        Optional<SubjectSchemaInfo> keyInfo = service.getLatestOrVersionSchema(ctx, "orders", true, null);
        assertTrue(keyInfo.isPresent());
        assertEquals("AVRO", keyInfo.get().schemaType());
    }

    @Test
    void resolvesJsonSchemaType() throws Exception {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        KafkagenContext ctx = contextWithRegistry(Map.of(), Map.of());

        SchemaMetadata jsonMeta = new SchemaMetadata(
                22, 3, "JSON", List.of(), "{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"string\"}}}");
        when(mockClient.getLatestSchemaMetadata("events-value")).thenReturn(jsonMeta);

        assertEquals(SchemaFormat.JSON_SCHEMA, service.resolveValueFormat(ctx, "events", null, false));
        Optional<SubjectSchemaInfo> info = service.getSubjectSchema(ctx, "events-value", null);
        assertTrue(info.isPresent());
        assertEquals(SchemaFormat.JSON_SCHEMA, info.get().format());
        assertEquals(22, info.get().id());
    }

    @Test
    void fallsBackToPlainJsonOn40401Or404() throws Exception {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        KafkagenContext ctx = contextWithRegistry(Map.of(), Map.of());

        when(mockClient.getLatestSchemaMetadata("missing-value"))
                .thenThrow(new RestClientException("Subject not found", 404, 40401));
        when(mockClient.getLatestSchemaMetadata("missing-key"))
                .thenThrow(new RestClientException("Not found", 404, 0));

        assertEquals(SchemaFormat.PLAIN_JSON, service.resolveValueFormat(ctx, "missing", null, false));
        assertEquals(SchemaFormat.PLAIN_JSON, service.resolveKeyFormat(ctx, "missing", null, false));
        assertTrue(service.getLatestOrVersionSchema(ctx, "missing", false, null).isEmpty());
    }

    @Test
    void plainFlagAndMissingRegistryBypassClient() {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        KafkagenContext withReg = contextWithRegistry(Map.of(), Map.of());
        KafkagenContext noReg = new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), null, Map.of(), null);

        assertEquals(SchemaFormat.PLAIN_JSON, service.resolveValueFormat(withReg, "orders", null, true));
        assertEquals(SchemaFormat.PLAIN_JSON, service.resolveKeyFormat(withReg, "orders", null, true));
        assertEquals(SchemaFormat.PLAIN_JSON, service.resolveValueFormat(noReg, "orders", null, false));
        assertTrue(service.getLatestOrVersionSchema(noReg, "orders", false, null).isEmpty());
        verifyNoInteractions(mockClient);
    }

    @Test
    void supportsVersionedSchemaLookup() throws Exception {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        KafkagenContext ctx = contextWithRegistry(Map.of(), Map.of());

        SchemaMetadata v2 = new SchemaMetadata(42, 2, "AVRO", List.of(), "\"long\"");
        when(mockClient.getSchemaMetadata("payments-value", 2)).thenReturn(v2);

        Optional<SubjectSchemaInfo> info = service.getLatestOrVersionSchema(ctx, "payments", false, 2);
        assertTrue(info.isPresent());
        assertEquals(2, info.get().version());
        assertEquals(42, info.get().id());
        verify(mockClient).getSchemaMetadata("payments-value", 2);
    }

    @Test
    void rejectsNonPositiveVersion() {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        KafkagenContext ctx = contextWithRegistry(Map.of(), Map.of());
        KafkagenException ex = assertThrows(KafkagenException.class,
                () -> service.getSubjectSchema(ctx, "payments-value", 0));
        assertEquals(2, ex.getExitCode());
    }

    @Test
    void propagatesAuthAndConnectionErrorsAsActionableExceptions() throws Exception {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);
        KafkagenContext ctx = contextWithRegistry(Map.of(), Map.of());

        when(mockClient.getLatestSchemaMetadata("secure-value"))
                .thenThrow(new RestClientException("Unauthorized", 401, 40101));
        KafkagenException authEx = assertThrows(KafkagenException.class,
                () -> service.resolveValueFormat(ctx, "secure", null, false));
        assertTrue(authEx.getMessage().contains("401"));
        assertTrue(authEx.getMessage().contains("basic.auth"));

        when(mockClient.getLatestSchemaMetadata("down-value"))
                .thenThrow(new IOException("Connection refused"));
        KafkagenException ioEx = assertThrows(KafkagenException.class,
                () -> service.resolveValueFormat(ctx, "down", null, false));
        assertTrue(ioEx.getMessage().contains("connect"));

        when(mockClient.getLatestSchemaMetadata("proto-value"))
                .thenReturn(new SchemaMetadata(99, 1, "PROTOBUF", List.of(), "syntax = \"proto3\";"));
        KafkagenException protoEx = assertThrows(KafkagenException.class,
                () -> service.resolveValueFormat(ctx, "proto", null, false));
        assertTrue(protoEx.getMessage().contains("PROTOBUF"));
    }

    @Test
    void honorsSubjectNameStrategyOverrides() {
        DefaultSchemaService service = new DefaultSchemaService(ctx -> mockClient);

        KafkagenContext topicStrategy = contextWithRegistry(
                Map.of(DefaultSchemaService.VALUE_SUBJECT_NAME_STRATEGY,
                        "io.confluent.kafka.serializers.subject.TopicNameStrategy"),
                Map.of()
        );
        assertEquals("orders-value", service.resolveSubject(topicStrategy, "orders", false));
        assertEquals("orders-key", service.resolveSubject(topicStrategy, "orders", true));

        KafkagenContext recordStrategy = contextWithRegistry(
                Map.of(),
                Map.of(DefaultSchemaService.VALUE_SUBJECT_NAME_STRATEGY,
                        "io.confluent.kafka.serializers.subject.RecordNameStrategy")
        );
        KafkagenException recordEx = assertThrows(KafkagenException.class,
                () -> service.resolveSubject(recordStrategy, "orders", false));
        assertTrue(recordEx.getMessage().contains("RecordNameStrategy"));

        KafkagenContext topicRecordStrategy = contextWithRegistry(
                Map.of(DefaultSchemaService.KEY_SUBJECT_NAME_STRATEGY,
                        "io.confluent.kafka.serializers.subject.TopicRecordNameStrategy"),
                Map.of()
        );
        assertThrows(KafkagenException.class,
                () -> service.resolveSubject(topicRecordStrategy, "orders", true));

        KafkagenContext unknownStrategy = contextWithRegistry(
                Map.of(DefaultSchemaService.VALUE_SUBJECT_NAME_STRATEGY, "com.example.CustomStrategy"),
                Map.of()
        );
        assertThrows(KafkagenException.class,
                () -> service.resolveSubject(unknownStrategy, "orders", false));
    }

    @Test
    void stripsInsecureSslSyntheticPropertyFromRegistryProperties() {
        DefaultSchemaService service = new DefaultSchemaService();
        KafkagenContext stringTrue = contextWithRegistry(
                Map.of(),
                Map.of(
                        DefaultSchemaService.INSECURE_SSL_PROPERTY, "true",
                        "basic.auth.credentials.source", "USER_INFO",
                        "basic.auth.user.info", "u:p"
                )
        );
        assertTrue(service.isInsecureSsl(stringTrue));
        Map<String, Object> sanitized = service.buildRegistryProperties(stringTrue);
        assertFalse(sanitized.containsKey(DefaultSchemaService.INSECURE_SSL_PROPERTY));
        assertEquals("USER_INFO", sanitized.get("basic.auth.credentials.source"));
        assertEquals("u:p", sanitized.get("basic.auth.user.info"));

        KafkagenContext boolTrue = contextWithRegistry(
                Map.of(),
                Map.of(DefaultSchemaService.INSECURE_SSL_PROPERTY, Boolean.TRUE)
        );
        assertTrue(service.isInsecureSsl(boolTrue));
        assertTrue(service.buildRegistryProperties(boolTrue).isEmpty());

        KafkagenContext boolFalse = contextWithRegistry(
                Map.of(),
                Map.of(DefaultSchemaService.INSECURE_SSL_PROPERTY, "false")
        );
        assertFalse(service.isInsecureSsl(boolFalse));

        // Verify real CachedSchemaRegistryClient can be constructed with insecure SSL without throwing
        assertTrue(service.createClient(stringTrue) != null);
    }
}
