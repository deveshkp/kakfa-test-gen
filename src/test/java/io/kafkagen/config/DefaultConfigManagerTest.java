package io.kafkagen.config;

import io.kafkagen.model.KafkagenConfig;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultConfigManagerTest {

    private static final String SAMPLE_YAML = """
            kafkagen:
              truststore-location: /etc/ssl/truststore.p12
              insecure-ssl: true
              current-context: dev
              contexts:
                - name: dev
                  context:
                    bootstrap-servers: localhost:9092
                    security-protocol: SASL_SSL
                    sasl-mechanism: SCRAM-SHA-512
                    sasl-jaas-config: >
                      org.apache.kafka.common.security.scram.ScramLoginModule required username="u" password="p";
                    kafka-properties:
                      client.id: custom-client
                    registry-url: http://localhost:8081
                    registry-properties:
                      basic.auth.credentials.source: USER_INFO
                      basic.auth.user.info: user:pass
                    group-id-prefix: dev-group
                - name: local
                  context:
                    bootstrap-servers: 127.0.0.1:9092
                    security-protocol: PLAINTEXT
                    kafka-properties:
                      ssl.truststore.location: /override/truststore.p12
                      kafkagen.insecure.ssl: "false"
            """;

    @TempDir
    Path tempDir;

    @Test
    void loadsListFormatYamlAndPropagatesSslProperties() throws IOException {
        Path configFile = tempDir.resolve("config.yml");
        Files.writeString(configFile, SAMPLE_YAML);

        DefaultConfigManager manager = new DefaultConfigManager(configFile, Map.of());
        assertEquals(configFile, manager.getConfigPath());
        assertEquals("dev", manager.getCurrentContextName());
        assertEquals(2, manager.getContexts().size());
        assertEquals("dev", manager.getContexts().get(0).name());
        assertEquals("local", manager.getContexts().get(1).name());

        KafkagenContext active = manager.getActiveContext();
        assertEquals("localhost:9092", active.bootstrapServers());
        assertEquals("SASL_SSL", active.securityProtocol());
        assertEquals("SCRAM-SHA-512", active.saslMechanism());
        assertTrue(active.saslJaasConfig().contains("ScramLoginModule"));
        assertEquals("custom-client", active.kafkaProperties().get("client.id"));
        assertEquals("/etc/ssl/truststore.p12", active.kafkaProperties().get("ssl.truststore.location"));
        assertEquals("true", active.kafkaProperties().get("kafkagen.insecure.ssl"));
        assertEquals("USER_INFO", active.registryProperties().get("basic.auth.credentials.source"));
        assertEquals("/etc/ssl/truststore.p12", active.registryProperties().get("ssl.truststore.location"));
        assertEquals("true", active.registryProperties().get("kafkagen.insecure.ssl"));
        assertEquals("dev-group", active.groupIdPrefix());

        // Saved YAML file must not be mutated with propagated SSL keys
        String rawOnDisk = Files.readString(configFile);
        assertEquals(SAMPLE_YAML, rawOnDisk);
    }

    @Test
    void contextLevelSslPropertiesTakePrecedenceOverGlobals() throws IOException {
        Path configFile = tempDir.resolve("config.yml");
        Files.writeString(configFile, SAMPLE_YAML.replace("current-context: dev", "current-context: local"));

        DefaultConfigManager manager = new DefaultConfigManager(configFile, Map.of());
        KafkagenContext active = manager.getActiveContext();
        assertEquals("/override/truststore.p12", active.kafkaProperties().get("ssl.truststore.location"));
        assertEquals("false", active.kafkaProperties().get("kafkagen.insecure.ssl"));
        // Registry properties still inherit globals when absent
        assertEquals("/etc/ssl/truststore.p12", active.registryProperties().get("ssl.truststore.location"));
        assertEquals("true", active.registryProperties().get("kafkagen.insecure.ssl"));
    }

    @Test
    void supportsRawYamlEnvOverrideAndRejectsSave() {
        DefaultConfigManager manager = new DefaultConfigManager(
                tempDir.resolve("unused.yml"),
                Map.of(DefaultConfigManager.ENV_KAFKAGEN_CONFIG, SAMPLE_YAML)
        );

        KafkagenContext active = manager.getActiveContext();
        assertEquals("localhost:9092", active.bootstrapServers());
        assertEquals("dev", manager.getCurrentContextName());

        KafkagenConfig loaded = manager.load();
        KafkagenException saveEx = assertThrows(KafkagenException.class, () -> manager.save(loaded));
        assertTrue(saveEx.getMessage().contains("KAFKAGEN_CONFIG"));

        KafkagenException useEx = assertThrows(KafkagenException.class, () -> manager.useContext("local"));
        assertTrue(useEx.getMessage().contains("KAFKAGEN_CONFIG"));
    }

    @Test
    void supportsExistingFilePathInKafkagenConfigEnvVar() throws IOException {
        Path configFile = tempDir.resolve("env-file.yml");
        Files.writeString(configFile, SAMPLE_YAML);

        DefaultConfigManager manager = new DefaultConfigManager(
                tempDir.resolve("unused.yml"),
                Map.of(DefaultConfigManager.ENV_KAFKAGEN_CONFIG, configFile.toString())
        );

        assertEquals("localhost:9092", manager.getActiveContext().bootstrapServers());
        assertThrows(KafkagenException.class, () -> manager.useContext("local"));
    }

    @Test
    void rejectsInvalidYamlInKafkagenConfigEnvVar() {
        DefaultConfigManager manager = new DefaultConfigManager(
                tempDir.resolve("unused.yml"),
                Map.of(DefaultConfigManager.ENV_KAFKAGEN_CONFIG, "kafkagen: [unclosed")
        );

        KafkagenException ex = assertThrows(KafkagenException.class, manager::load);
        assertTrue(ex.getMessage().contains("KAFKAGEN_CONFIG"));
    }

    @Test
    void resolvesKafkagenHomeWithYmlPrimaryAndYamlFallback() throws IOException {
        Path homeDir = tempDir.resolve("home");
        Path cfgDir = homeDir.resolve(".kafkagen");
        Files.createDirectories(cfgDir);

        Path yamlFallback = cfgDir.resolve("config.yaml");
        Files.writeString(yamlFallback, SAMPLE_YAML);

        DefaultConfigManager fallbackManager = new DefaultConfigManager(
                null, Map.of(DefaultConfigManager.ENV_KAFKAGEN_HOME, homeDir.toString())
        );
        assertEquals(yamlFallback, fallbackManager.getConfigPath());
        assertEquals("dev", fallbackManager.getCurrentContextName());

        Path ymlPrimary = cfgDir.resolve("config.yml");
        Files.writeString(ymlPrimary, SAMPLE_YAML.replace("current-context: dev", "current-context: local"));

        DefaultConfigManager primaryManager = new DefaultConfigManager(
                null, Map.of(DefaultConfigManager.ENV_KAFKAGEN_HOME, homeDir.toString())
        );
        assertEquals(ymlPrimary, primaryManager.getConfigPath());
        assertEquals("local", primaryManager.getCurrentContextName());
    }

    @Test
    void validatesMissingFileAndMissingRootSection() throws IOException {
        Path missing = tempDir.resolve("missing.yml");
        DefaultConfigManager missingManager = new DefaultConfigManager(missing, Map.of());
        assertThrows(KafkagenException.class, missingManager::load);

        Path bad = tempDir.resolve("bad.yml");
        Files.writeString(bad, "other: true\n");
        DefaultConfigManager badManager = new DefaultConfigManager(bad, Map.of());
        KafkagenException ex = assertThrows(KafkagenException.class, badManager::load);
        assertTrue(ex.getMessage().contains("kafkagen"));
    }

    @Test
    void validatesMissingContextBootstrapServersAndSaslMechanism() throws IOException {
        Path noCurrent = tempDir.resolve("no-current.yml");
        Files.writeString(noCurrent, """
                kafkagen:
                  contexts:
                    - name: dev
                      context:
                        bootstrap-servers: localhost:9092
                """);
        assertNull(new DefaultConfigManager(noCurrent, Map.of()).getCurrentContextName());
        assertThrows(KafkagenException.class, () -> new DefaultConfigManager(noCurrent, Map.of()).getActiveContext());

        Path unknownCurrent = tempDir.resolve("unknown-current.yml");
        Files.writeString(unknownCurrent, """
                kafkagen:
                  current-context: prod
                  contexts:
                    - name: dev
                      context:
                        bootstrap-servers: localhost:9092
                """);
        KafkagenException unknownEx = assertThrows(
                KafkagenException.class,
                () -> new DefaultConfigManager(unknownCurrent, Map.of()).getActiveContext()
        );
        assertTrue(unknownEx.getMessage().contains("dev"));

        Path noBootstrap = tempDir.resolve("no-bootstrap.yml");
        Files.writeString(noBootstrap, """
                kafkagen:
                  current-context: dev
                  contexts:
                    - name: dev
                      context:
                        security-protocol: PLAINTEXT
                """);
        KafkagenException bootstrapEx = assertThrows(
                KafkagenException.class,
                () -> new DefaultConfigManager(noBootstrap, Map.of()).getActiveContext()
        );
        assertTrue(bootstrapEx.getMessage().contains("bootstrap-servers"));

        Path missingSasl = tempDir.resolve("missing-sasl.yml");
        Files.writeString(missingSasl, """
                kafkagen:
                  current-context: dev
                  contexts:
                    - name: dev
                      context:
                        bootstrap-servers: localhost:9092
                        security-protocol: SASL_SSL
                """);
        KafkagenException saslEx = assertThrows(
                KafkagenException.class,
                () -> new DefaultConfigManager(missingSasl, Map.of()).getActiveContext()
        );
        assertTrue(saslEx.getMessage().contains("sasl-mechanism"));
    }

    @Test
    void useContextPersistsAndRejectsInvalidNames() throws IOException {
        Path configFile = tempDir.resolve("config.yml");
        Files.writeString(configFile, SAMPLE_YAML);

        DefaultConfigManager manager = new DefaultConfigManager(configFile, Map.of());
        manager.useContext("local");

        DefaultConfigManager reloaded = new DefaultConfigManager(configFile, Map.of());
        assertEquals("local", reloaded.getCurrentContextName());
        assertEquals(2, reloaded.getContexts().size());
        assertEquals("/etc/ssl/truststore.p12", reloaded.load().truststoreLocation());
        assertTrue(reloaded.load().isInsecureSsl());

        assertThrows(KafkagenException.class, () -> manager.useContext("does-not-exist"));
        KafkagenException blankEx = assertThrows(KafkagenException.class, () -> manager.useContext("  "));
        assertEquals(2, blankEx.getExitCode());
    }

    @Test
    void saveCreatesParentDirectoriesWithoutDocStartMarker() throws IOException {
        Path nested = tempDir.resolve("a/b/c/config.yml");
        DefaultConfigManager manager = new DefaultConfigManager(nested, Map.of());

        KafkagenConfig config = new KafkagenConfig(
                null,
                false,
                "dev",
                List.of(new KafkagenConfig.NamedContext(
                        "dev",
                        new KafkagenContext(
                                "localhost:9092",
                                "PLAINTEXT",
                                null,
                                null,
                                Map.of(),
                                "http://localhost:8081",
                                Map.of(),
                                "grp"
                        )
                ))
        );
        manager.save(config);

        assertTrue(Files.exists(nested));
        String content = Files.readString(nested);
        assertFalse(content.startsWith("---"));
        assertEquals("dev", manager.getCurrentContextName());
        assertEquals("localhost:9092", manager.getActiveContext().bootstrapServers());
        assertFalse(manager.getActiveContext().kafkaProperties().containsKey("kafkagen.insecure.ssl"));
    }
}
