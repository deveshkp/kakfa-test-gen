package io.kafkagen.service;

import io.kafkagen.model.KafkagenConfig;
import io.kafkagen.model.KafkagenContext;

import java.nio.file.Path;
import java.util.List;

/**
 * Reads, persists, and switches named kafkagen configuration contexts.
 */
public interface ConfigManager {

    KafkagenConfig load();

    void save(KafkagenConfig config);

    List<KafkagenConfig.NamedContext> getContexts();

    String getCurrentContextName();

    /**
     * Resolves the currently active context. Implementations should apply any
     * global SSL settings from {@link KafkagenConfig} (such as
     * {@code truststore-location} and {@code insecure-ssl}) when needed by clients.
     */
    KafkagenContext getActiveContext();

    void useContext(String contextName);

    Path getConfigPath();
}
