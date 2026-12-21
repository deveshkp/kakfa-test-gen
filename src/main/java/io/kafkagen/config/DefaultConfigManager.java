package io.kafkagen.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import io.kafkagen.model.KafkagenConfig;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.service.ConfigManager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Default {@link ConfigManager} supporting {@code ~/.kafkagen/config.yml} (with {@code config.yaml}
 * fallback), {@code KAFKAGEN_HOME}, and raw YAML {@code KAFKAGEN_CONFIG} environment override.
 */
public class DefaultConfigManager implements ConfigManager {

    public static final String ENV_KAFKAGEN_CONFIG = "KAFKAGEN_CONFIG";
    public static final String ENV_KAFKAGEN_HOME = "KAFKAGEN_HOME";
    public static final String PROP_TRUSTSTORE_LOCATION = "ssl.truststore.location";
    public static final String PROP_INSECURE_SSL = "kafkagen.insecure.ssl";

    private static final String CONFIG_DIR_NAME = ".kafkagen";
    private static final String DEFAULT_CONFIG_FILE = "config.yml";
    private static final String FALLBACK_CONFIG_FILE = "config.yaml";

    private final Path configPath;
    private final Map<String, String> env;
    private final ObjectMapper yamlMapper;

    public DefaultConfigManager() {
        this(null, System.getenv());
    }

    public DefaultConfigManager(Path configPath, Map<String, String> env) {
        this.env = env == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(env));
        this.configPath = configPath != null ? configPath : resolveDefaultConfigPath(this.env);
        this.yamlMapper = YAMLMapper.builder()
                .disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER)
                .enable(YAMLGenerator.Feature.MINIMIZE_QUOTES)
                .enable(YAMLGenerator.Feature.INDENT_ARRAYS_WITH_INDICATOR)
                .build();
    }

    @Override
    public KafkagenConfig load() {
        String envConfig = getEnvOverride();
        if (envConfig != null) {
            return loadFromEnvOverride(envConfig);
        }
        if (!Files.exists(configPath) || !Files.isRegularFile(configPath)) {
            throw new KafkagenException(
                    "Configuration file not found: " + configPath
                            + ". Create it or set the " + ENV_KAFKAGEN_CONFIG + " environment variable."
            );
        }
        try {
            String content = Files.readString(configPath, StandardCharsets.UTF_8);
            return parseConfig(content, configPath.toString());
        } catch (IOException e) {
            throw new KafkagenException("Failed to read configuration file '" + configPath + "': " + e.getMessage(), e);
        }
    }

    @Override
    public void save(KafkagenConfig config) {
        Objects.requireNonNull(config, "config must not be null");
        if (getEnvOverride() != null) {
            throw new KafkagenException(
                    "Cannot save configuration while " + ENV_KAFKAGEN_CONFIG
                            + " environment variable is set. Unset " + ENV_KAFKAGEN_CONFIG
                            + " to modify '" + configPath + "'."
            );
        }
        try {
            Path parent = configPath.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            String yaml = yamlMapper.writeValueAsString(config);
            Files.writeString(configPath, yaml, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new KafkagenException("Failed to save configuration to '" + configPath + "': " + e.getMessage(), e);
        }
    }

    @Override
    public List<KafkagenConfig.NamedContext> getContexts() {
        return load().contexts();
    }

    @Override
    public String getCurrentContextName() {
        return load().currentContext();
    }

    @Override
    public KafkagenContext getActiveContext() {
        KafkagenConfig config = load();
        String currentName = config.currentContext();
        String source = describeSource();

        if (currentName == null || currentName.isBlank()) {
            throw new KafkagenException(
                    "No current-context is set in " + source + ". Run 'kafkagen config use-context <name>'."
            );
        }

        KafkagenConfig.NamedContext named = config.findContext(currentName)
                .orElseThrow(() -> new KafkagenException(
                        "Current context '" + currentName + "' not found in " + source
                                + formatAvailableContexts(config)
                ));

        KafkagenContext ctx = named.context();
        if (ctx == null) {
            throw new KafkagenException(
                    "Context '" + currentName + "' in " + source + " has no 'context' definition."
            );
        }
        if (ctx.bootstrapServers() == null || ctx.bootstrapServers().isBlank()) {
            throw new KafkagenException(
                    "Context '" + currentName + "' is missing required 'bootstrap-servers'."
            );
        }
        if (ctx.securityProtocol() != null
                && ctx.securityProtocol().toUpperCase(Locale.ROOT).contains("SASL")
                && (ctx.saslMechanism() == null || ctx.saslMechanism().isBlank())) {
            throw new KafkagenException(
                    "Context '" + currentName + "' specifies security-protocol '" + ctx.securityProtocol()
                            + "' but is missing required 'sasl-mechanism'."
            );
        }

        return applyGlobalSslProperties(config, ctx);
    }

    @Override
    public void useContext(String contextName) {
        if (contextName == null || contextName.isBlank()) {
            throw new KafkagenException(2, "Context name must not be empty.");
        }
        if (getEnvOverride() != null) {
            throw new KafkagenException(
                    "Cannot switch contexts while " + ENV_KAFKAGEN_CONFIG
                            + " environment variable is set. Unset " + ENV_KAFKAGEN_CONFIG
                            + " to modify '" + configPath + "'."
            );
        }
        KafkagenConfig config = load();
        if (config.findContext(contextName).isEmpty()) {
            throw new KafkagenException(
                    "Context '" + contextName + "' not found in " + configPath
                            + formatAvailableContexts(config)
            );
        }
        save(config.withCurrentContext(contextName));
    }

    @Override
    public Path getConfigPath() {
        return configPath;
    }

    private KafkagenConfig loadFromEnvOverride(String envValue) {
        if (!envValue.contains("\n") && !envValue.contains("\r")) {
            Path maybeFile = resolveExistingFile(envValue.trim());
            if (maybeFile != null) {
                try {
                    String content = Files.readString(maybeFile, StandardCharsets.UTF_8);
                    return parseConfig(content, maybeFile + " (via " + ENV_KAFKAGEN_CONFIG + ")");
                } catch (IOException e) {
                    throw new KafkagenException(
                            "Failed to read configuration file '" + maybeFile + "' referenced by "
                                    + ENV_KAFKAGEN_CONFIG + ": " + e.getMessage(),
                            e
                    );
                }
            }
        }
        return parseConfig(envValue, ENV_KAFKAGEN_CONFIG + " environment variable");
    }

    private KafkagenConfig parseConfig(String yamlContent, String source) {
        if (yamlContent == null || yamlContent.isBlank()) {
            throw new KafkagenException("Configuration from " + source + " is empty.");
        }
        try {
            KafkagenConfig config = yamlMapper.readValue(yamlContent, KafkagenConfig.class);
            if (config == null || config.kafkagen() == null) {
                throw new KafkagenException(
                        "Invalid configuration from " + source + ": missing top-level 'kafkagen' section."
                );
            }
            return config;
        } catch (IOException e) {
            throw new KafkagenException(
                    "Failed to parse YAML configuration from " + source + ": " + e.getMessage(), e
            );
        }
    }

    private KafkagenContext applyGlobalSslProperties(KafkagenConfig config, KafkagenContext ctx) {
        boolean hasTruststore = config.truststoreLocation() != null && !config.truststoreLocation().isBlank();
        boolean insecureSsl = config.isInsecureSsl();
        if (!hasTruststore && !insecureSsl) {
            return ctx;
        }

        Map<String, Object> kafkaProps = new LinkedHashMap<>(ctx.kafkaProperties());
        Map<String, Object> registryProps = new LinkedHashMap<>(ctx.registryProperties());

        if (hasTruststore) {
            String truststore = config.truststoreLocation().trim();
            kafkaProps.putIfAbsent(PROP_TRUSTSTORE_LOCATION, truststore);
            registryProps.putIfAbsent(PROP_TRUSTSTORE_LOCATION, truststore);
        }
        if (insecureSsl) {
            kafkaProps.putIfAbsent(PROP_INSECURE_SSL, "true");
            registryProps.putIfAbsent(PROP_INSECURE_SSL, "true");
        }

        return new KafkagenContext(
                ctx.bootstrapServers(),
                ctx.securityProtocol(),
                ctx.saslMechanism(),
                ctx.saslJaasConfig(),
                kafkaProps,
                ctx.registryUrl(),
                registryProps,
                ctx.groupIdPrefix()
        );
    }

    private String getEnvOverride() {
        String value = env.get(ENV_KAFKAGEN_CONFIG);
        return (value == null || value.isBlank()) ? null : value;
    }

    private String describeSource() {
        return getEnvOverride() != null ? ENV_KAFKAGEN_CONFIG + " environment variable" : configPath.toString();
    }

    private static String formatAvailableContexts(KafkagenConfig config) {
        List<KafkagenConfig.NamedContext> contexts = config.contexts();
        if (contexts.isEmpty()) {
            return ". No contexts are defined.";
        }
        String names = contexts.stream()
                .map(KafkagenConfig.NamedContext::name)
                .filter(Objects::nonNull)
                .collect(Collectors.joining(", "));
        return ". Available contexts: " + names;
    }

    private static Path resolveDefaultConfigPath(Map<String, String> env) {
        String homeOverride = env.get(ENV_KAFKAGEN_HOME);
        Path baseDir = (homeOverride != null && !homeOverride.isBlank())
                ? Path.of(homeOverride.trim(), CONFIG_DIR_NAME)
                : Path.of(System.getProperty("user.home"), CONFIG_DIR_NAME);

        Path primary = baseDir.resolve(DEFAULT_CONFIG_FILE);
        if (Files.exists(primary)) {
            return primary;
        }
        Path fallback = baseDir.resolve(FALLBACK_CONFIG_FILE);
        if (Files.exists(fallback)) {
            return fallback;
        }
        return primary;
    }

    private static Path resolveExistingFile(String candidate) {
        if (candidate.isEmpty()) {
            return null;
        }
        try {
            Path path = Path.of(candidate);
            return Files.isRegularFile(path) ? path : null;
        } catch (InvalidPathException ignored) {
            return null;
        }
    }
}
