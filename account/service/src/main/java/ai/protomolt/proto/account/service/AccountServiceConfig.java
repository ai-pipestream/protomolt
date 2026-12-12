package ai.protomolt.proto.account.service;

import ai.protomolt.proto.account.service.store.AccountStoreConfig;

/**
 * Everything account-service needs from the outside world, in one value
 * object — no framework configuration binding. Production uses
 * {@link #fromEnvironment()}; tests construct it directly against their
 * containers.
 *
 * @param grpcPort the gRPC listen port ({@code DOCUMENT_PLATFORM_ACCOUNT_GRPC_PORT},
 *        default 9091; 0 = ephemeral port, for tests that read it back from
 *        the started server)
 * @param store JDBC/pool/migration settings (the store module's own
 *        {@code DOCUMENT_PLATFORM_ACCOUNT_JDBC_URL} / _USERNAME / _PASSWORD /
 *        _POOL_SIZE environment contract; defaults to its own
 *        {@code accounts} database on local Postgres — account data never
 *        shares repo's schema)
 * @param repoGrpcTarget where repo-service's DriveService lives
 *        ({@code DOCUMENT_PLATFORM_REPO_GRPC_TARGET}, default
 *        {@code localhost:9090}, plaintext {@code host:port}); the
 *        {@code "inprocess:<name>"} prefix selects the gRPC in-process
 *        transport instead — the same-JVM embedding path the integration
 *        tests use against a stub repo
 * @param kafkaBootstrapServers Kafka bootstrap servers
 *        ({@code DOCUMENT_PLATFORM_ACCOUNT_KAFKA_BOOTSTRAP_SERVERS});
 *        null/blank = eventing off: no outbox writes, no relay, no producer
 * @param kafkaTopic the account-events topic
 *        ({@code DOCUMENT_PLATFORM_ACCOUNT_KAFKA_TOPIC}, default
 *        {@code "account-events"})
 * @param schemaRegistryUrl a Confluent-compatible schema registry for the
 *        relay's serde ({@code DOCUMENT_PLATFORM_ACCOUNT_SCHEMA_REGISTRY_URL});
 *        null/blank = registry-free: frames stamp schema id 0, which only
 *        protomolt consumers resolve. Setting it makes the relay stamp the
 *        registry-assigned id, so relayed records are resolvable by standard
 *        Confluent tooling (requires the AccountEvent subject registered
 *        under {@code <topic>-value})
 * @param lifecycleEnabled whether the background relay loop runs when
 *        {@link AccountServices#startLifecycle()} is called
 *        ({@code DOCUMENT_PLATFORM_ACCOUNT_LIFECYCLE_ENABLED}, default true)
 * @param relayIntervalMs idle pause between relay-drain iterations
 *        ({@code DOCUMENT_PLATFORM_ACCOUNT_RELAY_INTERVAL_MS}, default 5000);
 *        a non-empty drain loops again immediately, so this is the
 *        empty-outbox backoff
 * @param outbox explicit outbox event transport ({@code off}, {@code kafka}, or {@code iggy})
 */
public record AccountServiceConfig(
        int grpcPort,
        AccountStoreConfig store,
        String repoGrpcTarget,
        String kafkaBootstrapServers,
        String kafkaTopic,
        String schemaRegistryUrl,
        boolean lifecycleEnabled,
        long relayIntervalMs,
        AccountOutboxConfig outbox) {

    /** Compatibility constructor: derives outbox transport from Kafka bootstrap presence. */
    public AccountServiceConfig(
            int grpcPort,
            AccountStoreConfig store,
            String repoGrpcTarget,
            String kafkaBootstrapServers,
            String kafkaTopic,
            String schemaRegistryUrl,
            boolean lifecycleEnabled,
            long relayIntervalMs) {
        this(grpcPort, store, repoGrpcTarget, kafkaBootstrapServers, kafkaTopic,
                schemaRegistryUrl, lifecycleEnabled, relayIntervalMs, null);
    }

    /** Returns a copy of this configuration with an explicit outbox transport. */
    public AccountServiceConfig withOutbox(AccountOutboxConfig outboxConfig) {
        return new AccountServiceConfig(grpcPort, store, repoGrpcTarget, kafkaBootstrapServers,
                kafkaTopic, schemaRegistryUrl, lifecycleEnabled, relayIntervalMs, outboxConfig);
    }

    /** Environment variable for the gRPC listen port. */
    public static final String ENV_GRPC_PORT = "DOCUMENT_PLATFORM_ACCOUNT_GRPC_PORT";
    /** Environment variable for repo-service's gRPC target. */
    public static final String ENV_REPO_GRPC_TARGET = "DOCUMENT_PLATFORM_REPO_GRPC_TARGET";
    /** Environment variable for the Kafka bootstrap servers (unset = eventing off). */
    public static final String ENV_KAFKA_BOOTSTRAP_SERVERS =
            "DOCUMENT_PLATFORM_ACCOUNT_KAFKA_BOOTSTRAP_SERVERS";
    /** Environment variable for the account-events topic. */
    public static final String ENV_KAFKA_TOPIC = "DOCUMENT_PLATFORM_ACCOUNT_KAFKA_TOPIC";
    /**
     * Environment variable for the relay serde's Confluent-compatible schema registry
     * (unset = registry-free, frames stamp schema id 0).
     */
    public static final String ENV_SCHEMA_REGISTRY_URL =
            "DOCUMENT_PLATFORM_ACCOUNT_SCHEMA_REGISTRY_URL";
    /** Environment variable toggling the background relay loop. */
    public static final String ENV_LIFECYCLE_ENABLED = "DOCUMENT_PLATFORM_ACCOUNT_LIFECYCLE_ENABLED";
    /** Environment variable for the relay-drain idle interval in milliseconds. */
    public static final String ENV_RELAY_INTERVAL_MS = "DOCUMENT_PLATFORM_ACCOUNT_RELAY_INTERVAL_MS";

    static final int DEFAULT_GRPC_PORT = 9091;
    static final String DEFAULT_REPO_GRPC_TARGET = "localhost:9090";
    /** Default account-events topic. */
    public static final String DEFAULT_KAFKA_TOPIC = "account-events";
    static final boolean DEFAULT_LIFECYCLE_ENABLED = true;
    static final long DEFAULT_RELAY_INTERVAL_MS = 5000L;

    /**
     * Target prefix selecting the in-process transport for the repo-service
     * channel (same-JVM embedding and tests); anything else is a plaintext
     * {@code host:port}.
     */
    public static final String INPROCESS_TARGET_PREFIX = "inprocess:";

    public AccountServiceConfig {
        if (grpcPort < 0) {
            grpcPort = DEFAULT_GRPC_PORT;
        }
        if (store == null) {
            store = AccountStoreConfig.fromEnvironment();
        }
        if (repoGrpcTarget == null || repoGrpcTarget.isBlank()) {
            repoGrpcTarget = DEFAULT_REPO_GRPC_TARGET;
        }
        repoGrpcTarget = repoGrpcTarget.trim();
        kafkaBootstrapServers = blankToNull(kafkaBootstrapServers);
        if (kafkaTopic == null || kafkaTopic.isBlank()) {
            kafkaTopic = DEFAULT_KAFKA_TOPIC;
        }
        schemaRegistryUrl = blankToNull(schemaRegistryUrl);
        if (relayIntervalMs <= 0) {
            relayIntervalMs = DEFAULT_RELAY_INTERVAL_MS;
        }
        if (outbox == null) {
            outbox = kafkaBootstrapServers != null
                    ? AccountOutboxConfig.kafka()
                    : AccountOutboxConfig.off();
        } else {
            if (outbox.kafkaEnabled() && kafkaBootstrapServers == null) {
                throw new IllegalArgumentException(ENV_KAFKA_BOOTSTRAP_SERVERS
                        + " is required when " + AccountOutboxConfig.ENV_OUTBOX_TRANSPORT
                        + "=kafka");
            }
            if (!outbox.kafkaEnabled() && kafkaBootstrapServers != null) {
                throw new IllegalArgumentException(ENV_KAFKA_BOOTSTRAP_SERVERS
                        + " conflicts with outbox choice " + outbox.choice());
            }
        }
    }

    /**
     * Whether Kafka eventing is selected.
     *
     * @return true when Kafka eventing is configured
     */
    public boolean kafkaEnabled() {
        return outbox.kafkaEnabled();
    }

    /** Whether native Apache Iggy eventing is selected. */
    public boolean iggyEnabled() {
        return outbox.iggyEnabled();
    }

    /** Whether any outbox eventing transport (Kafka or Apache Iggy) is enabled. */
    public boolean eventingEnabled() {
        return outbox.enabled();
    }

    /**
     * Whether the repo target names an in-process server
     * ({@code "inprocess:<name>"}) rather than a plaintext
     * {@code host:port}.
     *
     * @return true for the in-process transport
     */
    public boolean repoTargetIsInProcess() {
        return repoGrpcTarget.startsWith(INPROCESS_TARGET_PREFIX);
    }

    /**
     * The repo target without the {@code "inprocess:"} prefix (the in-process
     * server name when {@link #repoTargetIsInProcess()}, else the
     * {@code host:port} unchanged).
     *
     * @return the transport-specific target
     */
    public String repoTargetName() {
        return repoTargetIsInProcess()
                ? repoGrpcTarget.substring(INPROCESS_TARGET_PREFIX.length())
                : repoGrpcTarget;
    }

    /**
     * Build the config from the process environment, using the
     * {@code DOCUMENT_PLATFORM_*} variables documented on this record.
     *
     * @return the resolved config
     */
    public static AccountServiceConfig fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    /** Resolves an account-service configuration from an explicit environment snapshot. */
    public static AccountServiceConfig fromEnvironment(java.util.Map<String, String> environment) {
        String kafkaBootstrap = blankToNull(environment.get(ENV_KAFKA_BOOTSTRAP_SERVERS));
        return new AccountServiceConfig(
                parseIntOrDefault(ENV_GRPC_PORT, environment.get(ENV_GRPC_PORT), DEFAULT_GRPC_PORT),
                AccountStoreConfig.fromEnvironment(),
                mapOrDefault(environment, ENV_REPO_GRPC_TARGET, DEFAULT_REPO_GRPC_TARGET),
                kafkaBootstrap,
                mapOrDefault(environment, ENV_KAFKA_TOPIC, DEFAULT_KAFKA_TOPIC),
                environment.get(ENV_SCHEMA_REGISTRY_URL),
                parseBoolOrDefault(ENV_LIFECYCLE_ENABLED, environment.get(ENV_LIFECYCLE_ENABLED),
                        DEFAULT_LIFECYCLE_ENABLED),
                parseLongOrDefault(ENV_RELAY_INTERVAL_MS, environment.get(ENV_RELAY_INTERVAL_MS),
                        DEFAULT_RELAY_INTERVAL_MS),
                AccountOutboxConfig.fromEnvironment(environment, kafkaBootstrap != null));
    }

    private static String mapOrDefault(
            java.util.Map<String, String> environment, String name, String fallback) {
        String value = environment.get(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    /** {@code fallback} when unset or blank; a malformed value is refused naming {@code name}. */
    static int parseIntOrDefault(String name, String value, int fallback) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer: " + value, e);
        }
    }

    /** {@code fallback} when unset or blank; a malformed value is refused naming {@code name}. */
    static long parseLongOrDefault(String name, String value, long fallback) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer: " + value, e);
        }
    }

    /** Strict boolean: unset/blank keeps the default, anything else must be a recognized form. */
    static boolean parseBoolOrDefault(String name, String value, boolean fallback) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        String v = value.trim().toLowerCase(java.util.Locale.ROOT);
        if (v.equals("true") || v.equals("1")) {
            return true;
        }
        if (v.equals("false") || v.equals("0")) {
            return false;
        }
        throw new IllegalArgumentException(name + " must be true/false or 1/0: " + value);
    }
}
