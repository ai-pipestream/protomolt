package ai.protomolt.proto.account.service;

import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggyTransportChoice;
import java.util.Map;
import java.util.Objects;

/**
 * Explicit outbox-event transport configuration for {@code account-service}. Supports
 * {@code off}, {@code kafka}, and native Apache {@code iggy} binary TCP with fail-fast
 * validation and zero silent fallback between brokers.
 *
 * @param choice the validated transport choice
 */
public record AccountOutboxConfig(IggyTransportChoice choice) {

    /** Environment variable explicitly selecting {@code off}, {@code kafka}, or {@code iggy}. */
    public static final String ENV_OUTBOX_TRANSPORT = "DOCUMENT_PLATFORM_ACCOUNT_OUTBOX_TRANSPORT";
    /** Environment variable for the Apache Iggy TCP server hostname or IP. */
    public static final String ENV_IGGY_HOST = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_HOST";
    /** Environment variable for the Apache Iggy TCP server port (default 8090). */
    public static final String ENV_IGGY_PORT = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_PORT";
    /** Environment variable for the Apache Iggy username. */
    public static final String ENV_IGGY_USERNAME = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_USERNAME";
    /** Environment variable for the Apache Iggy password. */
    public static final String ENV_IGGY_PASSWORD = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_PASSWORD";
    /** Environment variable for the Apache Iggy personal access token. */
    public static final String ENV_IGGY_TOKEN = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_TOKEN";
    /** Environment variable for the Apache Iggy stream name (default {@code protomolt}). */
    public static final String ENV_IGGY_STREAM = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_STREAM";
    /** Environment variable for the Apache Iggy account-events topic (default {@code account-events}). */
    public static final String ENV_IGGY_TOPIC = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_TOPIC";
    /** Environment variable enabling TLS on the Apache Iggy TCP connection (default {@code false}). */
    public static final String ENV_IGGY_TLS = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_TLS";
    /** Environment variable pointing to a PEM CA certificate file for Apache Iggy TLS. */
    public static final String ENV_IGGY_TLS_CA_FILE = "DOCUMENT_PLATFORM_ACCOUNT_IGGY_TLS_CA_FILE";

    private static final IggyTransportChoice.EnvSpec ENV_SPEC = new IggyTransportChoice.EnvSpec(
            ENV_OUTBOX_TRANSPORT,
            AccountServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS,
            new IggyTransportChoice.EndpointVars(
                    ENV_IGGY_HOST, ENV_IGGY_PORT, ENV_IGGY_STREAM, ENV_IGGY_TOPIC),
            new IggyTransportChoice.AuthVars(ENV_IGGY_USERNAME, ENV_IGGY_PASSWORD, ENV_IGGY_TOKEN),
            new IggyTransportChoice.TlsVars(ENV_IGGY_TLS, ENV_IGGY_TLS_CA_FILE));

    public AccountOutboxConfig {
        Objects.requireNonNull(choice, "choice");
    }

    /** Account eventing disabled. */
    public static AccountOutboxConfig off() {
        return new AccountOutboxConfig(new IggyTransportChoice.Off());
    }

    /** Account eventing over Apache Kafka. */
    public static AccountOutboxConfig kafka() {
        return new AccountOutboxConfig(new IggyTransportChoice.Kafka());
    }

    /** Account eventing over native Apache Iggy binary TCP. */
    public static AccountOutboxConfig iggy(IggyEndpointConfig endpoint, String topic) {
        return new AccountOutboxConfig(new IggyTransportChoice.Iggy(endpoint, topic));
    }

    /** Whether any outbox transport is enabled. */
    public boolean enabled() {
        return !(choice instanceof IggyTransportChoice.Off);
    }

    /** Whether Apache Kafka is selected. */
    public boolean kafkaEnabled() {
        return choice instanceof IggyTransportChoice.Kafka;
    }

    /** Whether native Apache Iggy is selected. */
    public boolean iggyEnabled() {
        return choice instanceof IggyTransportChoice.Iggy;
    }

    static AccountOutboxConfig fromEnvironment(
            Map<String, String> environment, boolean kafkaBootstrapPresent) {
        return new AccountOutboxConfig(IggyTransportChoice.resolve(
                environment,
                ENV_SPEC,
                AccountServiceConfig.DEFAULT_KAFKA_TOPIC,
                kafkaBootstrapPresent,
                false));
    }
}
