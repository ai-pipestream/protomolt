package ai.protomolt.proto.jobs.service;

import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggyTransportChoice;
import java.util.Map;
import java.util.Objects;

/**
 * Explicit lifecycle-event outbox transport configuration for workflow runs. Supports
 * {@code off}, {@code kafka}, and native Apache {@code iggy} binary TCP with fail-fast
 * validation and zero silent fallback between brokers.
 *
 * @param choice the validated transport choice
 */
public record WorkflowRunsOutboxConfig(IggyTransportChoice choice) {

    /** Environment variable explicitly selecting {@code off}, {@code kafka}, or {@code iggy}. */
    public static final String ENV_EVENTS_TRANSPORT = "PROTOMOLT_JOBS_EVENTS_TRANSPORT";
    /** Environment variable for the Kafka bootstrap servers used by jobs. */
    public static final String ENV_JOBS_KAFKA = "PROTOMOLT_JOBS_KAFKA";
    /** Environment variable for the Apache Iggy TCP server hostname or IP. */
    public static final String ENV_IGGY_HOST = "PROTOMOLT_JOBS_IGGY_HOST";
    /** Environment variable for the Apache Iggy TCP server port (default 8090). */
    public static final String ENV_IGGY_PORT = "PROTOMOLT_JOBS_IGGY_PORT";
    /** Environment variable for the Apache Iggy username. */
    public static final String ENV_IGGY_USERNAME = "PROTOMOLT_JOBS_IGGY_USERNAME";
    /** Environment variable for the Apache Iggy password. */
    public static final String ENV_IGGY_PASSWORD = "PROTOMOLT_JOBS_IGGY_PASSWORD";
    /** Environment variable for the Apache Iggy personal access token. */
    public static final String ENV_IGGY_TOKEN = "PROTOMOLT_JOBS_IGGY_TOKEN";
    /** Environment variable for the Apache Iggy stream name (default {@code protomolt}). */
    public static final String ENV_IGGY_STREAM = "PROTOMOLT_JOBS_IGGY_STREAM";
    /** Environment variable for the Apache Iggy events topic (default {@code workflow-run-events}). */
    public static final String ENV_IGGY_TOPIC = "PROTOMOLT_JOBS_IGGY_TOPIC";
    /** Environment variable enabling TLS on the Apache Iggy TCP connection (default {@code false}). */
    public static final String ENV_IGGY_TLS = "PROTOMOLT_JOBS_IGGY_TLS";
    /** Environment variable pointing to a PEM CA certificate file for Apache Iggy TLS. */
    public static final String ENV_IGGY_TLS_CA_FILE = "PROTOMOLT_JOBS_IGGY_TLS_CA_FILE";

    private static final IggyTransportChoice.EnvSpec ENV_SPEC = new IggyTransportChoice.EnvSpec(
            ENV_EVENTS_TRANSPORT,
            ENV_JOBS_KAFKA,
            new IggyTransportChoice.EndpointVars(
                    ENV_IGGY_HOST, ENV_IGGY_PORT, ENV_IGGY_STREAM, ENV_IGGY_TOPIC),
            new IggyTransportChoice.AuthVars(ENV_IGGY_USERNAME, ENV_IGGY_PASSWORD, ENV_IGGY_TOKEN),
            new IggyTransportChoice.TlsVars(ENV_IGGY_TLS, ENV_IGGY_TLS_CA_FILE));

    public WorkflowRunsOutboxConfig {
        Objects.requireNonNull(choice, "choice");
    }

    /** Lifecycle event relay disabled. */
    public static WorkflowRunsOutboxConfig off() {
        return new WorkflowRunsOutboxConfig(new IggyTransportChoice.Off());
    }

    /** Lifecycle event relay over Apache Kafka. */
    public static WorkflowRunsOutboxConfig kafka() {
        return new WorkflowRunsOutboxConfig(new IggyTransportChoice.Kafka());
    }

    /** Lifecycle event relay over native Apache Iggy binary TCP. */
    public static WorkflowRunsOutboxConfig iggy(IggyEndpointConfig endpoint, String topic) {
        return new WorkflowRunsOutboxConfig(new IggyTransportChoice.Iggy(endpoint, topic));
    }

    /** Whether any lifecycle-event relay transport is enabled. */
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

    /** Resolves the workflow-run outbox transport choice from {@code environment}. */
    public static WorkflowRunsOutboxConfig fromEnvironment(
            Map<String, String> environment, boolean kafkaBootstrapForEvents) {
        return new WorkflowRunsOutboxConfig(IggyTransportChoice.resolve(
                environment,
                ENV_SPEC,
                WorkflowRunsConfig.DEFAULT_EVENTS_TOPIC,
                kafkaBootstrapForEvents,
                false));
    }
}
