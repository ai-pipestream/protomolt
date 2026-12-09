package ai.protomolt.proto.iggy;

import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Explicit event-transport selection ({@code off}, {@code kafka}, or {@code iggy}) shared across
 * ProtoMolt outbox relays. Fails fast at startup on unknown transport names, conflicting
 * Kafka and Iggy settings, or half-specified Iggy endpoints or credentials, with zero silent
 * fallback to Kafka.
 */
public sealed interface IggyTransportChoice
        permits IggyTransportChoice.Off, IggyTransportChoice.Kafka, IggyTransportChoice.Iggy {

    /** Transport value disabling eventing explicitly. */
    String TRANSPORT_OFF = "off";

    /** Transport value selecting Apache Kafka explicitly. */
    String TRANSPORT_KAFKA = "kafka";

    /** Transport value selecting Apache Iggy native binary TCP explicitly. */
    String TRANSPORT_IGGY = "iggy";

    /** Eventing disabled. */
    record Off() implements IggyTransportChoice {
    }

    /** Apache Kafka eventing selected. */
    record Kafka() implements IggyTransportChoice {
    }

    /**
     * Apache Iggy native TCP eventing selected.
     *
     * @param endpoint validated Iggy TCP endpoint and credentials
     * @param topic validated Iggy topic name
     */
    record Iggy(IggyEndpointConfig endpoint, String topic) implements IggyTransportChoice {
        public Iggy {
            Objects.requireNonNull(endpoint, "endpoint");
            topic = IggyEndpointConfig.validateIdentifier("topic", topic);
        }
    }

    /** Endpoint and destination environment variable names. */
    record EndpointVars(String hostVar, String portVar, String streamVar, String topicVar) {
        public EndpointVars {
            Objects.requireNonNull(hostVar, "hostVar");
            Objects.requireNonNull(portVar, "portVar");
            Objects.requireNonNull(streamVar, "streamVar");
            Objects.requireNonNull(topicVar, "topicVar");
        }
    }

    /** Authentication environment variable names. */
    record AuthVars(String usernameVar, String passwordVar, String tokenVar) {
        public AuthVars {
            Objects.requireNonNull(usernameVar, "usernameVar");
            Objects.requireNonNull(passwordVar, "passwordVar");
            Objects.requireNonNull(tokenVar, "tokenVar");
        }
    }

    /** TLS environment variable names. */
    record TlsVars(String tlsVar, String tlsCaFileVar) {
        public TlsVars {
            Objects.requireNonNull(tlsVar, "tlsVar");
            Objects.requireNonNull(tlsCaFileVar, "tlsCaFileVar");
        }
    }

    /**
     * Complete environment variable mapping for one service's outbox transport choice.
     *
     * @param transportVar environment variable selecting {@code off|kafka|iggy}
     * @param kafkaBootstrapVar environment variable holding Kafka bootstrap servers
     * @param endpoint Iggy host/port/stream/topic variable names
     * @param auth Iggy credential variable names
     * @param tls Iggy TLS variable names
     */
    record EnvSpec(
            String transportVar,
            String kafkaBootstrapVar,
            EndpointVars endpoint,
            AuthVars auth,
            TlsVars tls) {
        public EnvSpec {
            Objects.requireNonNull(transportVar, "transportVar");
            Objects.requireNonNull(kafkaBootstrapVar, "kafkaBootstrapVar");
            Objects.requireNonNull(endpoint, "endpoint");
            Objects.requireNonNull(auth, "auth");
            Objects.requireNonNull(tls, "tls");
        }

        List<String> allIggyVars() {
            return List.of(
                    endpoint.hostVar(),
                    endpoint.portVar(),
                    endpoint.streamVar(),
                    endpoint.topicVar(),
                    auth.usernameVar(),
                    auth.passwordVar(),
                    auth.tokenVar(),
                    tls.tlsVar(),
                    tls.tlsCaFileVar());
        }
    }

    /**
     * Resolves an explicit outbox transport choice from {@code environment}.
     *
     * @param environment environment snapshot
     * @param spec variable names for this service
     * @param defaultTopic default Iggy event topic when {@code spec.endpoint().topicVar()} is unset
     * @param kafkaBootstrapPresentForEvents whether Kafka bootstrap servers are set for eventing
     * @param rejectBlankPresentVars whether a present-but-blank variable fails fast
     * @return the validated transport choice
     */
    static IggyTransportChoice resolve(
            Map<String, String> environment,
            EnvSpec spec,
            String defaultTopic,
            boolean kafkaBootstrapPresentForEvents,
            boolean rejectBlankPresentVars) {
        Objects.requireNonNull(environment, "environment");
        Objects.requireNonNull(spec, "spec");
        IggyEndpointConfig.validateIdentifier("defaultTopic", defaultTopic);

        if (rejectBlankPresentVars) {
            rejectBlankIfPresent(environment, spec.transportVar());
            for (String varName : spec.allIggyVars()) {
                if (!varName.equals(spec.auth().passwordVar())) {
                    rejectBlankIfPresent(environment, varName);
                } else if (environment.containsKey(varName)
                        && (environment.get(varName) == null || environment.get(varName).isEmpty())) {
                    throw new IllegalArgumentException(varName + " must not be empty when set");
                }
            }
        }

        String firstIggyVar = firstPresentIggyVar(environment, spec);
        String rawTransport = trimToNull(environment.get(spec.transportVar()));
        if (rawTransport == null) {
            if (firstIggyVar != null) {
                throw new IllegalArgumentException(firstIggyVar + " requires explicit "
                        + spec.transportVar() + "=" + TRANSPORT_IGGY
                        + "; refusing implicit transport selection or fallback");
            }
            return kafkaBootstrapPresentForEvents ? new Kafka() : new Off();
        }

        String normalized = rawTransport.toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case TRANSPORT_OFF -> resolveOff(spec, firstIggyVar, kafkaBootstrapPresentForEvents);
            case TRANSPORT_KAFKA -> resolveKafka(spec, firstIggyVar, kafkaBootstrapPresentForEvents);
            case TRANSPORT_IGGY -> resolveIggy(
                    environment, spec, defaultTopic, kafkaBootstrapPresentForEvents);
            default -> throw new IllegalArgumentException(
                    spec.transportVar() + " must be one of off|kafka|iggy: " + rawTransport);
        };
    }

    private static IggyTransportChoice resolveOff(
            EnvSpec spec, String firstIggyVar, boolean kafkaBootstrapPresentForEvents) {
        if (firstIggyVar != null) {
            throw new IllegalArgumentException(
                    firstIggyVar + " conflicts with " + spec.transportVar() + "=" + TRANSPORT_OFF);
        }
        if (kafkaBootstrapPresentForEvents) {
            throw new IllegalArgumentException(spec.kafkaBootstrapVar() + " conflicts with "
                    + spec.transportVar() + "=" + TRANSPORT_OFF);
        }
        return new Off();
    }

    private static IggyTransportChoice resolveKafka(
            EnvSpec spec, String firstIggyVar, boolean kafkaBootstrapPresentForEvents) {
        if (firstIggyVar != null) {
            throw new IllegalArgumentException(firstIggyVar + " conflicts with "
                    + spec.transportVar() + "=" + TRANSPORT_KAFKA);
        }
        if (!kafkaBootstrapPresentForEvents) {
            throw new IllegalArgumentException(spec.kafkaBootstrapVar() + " is required when "
                    + spec.transportVar() + "=" + TRANSPORT_KAFKA);
        }
        return new Kafka();
    }

    private static IggyTransportChoice resolveIggy(
            Map<String, String> environment,
            EnvSpec spec,
            String defaultTopic,
            boolean kafkaBootstrapPresentForEvents) {
        if (kafkaBootstrapPresentForEvents) {
            throw new IllegalArgumentException(spec.kafkaBootstrapVar() + " conflicts with "
                    + spec.transportVar() + "=" + TRANSPORT_IGGY);
        }
        String host = trimToNull(environment.get(spec.endpoint().hostVar()));
        if (host == null) {
            throw new IllegalArgumentException(spec.endpoint().hostVar() + " is required when "
                    + spec.transportVar() + "=" + TRANSPORT_IGGY);
        }
        int port = parsePort(spec.endpoint().portVar(), environment.get(spec.endpoint().portVar()));
        IggyAuth auth = resolveAuth(environment, spec);
        String stream = trimToNull(environment.get(spec.endpoint().streamVar()));
        if (stream == null) {
            stream = IggyEndpointConfig.DEFAULT_STREAM;
        }
        String topic = trimToNull(environment.get(spec.endpoint().topicVar()));
        if (topic == null) {
            topic = defaultTopic;
        }
        IggyTlsConfig tls = resolveTls(environment, spec.tls());
        IggyEndpointConfig endpoint = new IggyEndpointConfig(host, port, auth, stream, tls);
        return new Iggy(endpoint, topic);
    }

    private static IggyAuth resolveAuth(Map<String, String> environment, EnvSpec spec) {
        String username = trimToNull(environment.get(spec.auth().usernameVar()));
        String rawPassword = environment.get(spec.auth().passwordVar());
        String password = rawPassword == null || rawPassword.isEmpty() ? null : rawPassword;
        String token = trimToNull(environment.get(spec.auth().tokenVar()));

        if (token != null) {
            if (username != null || password != null) {
                throw new IllegalArgumentException(spec.auth().tokenVar()
                        + " cannot be combined with " + spec.auth().usernameVar()
                        + " or " + spec.auth().passwordVar());
            }
            return IggyAuth.personalAccessToken(token);
        }
        if (username == null && password == null) {
            throw new IllegalArgumentException("Iggy authentication is required when "
                    + spec.transportVar() + "=" + TRANSPORT_IGGY + ": set "
                    + spec.auth().usernameVar() + " and " + spec.auth().passwordVar()
                    + ", or " + spec.auth().tokenVar());
        }
        if (username == null) {
            throw new IllegalArgumentException(spec.auth().usernameVar()
                    + " is required when " + spec.auth().passwordVar() + " is set");
        }
        if (password == null) {
            throw new IllegalArgumentException(spec.auth().passwordVar()
                    + " is required when " + spec.auth().usernameVar() + " is set");
        }
        return IggyAuth.usernamePassword(username, password);
    }

    private static IggyTlsConfig resolveTls(Map<String, String> environment, TlsVars tlsVars) {
        boolean enabled = parseStrictBoolean(tlsVars.tlsVar(), environment.get(tlsVars.tlsVar()), false);
        String caFile = trimToNull(environment.get(tlsVars.tlsCaFileVar()));
        if (caFile != null && !enabled) {
            throw new IllegalArgumentException(
                    tlsVars.tlsCaFileVar() + " requires " + tlsVars.tlsVar() + "=true");
        }
        return caFile != null
                ? IggyTlsConfig.withCaCertificate(Path.of(caFile))
                : (enabled ? IggyTlsConfig.systemTrust() : IggyTlsConfig.plaintext());
    }

    private static int parsePort(String varName, String raw) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return IggyEndpointConfig.DEFAULT_TCP_PORT;
        }
        final int parsed;
        try {
            parsed = Integer.parseInt(trimmed);
        } catch (NumberFormatException bad) {
            throw new IllegalArgumentException(varName + " must be an integer in 1..65535: " + raw, bad);
        }
        if (parsed < 1 || parsed > 65535) {
            throw new IllegalArgumentException(varName + " must be in 1..65535: " + parsed);
        }
        return parsed;
    }

    private static boolean parseStrictBoolean(String varName, String raw, boolean fallback) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return fallback;
        }
        return switch (trimmed.toLowerCase(Locale.ROOT)) {
            case "true", "1", "yes", "on" -> true;
            case "false", "0", "no", "off" -> false;
            default -> throw new IllegalArgumentException(
                    varName + " must be a boolean flag (true/false): " + raw);
        };
    }

    private static String firstPresentIggyVar(Map<String, String> environment, EnvSpec spec) {
        for (String varName : spec.allIggyVars()) {
            String value = environment.get(varName);
            if (value != null && !value.isBlank()) {
                return varName;
            }
        }
        return null;
    }

    private static void rejectBlankIfPresent(Map<String, String> environment, String varName) {
        if (environment.containsKey(varName)) {
            String value = environment.get(varName);
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(varName + " must not be blank when set");
            }
        }
    }

    private static String trimToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }
}
