package ai.protomolt.proto.iggy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link IggyTransportChoice}: explicit transport selection, zero silent
 * fallback to Kafka, and fail-fast startup rejection of unknown, conflicting, or
 * half-specified configurations.
 */
class IggyTransportChoiceTest {

    private static final IggyTransportChoice.EnvSpec SPEC = new IggyTransportChoice.EnvSpec(
            "TEST_OUTBOX_TRANSPORT",
            "TEST_KAFKA_BOOTSTRAP_SERVERS",
            new IggyTransportChoice.EndpointVars(
                    "TEST_IGGY_HOST", "TEST_IGGY_PORT", "TEST_IGGY_STREAM", "TEST_IGGY_TOPIC"),
            new IggyTransportChoice.AuthVars(
                    "TEST_IGGY_USERNAME", "TEST_IGGY_PASSWORD", "TEST_IGGY_TOKEN"),
            new IggyTransportChoice.TlsVars("TEST_IGGY_TLS", "TEST_IGGY_TLS_CA_FILE"));

    @Test
    void preservesExistingKafkaAndOffBehaviorWhenNoIggyVariablesAreSet() {
        assertThat(resolve(Map.of(), false)).isInstanceOf(IggyTransportChoice.Off.class);
        assertThat(resolve(Map.of(), true)).isInstanceOf(IggyTransportChoice.Kafka.class);
        assertThat(resolve(Map.of("TEST_OUTBOX_TRANSPORT", " kafka "), true))
                .isInstanceOf(IggyTransportChoice.Kafka.class);
        assertThat(resolve(Map.of("TEST_OUTBOX_TRANSPORT", "OFF"), false))
                .isInstanceOf(IggyTransportChoice.Off.class);
    }

    @Test
    void resolvesCompleteIggyUsernamePasswordAndTokenConfigurations() {
        IggyTransportChoice choice = resolve(
                Map.of(
                        "TEST_OUTBOX_TRANSPORT", "iggy",
                        "TEST_IGGY_HOST", "iggy.internal",
                        "TEST_IGGY_PORT", "8090",
                        "TEST_IGGY_USERNAME", "iggy-app",
                        "TEST_IGGY_PASSWORD", "super-secret",
                        "TEST_IGGY_STREAM", "events",
                        "TEST_IGGY_TOPIC", "custom-events"),
                false);
        assertThat(choice).isInstanceOf(IggyTransportChoice.Iggy.class);
        IggyTransportChoice.Iggy iggy = (IggyTransportChoice.Iggy) choice;
        assertThat(iggy.endpoint().host()).isEqualTo("iggy.internal");
        assertThat(iggy.endpoint().port()).isEqualTo(8090);
        assertThat(iggy.endpoint().stream()).isEqualTo("events");
        assertThat(iggy.topic()).isEqualTo("custom-events");
        assertThat(iggy.toString()).doesNotContain("super-secret");

        IggyTransportChoice patChoice = resolve(
                Map.of(
                        "TEST_OUTBOX_TRANSPORT", "IGGY",
                        "TEST_IGGY_HOST", "127.0.0.1",
                        "TEST_IGGY_TOKEN", "pat-value-99",
                        "TEST_IGGY_TLS", "true",
                        "TEST_IGGY_TLS_CA_FILE", "/etc/ssl/iggy-ca.pem"),
                false);
        IggyTransportChoice.Iggy patIggy = (IggyTransportChoice.Iggy) patChoice;
        assertThat(patIggy.endpoint().port()).isEqualTo(IggyEndpointConfig.DEFAULT_TCP_PORT);
        assertThat(patIggy.endpoint().stream()).isEqualTo(IggyEndpointConfig.DEFAULT_STREAM);
        assertThat(patIggy.topic()).isEqualTo("default-events");
        assertThat(patIggy.endpoint().tls().enabled()).isTrue();
        assertThat(patIggy.endpoint().tls().caCertificatePath())
                .isEqualTo(Path.of("/etc/ssl/iggy-ca.pem"));
        assertThat(patIggy.toString()).doesNotContain("pat-value-99");
    }

    @Test
    void refusesUnknownTransportConflictingBrokersAndHalfSpecifiedIggyWithZeroFallback() {
        // Unknown transport value
        assertThatThrownBy(() -> resolve(Map.of("TEST_OUTBOX_TRANSPORT", "pulsar"), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_OUTBOX_TRANSPORT");

        // Any Iggy setting without explicit TEST_OUTBOX_TRANSPORT=iggy (even if Kafka is set!)
        assertThatThrownBy(() -> resolve(Map.of("TEST_IGGY_HOST", "127.0.0.1"), true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_HOST")
                .hasMessageContaining("TEST_OUTBOX_TRANSPORT=iggy");

        // Explicit iggy alongside Kafka event bootstrap
        assertThatThrownBy(() -> resolve(
                        Map.of(
                                "TEST_OUTBOX_TRANSPORT", "iggy",
                                "TEST_IGGY_HOST", "127.0.0.1",
                                "TEST_IGGY_TOKEN", "tok"),
                        true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_KAFKA_BOOTSTRAP_SERVERS");

        // Explicit kafka without Kafka bootstrap or with stray Iggy setting
        assertThatThrownBy(() -> resolve(Map.of("TEST_OUTBOX_TRANSPORT", "kafka"), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_KAFKA_BOOTSTRAP_SERVERS");
        assertThatThrownBy(() -> resolve(
                        Map.of("TEST_OUTBOX_TRANSPORT", "kafka", "TEST_IGGY_STREAM", "s"), true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_STREAM");

        // Explicit off with stray Kafka or Iggy setting
        assertThatThrownBy(() -> resolve(Map.of("TEST_OUTBOX_TRANSPORT", "off"), true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_KAFKA_BOOTSTRAP_SERVERS");
        assertThatThrownBy(() -> resolve(
                        Map.of("TEST_OUTBOX_TRANSPORT", "off", "TEST_IGGY_HOST", "127.0.0.1"),
                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_HOST");

        // Half-specified Iggy: missing host, missing credentials, half username/password, both token and password, CA without TLS
        assertThatThrownBy(() -> resolve(
                        Map.of("TEST_OUTBOX_TRANSPORT", "iggy", "TEST_IGGY_TOKEN", "tok"), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_HOST");
        assertThatThrownBy(() -> resolve(
                        Map.of("TEST_OUTBOX_TRANSPORT", "iggy", "TEST_IGGY_HOST", "127.0.0.1"),
                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_USERNAME");
        assertThatThrownBy(() -> resolve(
                        Map.of(
                                "TEST_OUTBOX_TRANSPORT", "iggy",
                                "TEST_IGGY_HOST", "127.0.0.1",
                                "TEST_IGGY_USERNAME", "iggy"),
                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_PASSWORD");
        assertThatThrownBy(() -> resolve(
                        Map.of(
                                "TEST_OUTBOX_TRANSPORT", "iggy",
                                "TEST_IGGY_HOST", "127.0.0.1",
                                "TEST_IGGY_PASSWORD", "secret-991"),
                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_USERNAME")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("secret-991"));
        assertThatThrownBy(() -> resolve(
                        Map.of(
                                "TEST_OUTBOX_TRANSPORT", "iggy",
                                "TEST_IGGY_HOST", "127.0.0.1",
                                "TEST_IGGY_USERNAME", "iggy",
                                "TEST_IGGY_PASSWORD", "secret-991",
                                "TEST_IGGY_TOKEN", "tok-991"),
                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_TOKEN")
                .satisfies(e -> assertThat(e.getMessage())
                        .doesNotContain("secret-991")
                        .doesNotContain("tok-991"));
        assertThatThrownBy(() -> resolve(
                        Map.of(
                                "TEST_OUTBOX_TRANSPORT", "iggy",
                                "TEST_IGGY_HOST", "127.0.0.1",
                                "TEST_IGGY_TOKEN", "tok",
                                "TEST_IGGY_TLS_CA_FILE", "/etc/ca.pem"),
                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_IGGY_TLS=true");
    }

    private static IggyTransportChoice resolve(
            Map<String, String> env, boolean kafkaBootstrapPresent) {
        return IggyTransportChoice.resolve(env, SPEC, "default-events", kafkaBootstrapPresent, true);
    }
}
