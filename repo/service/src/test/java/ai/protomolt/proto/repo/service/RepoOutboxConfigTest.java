package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.iggy.IggyTransportChoice;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for explicit outbox transport selection in {@link RepoServiceConfig} and
 * {@link RepoOutboxConfig}: preserves existing Kafka behavior, selects native Apache Iggy
 * when explicitly configured, and fails fast with zero silent fallback on unknown,
 * conflicting, or half-specified settings.
 */
class RepoOutboxConfigTest {

    @Test
    void selectsIggyOutboxExplicitlyAndRedactsSecrets() {
        String secret = "repo-iggy-secret-882";
        RepoServiceConfig config = RepoServiceConfig.fromEnvironment(Map.of(
                RepoOutboxConfig.ENV_OUTBOX_TRANSPORT, "iggy",
                RepoOutboxConfig.ENV_IGGY_HOST, "iggy.internal",
                RepoOutboxConfig.ENV_IGGY_PORT, "8090",
                RepoOutboxConfig.ENV_IGGY_USERNAME, "iggy",
                RepoOutboxConfig.ENV_IGGY_PASSWORD, secret,
                RepoOutboxConfig.ENV_IGGY_STREAM, "repo-stream",
                RepoOutboxConfig.ENV_IGGY_TOPIC, "repo-doc-events"));

        assertThat(config.iggyEnabled()).isTrue();
        assertThat(config.kafkaEnabled()).isFalse();
        assertThat(config.outboxEnabled()).isTrue();
        assertThat(config.outbox().choice()).isInstanceOf(IggyTransportChoice.Iggy.class);
        IggyTransportChoice.Iggy iggy = (IggyTransportChoice.Iggy) config.outbox().choice();
        assertThat(iggy.endpoint().host()).isEqualTo("iggy.internal");
        assertThat(iggy.endpoint().stream()).isEqualTo("repo-stream");
        assertThat(iggy.topic()).isEqualTo("repo-doc-events");
        assertThat(config.toString()).doesNotContain(secret);
    }

    @Test
    void allowsKafkaPurgeQueueAlongsideExplicitIggyOutboxTransport() {
        RepoServiceConfig config = RepoServiceConfig.fromEnvironment(Map.of(
                RepoServiceConfig.ENV_PURGE_QUEUE, "kafka",
                RepoServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS, "kafka.internal:9092",
                RepoOutboxConfig.ENV_OUTBOX_TRANSPORT, "iggy",
                RepoOutboxConfig.ENV_IGGY_HOST, "iggy.internal",
                RepoOutboxConfig.ENV_IGGY_TOKEN, "pat-token-1"));

        assertThat(config.purgeQueue()).isEqualTo("kafka");
        assertThat(config.iggyEnabled()).isTrue();
        assertThat(config.kafkaEnabled()).isFalse();
    }

    @Test
    void failsFastOnUnknownHalfSpecifiedOrConflictingOutboxConfigurations() {
        assertThatThrownBy(() -> RepoServiceConfig.fromEnvironment(
                        Map.of(RepoOutboxConfig.ENV_OUTBOX_TRANSPORT, "nats")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(RepoOutboxConfig.ENV_OUTBOX_TRANSPORT);

        assertThatThrownBy(() -> RepoServiceConfig.fromEnvironment(Map.of(
                        RepoServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS, "kafka:9092",
                        RepoOutboxConfig.ENV_IGGY_HOST, "iggy.internal")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(RepoOutboxConfig.ENV_OUTBOX_TRANSPORT);

        assertThatThrownBy(() -> RepoServiceConfig.fromEnvironment(Map.of(
                        RepoServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS, "kafka:9092",
                        RepoOutboxConfig.ENV_OUTBOX_TRANSPORT, "iggy",
                        RepoOutboxConfig.ENV_IGGY_HOST, "iggy.internal",
                        RepoOutboxConfig.ENV_IGGY_TOKEN, "pat-token-1")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(RepoServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS);

        assertThatThrownBy(() -> RepoServiceConfig.fromEnvironment(Map.of(
                        RepoOutboxConfig.ENV_OUTBOX_TRANSPORT, "iggy",
                        RepoOutboxConfig.ENV_IGGY_HOST, "iggy.internal",
                        RepoOutboxConfig.ENV_IGGY_USERNAME, "iggy")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(RepoOutboxConfig.ENV_IGGY_PASSWORD);
    }
}
