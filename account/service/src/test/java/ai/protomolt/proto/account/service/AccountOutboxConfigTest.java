package ai.protomolt.proto.account.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.iggy.IggyTransportChoice;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for explicit outbox transport selection in {@link AccountServiceConfig} and
 * {@link AccountOutboxConfig}.
 */
class AccountOutboxConfigTest {

    @Test
    void selectsIggyTransportExplicitlyAndRedactsSecrets() {
        String secret = "acct-iggy-secret-551";
        AccountServiceConfig config = AccountServiceConfig.fromEnvironment(Map.of(
                AccountOutboxConfig.ENV_OUTBOX_TRANSPORT, "iggy",
                AccountOutboxConfig.ENV_IGGY_HOST, "iggy.internal",
                AccountOutboxConfig.ENV_IGGY_PORT, "8090",
                AccountOutboxConfig.ENV_IGGY_USERNAME, "iggy",
                AccountOutboxConfig.ENV_IGGY_PASSWORD, secret,
                AccountOutboxConfig.ENV_IGGY_STREAM, "account-stream",
                AccountOutboxConfig.ENV_IGGY_TOPIC, "account-events-v1"));

        assertThat(config.iggyEnabled()).isTrue();
        assertThat(config.kafkaEnabled()).isFalse();
        assertThat(config.eventingEnabled()).isTrue();
        assertThat(config.outbox().choice()).isInstanceOf(IggyTransportChoice.Iggy.class);
        assertThat(config.toString()).doesNotContain(secret);
    }

    @Test
    void failsFastOnUnknownHalfSpecifiedOrConflictingAccountOutboxSettings() {
        assertThatThrownBy(() -> AccountServiceConfig.fromEnvironment(
                        Map.of(AccountOutboxConfig.ENV_OUTBOX_TRANSPORT, "rabbitmq")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(AccountOutboxConfig.ENV_OUTBOX_TRANSPORT);

        assertThatThrownBy(() -> AccountServiceConfig.fromEnvironment(Map.of(
                        AccountServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS, "kafka:9092",
                        AccountOutboxConfig.ENV_IGGY_HOST, "iggy.internal")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(AccountOutboxConfig.ENV_OUTBOX_TRANSPORT);

        assertThatThrownBy(() -> AccountServiceConfig.fromEnvironment(Map.of(
                        AccountOutboxConfig.ENV_OUTBOX_TRANSPORT, "iggy",
                        AccountOutboxConfig.ENV_IGGY_HOST, "iggy.internal")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(AccountOutboxConfig.ENV_IGGY_USERNAME);
    }
}
