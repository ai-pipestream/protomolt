package ai.protomolt.proto.jobs.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.iggy.IggyTransportChoice;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link WorkflowRunsOutboxConfig} explicit transport selection and
 * fail-fast startup validation.
 */
class WorkflowRunsOutboxConfigTest {

    @Test
    void selectsIggyTransportExplicitlyAndRedactsSecrets() {
        String secret = "jobs-iggy-secret-334";
        WorkflowRunsOutboxConfig config = WorkflowRunsOutboxConfig.fromEnvironment(
                Map.of(
                        WorkflowRunsOutboxConfig.ENV_EVENTS_TRANSPORT, "iggy",
                        WorkflowRunsOutboxConfig.ENV_IGGY_HOST, "iggy.internal",
                        WorkflowRunsOutboxConfig.ENV_IGGY_PORT, "8090",
                        WorkflowRunsOutboxConfig.ENV_IGGY_USERNAME, "iggy",
                        WorkflowRunsOutboxConfig.ENV_IGGY_PASSWORD, secret,
                        WorkflowRunsOutboxConfig.ENV_IGGY_STREAM, "jobs-stream",
                        WorkflowRunsOutboxConfig.ENV_IGGY_TOPIC, "jobs-events"),
                false);

        assertThat(config.iggyEnabled()).isTrue();
        assertThat(config.kafkaEnabled()).isFalse();
        assertThat(config.enabled()).isTrue();
        assertThat(config.choice()).isInstanceOf(IggyTransportChoice.Iggy.class);
        assertThat(config.toString()).doesNotContain(secret);
    }

    @Test
    void failsFastOnUnknownHalfSpecifiedOrConflictingJobsOutboxSettings() {
        assertThatThrownBy(() -> WorkflowRunsOutboxConfig.fromEnvironment(
                        Map.of(WorkflowRunsOutboxConfig.ENV_EVENTS_TRANSPORT, "sqs"), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(WorkflowRunsOutboxConfig.ENV_EVENTS_TRANSPORT);

        assertThatThrownBy(() -> WorkflowRunsOutboxConfig.fromEnvironment(
                        Map.of(WorkflowRunsOutboxConfig.ENV_IGGY_HOST, "iggy.internal"), true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(WorkflowRunsOutboxConfig.ENV_EVENTS_TRANSPORT);

        assertThatThrownBy(() -> WorkflowRunsOutboxConfig.fromEnvironment(
                        Map.of(
                                WorkflowRunsOutboxConfig.ENV_EVENTS_TRANSPORT, "iggy",
                                WorkflowRunsOutboxConfig.ENV_IGGY_HOST, "iggy.internal"),
                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(WorkflowRunsOutboxConfig.ENV_IGGY_USERNAME);
    }
}
