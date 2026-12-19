package ai.protomolt.proto.agenthost;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code PROTOMOLT_SIDECAR_READ_ONLY} accepts only an explicit boolean. */
class SidecarReadOnlySettingTest {

    @Test
    void onlyAnExplicitBooleanIsAcceptedAndUnsetMeansReadWrite() {
        assertThat(BuiltInProviderFactories.Sidecar.parseReadOnly(null)).isFalse();
        assertThat(BuiltInProviderFactories.Sidecar.parseReadOnly("")).isFalse();
        assertThat(BuiltInProviderFactories.Sidecar.parseReadOnly("true")).isTrue();
        assertThat(BuiltInProviderFactories.Sidecar.parseReadOnly(" false ")).isFalse();
        for (String ambiguous : new String[] {"1", "yes", "TRUE", "on", "0", "no"}) {
            assertThatThrownBy(() -> BuiltInProviderFactories.Sidecar.parseReadOnly(ambiguous))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("PROTOMOLT_SIDECAR_READ_ONLY");
        }
    }
}
