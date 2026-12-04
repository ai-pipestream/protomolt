package ai.protomolt.proto.grpc.policy;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The shared CIDR allowance setting hosts read from a flag or the environment. */
class OutboundAllowedCidrsTest {

    @Test
    void anUnsetOrBlankValueAllowsNoRange() {
        assertThat(OutboundAllowedCidrs.parse(null)).isEmpty();
        assertThat(OutboundAllowedCidrs.parse("")).isEmpty();
        assertThat(OutboundAllowedCidrs.parse("  ")).isEmpty();
        OutboundChannelPolicy policy = OutboundAllowedCidrs.policy(null, "THE_SETTING");
        assertThat(policy.allowedCidrs()).isEmpty();
        assertThatThrownBy(() -> policy.validateTarget("127.0.0.1:9090", false))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessage("gRPC target 127.0.0.1:9090 is in the refused loopback address"
                        + " class; no allowed outbound CIDR covers it; allow a range with"
                        + " THE_SETTING");
    }

    @Test
    void aListAllowsExactlyItsRanges() {
        assertThat(OutboundAllowedCidrs.parse("127.0.0.0/8, ::1/128"))
                .containsExactly("127.0.0.0/8", "::1/128");
        OutboundChannelPolicy policy = OutboundAllowedCidrs.policy(
                "127.0.0.0/8,::1/128", "THE_SETTING");
        assertThat(policy.allowedCidrs()).containsExactly("127.0.0.0/8", "::1/128");
        assertThat(policy.validateTarget("127.0.0.1:9090", false).host()).isEqualTo("127.0.0.1");
        assertThat(policy.validateTarget("[::1]:9090", false).host()).isEqualTo("::1");
        assertThatThrownBy(() -> policy.validateTarget("10.0.0.1:9090", false))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("private");
    }

    @Test
    void aMalformedValueIsRefusedNamingTheSetting() {
        assertThatThrownBy(() -> OutboundAllowedCidrs.policy("127.0.0.0/8,,::1/128", "THE_SETTING"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("THE_SETTING: allowed CIDR list contains an empty value");
        assertThatThrownBy(() -> OutboundAllowedCidrs.policy("127.0.0.0/8,", "THE_SETTING"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("THE_SETTING: allowed CIDR list contains an empty value");
        assertThatThrownBy(() -> OutboundAllowedCidrs.policy("localhost", "THE_SETTING"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("THE_SETTING: allowed CIDR must be address/prefix-length")
                .hasMessageEndingWith("localhost");
        assertThatThrownBy(() -> OutboundAllowedCidrs.policy("10.0.0.1/8", "THE_SETTING"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("THE_SETTING: allowed CIDR 10.0.0.1/8 has address bits set below"
                        + " its /8 prefix");
    }
}
