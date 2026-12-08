package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link ApicurioFederationPeer}: shared outbound policy enforcement and URI
 * credential hygiene.
 */
class ApicurioFederationPeerTest {

    @Test
    void enforcesOutboundPolicyAndSanitizesCredentialsInTargetLabelAndErrors() {
        ApicurioFederationPeer peer = ApicurioFederationPeer.builder()
                .registryUrl("http://admin:super-secret-pw@127.0.0.1:18080")
                .groupId("fed-unit")
                .build();

        assertThat(peer.target())
                .contains("group=fed-unit")
                .doesNotContain("super-secret-pw");

        assertThatThrownBy(peer::subjects)
                .isInstanceOf(OutboundChannelPolicyException.class)
                .satisfies(err -> assertThat(err.getMessage()).doesNotContain("super-secret-pw"));
    }
}
