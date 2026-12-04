package ai.protomolt.proto.serve;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;

/**
 * The explicit loopback allowance a local serve passes, for tests whose workflows and service
 * profiles call in-process or same-host gRPC servers. Without it the outbound policy refuses
 * loopback like every other special-use address.
 */
final class LoopbackOutbound {

    /** The {@code --grpc-allowed-cidrs} value the shipped local launch configurations pass. */
    static final String CIDRS = "127.0.0.0/8,::1/128";

    private LoopbackOutbound() {
    }

    static OutboundChannelPolicy policy() {
        return OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowCidr("::1/128")
                .allowanceSetting(ProtoMoltServeOptionBuilders.CIDR_SETTING)
                .build();
    }
}
