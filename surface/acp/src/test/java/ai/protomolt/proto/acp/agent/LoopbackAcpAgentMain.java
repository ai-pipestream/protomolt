package ai.protomolt.proto.acp.agent;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.service.ProtoMoltCatalog;

/**
 * The local catalog agent, as {@link ProtoMoltAcpAgent#main} runs it without arguments, but
 * with an explicit loopback allowance on its outbound policy, for process tests whose gRPC
 * services listen on localhost. The shipped agent has no CIDR setting and refuses loopback.
 */
public final class LoopbackAcpAgentMain {

    private LoopbackAcpAgentMain() {
    }

    public static void main(String[] args) {
        OutboundChannelPolicy loopback = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowCidr("::1/128")
                .build();
        ProtoMoltAcpAgent.buildAgent(System.in, System.out, ProtoMoltCatalog.full(
                ActionContext.create(), null, null, null, 0, null, null, loopback)).run();
    }
}
