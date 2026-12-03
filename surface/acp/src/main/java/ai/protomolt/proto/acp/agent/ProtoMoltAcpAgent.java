package ai.protomolt.proto.acp.agent;

import ai.protomolt.proto.acp.AcpAgent;
import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.service.ProtoMoltCatalog;

import java.io.InputStream;
import java.io.OutputStream;

/**
 * The ProtoMolt action catalog as an Agent Client Protocol agent. An ACP-capable IDE
 * (JetBrains AI chat, Zed) launches this process and drives it over stdio: newline-delimited
 * JSON-RPC 2.0, one message per line, no Content-Length headers. Each session is a console
 * where a prompt of the form {@code <verb> <json>} runs the catalog verb and the JSON result
 * streams back as {@code session/update} message chunks. The agent declares no file, terminal,
 * or permission capabilities; it is read-only. {@code main} only wires the process streams;
 * {@link #buildAgent} takes the streams and catalog as arguments so tests drive the agent over
 * in-memory pipes.
 *
 * <p>The local agent's outbound gRPC verbs refuse loopback, private and other special-use
 * addresses unless {@code --grpc-allowed-cidrs <csv>} or {@code PROTOMOLT_GRPC_ALLOWED_CIDRS}
 * allows a range; the flag wins over the variable, and there is no built-in range.</p>
 *
 * <p>The transport is the first-party {@code protomolt-acp} library: virtual threads,
 * Jackson, no reactive runtime.</p>
 */
public final class ProtoMoltAcpAgent {

    static final String FLAG_ALLOWED_CIDRS = "--grpc-allowed-cidrs";

    /** Where an operator allows special-use ranges, named in every address refusal. */
    static final String CIDR_SETTING = FLAG_ALLOWED_CIDRS + " or "
            + OutboundAllowedCidrs.ENVIRONMENT_VARIABLE;

    private static final String USAGE = "usage: [" + FLAG_ALLOWED_CIDRS + " <csv>]"
            + " | [--remote-target host:port [--tls]]";

    public static void main(String[] args) {
        if (args.length > 0 && !args[0].equals(FLAG_ALLOWED_CIDRS)) {
            if (args.length < 2 || args.length > 3 || !args[0].equals("--remote-target")
                    || (args.length == 3 && !args[2].equals("--tls"))) {
                throw new IllegalArgumentException(USAGE);
            }
            String token = System.getenv("PROTOMOLT_API_TOKEN");
            try (RemoteCatalogLineRunner runner = RemoteCatalogLineRunner.connect(
                    args[1], args.length == 3, token,
                    System.getenv(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE))) {
                AcpAgent.over(System.in, System.out, runner::run).run();
            }
            return;
        }
        OutboundChannelPolicy outbound = localPolicy(args,
                System.getenv(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE));
        buildAgent(System.in, System.out, ProtoMoltCatalog.fullWithOutboundPolicy(
                ActionContext.create(), outbound)).run();
    }

    /**
     * The local agent's outbound policy: the policy defaults with the CIDR allowance from
     * {@code --grpc-allowed-cidrs <csv>} when given, otherwise from the environment value.
     *
     * @param args no arguments, or the flag and its value
     * @param envAllowedCidrs the {@code PROTOMOLT_GRPC_ALLOWED_CIDRS} value, or null when unset
     */
    static OutboundChannelPolicy localPolicy(String[] args, String envAllowedCidrs) {
        if (args.length == 0) {
            return OutboundAllowedCidrs.policy(envAllowedCidrs, CIDR_SETTING);
        }
        if (args.length != 2 || !args[0].equals(FLAG_ALLOWED_CIDRS)) {
            throw new IllegalArgumentException(USAGE);
        }
        return OutboundAllowedCidrs.policy(args[1], CIDR_SETTING);
    }

    /**
     * Builds the catalog agent over any pair of streams.
     *
     * @param in the stream client messages are read from (stdin in production)
     * @param out the stream responses and notifications are written to (stdout in production)
     * @param catalog the action catalog to expose
     * @return the agent, ready to {@code start()} or {@code run()}
     */
    public static AcpAgent buildAgent(InputStream in, OutputStream out, ActionCatalog catalog) {
        CatalogLineRunner runner = new CatalogLineRunner(catalog);
        return AcpAgent.over(in, out, runner::run);
    }

    private ProtoMoltAcpAgent() {
    }
}
