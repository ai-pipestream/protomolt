package ai.protomolt.proto.agenthost;

/**
 * A bounded host, provider, state, or MCP failure safe to report without secret material.
 * {@link ModelReplyException} is a rejected model reply, which {@link AgentHost#run()} tracks
 * and caps separately from every other failure here. {@link TurnCancelledException} is a turn
 * whose task attempt was cancelled while it ran.
 */
public sealed class AgentHostException extends RuntimeException
        permits ModelReplyException, TurnCancelledException {

    public AgentHostException(String message) {
        super(message);
    }

    public AgentHostException(String message, Throwable cause) {
        super(message, cause);
    }
}
