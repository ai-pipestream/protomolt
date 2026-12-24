package ai.protomolt.proto.agenthost;

/**
 * A bounded host, provider, state, or MCP failure safe to report without secret material.
 * {@link ModelReplyException} is a rejected model reply, which {@link AgentHost#run()} tracks
 * and caps separately from every other failure here. {@link TurnCancelledException} is a turn
 * whose task attempt was cancelled while it ran. {@link ToolRefusedException} is a tool call the
 * MCP server refused, as opposed to one that did not get through. {@link ThrottledException} is a
 * tool call that came after its caller had used up a limit.
 */
public sealed class AgentHostException extends RuntimeException
        permits ModelReplyException, ThrottledException, ToolRefusedException, TurnCancelledException {

    public AgentHostException(String message) {
        super(message);
    }

    public AgentHostException(String message, Throwable cause) {
        super(message, cause);
    }
}
