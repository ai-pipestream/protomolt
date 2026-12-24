package ai.protomolt.proto.agenthost;

/**
 * The MCP server did not take a call because the caller has used up a limit, such as its requests
 * per minute. The same call can succeed once the limit is renewed, and calls sent before that only
 * add load.
 */
final class ThrottledException extends AgentHostException {

    ThrottledException(String message) {
        super(message);
    }
}
