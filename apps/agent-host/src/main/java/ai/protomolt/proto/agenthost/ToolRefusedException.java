package ai.protomolt.proto.agenthost;

/**
 * The MCP server received a tool call and answered that it refuses it. Every other failed call is
 * a plain {@link AgentHostException}: it may not have arrived, or the server could not work on
 * it, so the same call can still succeed later. A tool can also name a state that passes, such as
 * {@code delegation-unavailable}, so a caller that wants to try again looks at the {@link #code()}.
 */
final class ToolRefusedException extends AgentHostException {

    private static final String REQUEST_TOO_LARGE = "request-too-large";
    private static final String HTTP_CONTENT_TOO_LARGE = "http-413";

    private final String code;

    ToolRefusedException(String code, String message) {
        super(message);
        this.code = code;
    }

    /**
     * The tool's stable error code, such as {@code delegation-rejected}. For a call refused before
     * it reached a tool this is the JSON-RPC error code or {@code http-} and the status, and for
     * a tool that names no code it is empty.
     */
    String code() {
        return code;
    }

    /**
     * Whether the call is over a size limit of the server or of the caller's budget. Such a limit
     * is not renewed, so the same call is refused every time, also in a retry of the turn.
     */
    boolean tooLarge() {
        return REQUEST_TOO_LARGE.equals(code) || HTTP_CONTENT_TOO_LARGE.equals(code);
    }
}
