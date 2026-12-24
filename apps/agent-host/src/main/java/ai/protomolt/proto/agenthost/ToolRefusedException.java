package ai.protomolt.proto.agenthost;

import java.util.Set;

/**
 * A tool answered a call with a failure, or the MCP server did not accept the body of the request.
 * Every other failed call is a plain {@link AgentHostException}. A tool can also name a state that
 * passes, such as {@code delegation-unavailable}, so a caller that wants to try again asks
 * {@link #refusesContents()}.
 */
final class ToolRefusedException extends AgentHostException {

    /**
     * The codes that a call gets for its contents alone, so the same call gets them each time.
     * {@code internal-error} and {@code invalid-response} mean that the server does not get
     * through these contents, or not to a valid answer; a failure that can pass has other codes.
     */
    private static final Set<String> CONTENTS_REFUSALS = Set.of(
            "invalid-input", "delegation-rejected", "idempotency-conflict", "request-too-large",
            "internal-error", "invalid-response", "http-400", "http-413", "http-422");

    private final String code;

    ToolRefusedException(String code, String message) {
        super(message);
        this.code = code;
    }

    /**
     * The tool's stable error code, such as {@code delegation-rejected}. For a call refused before
     * it reached a tool this is {@code http-} and the status, and for a tool that names no code it
     * is empty.
     */
    String code() {
        return code;
    }

    /**
     * Whether the call was refused for its own contents, so that sending it again cannot help. Any
     * other code, also one that this version does not know, is about something that can change
     * without the call: the worker's stream or its permission, or the coordinator itself.
     *
     * <p>{@code delegation-rejected} is about the contents: when a task attempt is over, the
     * coordinator does not answer a frame with it, but closes the worker's stream.
     */
    boolean refusesContents() {
        return CONTENTS_REFUSALS.contains(code);
    }
}
