package ai.protomolt.proto.agenthost;

import java.util.Set;

/**
 * The MCP server received a tool call and answered that it refuses it. Every other failed call is
 * a plain {@link AgentHostException}: it may not have arrived, or the server could not work on
 * it, so the same call can still succeed later. A tool can also name a state that passes, such as
 * {@code delegation-unavailable}, so a caller that wants to try again looks at the {@link #code()}.
 */
final class ToolRefusedException extends AgentHostException {

    /** The coordinator's code for a worker stream that it has closed. */
    static final String WORKER_STREAM_FAILED = "worker-stream-failed";

    private static final Set<String> ATTEMPT_REFUSALS =
            Set.of(WORKER_STREAM_FAILED, "permission-denied", "unknown-action");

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
     * Whether a refused frame says something about its whole task attempt: the coordinator takes no
     * frame of the attempt any more, or none from this worker. Every other refusal is about the
     * contents of the one frame, which stay the same in a retry of the turn. This includes
     * {@code delegation-rejected}: when an attempt is over, the coordinator does not answer a frame
     * with it, but closes the worker's stream.
     */
    boolean refusesAttempt() {
        return ATTEMPT_REFUSALS.contains(code);
    }
}
