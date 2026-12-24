package ai.protomolt.proto.agenthost;

import java.util.Set;

/**
 * A tool answered a call with a failure, or the request was too large for the MCP server.
 * Every other failed call is a plain {@link AgentHostException}. A tool can also name a state that
 * passes, such as {@code delegation-unavailable}, so a caller that wants to try again asks
 * {@link #refusesContents()}.
 */
final class ToolRefusedException extends AgentHostException {

    /** The coordinator's code for a stream of the worker that it has closed. */
    static final String WORKER_STREAM_FAILED = "worker-stream-failed";

    /** The code for a request about an attempt, an offer or a candidate that is not the open one. */
    static final String TASK_MOVED_ON = "task-moved-on";

    /** The code for a body that the MCP server did not take because of its size. */
    static final String BODY_TOO_LARGE = "http-413";

    /** The code for arguments that break a rule of the contract, also for one that it does not have. */
    static final String INVALID_INPUT = "invalid-input";

    /** The code for a refusal of the coordinator that has no code of its own. */
    private static final String REJECTED = "delegation-rejected";

    /**
     * The codes that a request gets for its contents alone, so the same request gets them each time,
     * with the place in the server that gives them:
     * <ul>
     *   <li>{@code invalid-input}: {@code CatalogContract} finds that the arguments do not fit the
     *       tool's request message, for example because a field is missing or too long, or
     *       {@code DelegationValidation} refuses the frame that {@code DelegationBridge} or
     *       {@code CoordinatorPublication} builds from them, for example for a text of spaces
     *       ({@code InvalidContentsException});</li>
     *   <li>{@code idempotency-conflict}: {@code DelegationAction} finds the key in the transcript
     *       with other contents;</li>
     *   <li>{@code request-too-large}: {@code ActionCatalog} compares the size with the caller's
     *       limit;</li>
     *   <li>{@code http-413}: {@code McpHttpHandler}, or a proxy before it, stops reading the
     *       body.</li>
     * </ul>
     */
    private static final Set<String> CONTENTS_REFUSALS = Set.of(INVALID_INPUT,
            "idempotency-conflict", "request-too-large", BODY_TOO_LARGE);

    /**
     * The codes for a request about a point that the task is not at, or not any more, with the place
     * in the server that gives them:
     * <ul>
     *   <li>{@code task-moved-on} ({@code TaskMovedOnException}): for a worker,
     *       {@code DelegationBridge} asks {@code TaskRuntime.requireStillOpenFor} before it sends a
     *       frame, which refuses one for an attempt that has ended, an offer that was decided or has
     *       run out, or a revision that was submitted already. For a coordinator,
     *       {@code CoordinatorTaskDispatch} refuses an offer of a task with an open attempt or of an
     *       accepted task, and a cancellation without an open attempt, and
     *       {@code CoordinatorReviewSettlement} refuses a review of any candidate but the one that is
     *       under review;</li>
     *   <li>{@code task-not-assigned} ({@code TaskNotAssignedException}):
     *       {@code TaskRuntime.requireAssignedTo} finds that the task went to another worker. It is
     *       asked at the same place for every frame of a worker, and in
     *       {@code CoordinatorTaskDispatch} for a message to a worker.</li>
     * </ul>
     */
    private static final Set<String> TOO_LATE = Set.of(TASK_MOVED_ON, "task-not-assigned");

    /**
     * The code for a request that names a task or a checkpoint that is not in the transcript
     * ({@code NotRecordedException}): {@code DelegationCoordinatorState} looks up the task, and the
     * checkpoint that an offer resumes from.
     */
    private static final String NOT_RECORDED = "delegation-not-recorded";

    private final String code;

    ToolRefusedException(String code, String message) {
        super(message);
        this.code = code;
    }

    /**
     * The tool's stable error code, such as {@code delegation-rejected}, or
     * {@link #BODY_TOO_LARGE}. It is empty for a tool that names no code.
     */
    String code() {
        return code;
    }

    /**
     * Whether a frame of a running turn was refused for its own contents, so that sending it again
     * cannot help. Any other code, also one that this version does not know, is about something that
     * can change without the call: the worker's stream or its permission, or the coordinator itself.
     *
     * <p>A coordinator of an older version answers {@code delegation-rejected} for a frame that
     * {@code DelegationValidation} refuses, and only for that one: when a task attempt is over, it
     * closes the worker's stream.
     */
    boolean refusesContents() {
        return CONTENTS_REFUSALS.contains(code) || REJECTED.equals(code);
    }

    /** Whether the attempt or the candidate that the call is about is over. */
    boolean comesTooLate() {
        return TOO_LATE.contains(code);
    }

    /**
     * Whether a saved command can never go through: it comes too late, it is about something that
     * the coordinator has no record of, or its contents are refused.
     *
     * <p>{@code delegation-rejected} is not among them. A coordinator's command gets it also for a
     * worker that is not admitted yet, and from a coordinator that cannot save.
     */
    boolean refusesForGood() {
        return comesTooLate() || NOT_RECORDED.equals(code) || CONTENTS_REFUSALS.contains(code);
    }
}
