package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.CancelWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.WorkspacePathPolicy;
import ai.protomolt.proto.delegation.v1.WorkspaceResourceLimits;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * {@link AgentProvider} backed by a local mTLS gRPC {@link WorkerSidecarClient}.
 *
 * <p>The {@link AgentHost} sidecar retains coordinator TLS, reconnect, cursor persistence, and
 * transcript writes; this provider transmits only bounded task-scoped workspace execution requests
 * over private loopback/UDS mTLS and never sends provider secrets, Docker sockets, or
 * cluster-admin credentials.</p>
 */
public final class SidecarAgentProvider implements AgentProvider {

    private static final long DEFAULT_MAX_OUTPUT_BYTES = 262_144L;
    private static final int DEFAULT_MAX_ARTIFACTS = 32;
    private static final List<String> DEFAULT_ALLOWED_PATHS = List.of(".");

    private final WorkerSidecarClient client;
    private final Path workspaceRoot;
    private final Duration turnTimeout;
    private final List<String> defaultAllowedPaths;
    private final List<String> defaultDeniedPaths;
    private final boolean defaultReadOnly;
    private final Consumer<WorkspaceTaskProgress> progressListener;
    private final Consumer<WorkspaceTaskCheckpoint> checkpointListener;
    private final List<WorkspaceTaskCheckpoint> observedCheckpoints = new CopyOnWriteArrayList<>();
    /** Attempts a cancellation was asked for, so one that has not started yet never starts. */
    private final Set<String> cancelRequested = ConcurrentHashMap.newKeySet();

    private String sessionId;
    private String outputSchemaJson = "";
    private String activeProfileId = "";
    private String lastModelUsed = "";
    private Usage cumulativeUsage;
    private TurnContext activeTurn;

    /** Creates a sidecar provider over an already-connected {@link WorkerSidecarClient}. */
    public SidecarAgentProvider(WorkerSidecarClient client, Path workspaceRoot,
                                String savedSessionId, Duration turnTimeout) {
        this(client, workspaceRoot, savedSessionId, turnTimeout, DEFAULT_ALLOWED_PATHS,
                List.of(), false, progress -> { }, checkpoint -> { });
    }

    /** Creates a sidecar provider with explicit path bounds and streaming progress/checkpoint hooks. */
    public SidecarAgentProvider(WorkerSidecarClient client,
                                Path workspaceRoot,
                                String savedSessionId,
                                Duration turnTimeout,
                                List<String> allowedPaths,
                                Consumer<WorkspaceTaskProgress> progressListener,
                                Consumer<WorkspaceTaskCheckpoint> checkpointListener) {
        this(client, workspaceRoot, savedSessionId, turnTimeout, allowedPaths, List.of(), false,
                progressListener, checkpointListener);
    }

    /** Creates a sidecar provider with full workspace path bounds, read-only posture, and hooks. */
    public SidecarAgentProvider(WorkerSidecarClient client,
                                Path workspaceRoot,
                                String savedSessionId,
                                Duration turnTimeout,
                                List<String> allowedPaths,
                                List<String> deniedPaths,
                                boolean readOnly,
                                Consumer<WorkspaceTaskProgress> progressListener,
                                Consumer<WorkspaceTaskCheckpoint> checkpointListener) {
        this.client = Objects.requireNonNull(client, "client");
        this.workspaceRoot = Objects.requireNonNull(workspaceRoot, "workspaceRoot")
                .toAbsolutePath().normalize();
        this.sessionId = savedSessionId == null ? "" : savedSessionId;
        this.turnTimeout = Objects.requireNonNull(turnTimeout, "turnTimeout");
        List<String> normalizedAllowed = normalizeBounds(
                Objects.requireNonNull(allowedPaths, "allowedPaths"));
        this.defaultAllowedPaths = normalizedAllowed.isEmpty()
                ? DEFAULT_ALLOWED_PATHS : normalizedAllowed;
        this.defaultDeniedPaths = List.copyOf(Objects.requireNonNull(deniedPaths, "deniedPaths"));
        this.defaultReadOnly = readOnly;
        this.progressListener = Objects.requireNonNull(progressListener, "progressListener");
        this.checkpointListener = Objects.requireNonNull(checkpointListener, "checkpointListener");
    }

    @Override
    public String name() {
        return "sidecar";
    }

    @Override
    public String sessionId() {
        return sessionId;
    }

    @Override
    public void outputSchema(ObjectNode schema) {
        this.outputSchemaJson = schema == null ? "" : schema.toString();
    }

    @Override
    public void selectProfile(ModelProfile profile) {
        this.activeProfileId = profile == null ? "" : profile.getProfileId();
    }

    /** Every sidecar turn executes exactly one delegated task attempt. */
    @Override
    public boolean taskScopedTurns() {
        return true;
    }

    @Override
    public void prepareTurn(TurnContext context) {
        this.activeTurn = Objects.requireNonNull(context, "context");
    }

    @Override
    public boolean cancelTurn(String taskId, int attempt, String reason) {
        Objects.requireNonNull(taskId, "taskId");
        if (taskId.isBlank() || attempt < 1) {
            return false;
        }
        String effectiveReason = reason == null || reason.isBlank()
                ? "cancelled by agent host" : reason;
        cancelRequested.add(attemptKey(taskId, attempt));
        return client.cancelTask(CancelWorkspaceTaskRequest.newBuilder()
                .setTaskId(taskId)
                .setAttempt(attempt)
                .setReason(effectiveReason)
                .build()).getCancelled();
    }

    @Override
    public Optional<Usage> usage() {
        return Optional.ofNullable(cumulativeUsage);
    }

    @Override
    public Optional<String> modelUsed() {
        return lastModelUsed.isEmpty() ? Optional.empty() : Optional.of(lastModelUsed);
    }

    /** Returns checkpoints streamed by the local worker during turns on this provider. */
    public List<WorkspaceTaskCheckpoint> observedCheckpoints() {
        return List.copyOf(observedCheckpoints);
    }

    /**
     * Executes one turn on the sidecar. A worker turn runs for the task attempt its
     * {@link TurnContext} names; a turn without one (a coordinator's bootstrap or review
     * turn) belongs to no delegated task and runs under a fresh task id at attempt 1.
     */
    @Override
    public String prompt(String prompt) {
        Objects.requireNonNull(prompt, "prompt");
        TurnContext turn = this.activeTurn;
        activeTurn = null;
        String taskId = (turn != null && !turn.taskId().isEmpty())
                ? turn.taskId() : UUID.randomUUID().toString();
        int attempt = turn != null ? turn.attempt() : 1;
        String key = attemptKey(taskId, attempt);
        try {
            if (cancelRequested.contains(key)) {
                throw new TurnCancelledException("task " + taskId + " attempt " + attempt
                        + " was cancelled before its sidecar turn started");
            }
            return execute(turn, taskId, attempt, prompt);
        } finally {
            cancelRequested.remove(key);
        }
    }

    private String execute(TurnContext turn, String taskId, int attempt, String prompt) {
        List<String> allowedPaths = resolveAllowedPaths(turn);
        var deniedPaths = new LinkedHashSet<>(defaultDeniedPaths);
        if (turn != null) {
            deniedPaths.addAll(turn.deniedPaths());
        }
        boolean readOnly = defaultReadOnly || (turn != null && turn.readOnly());
        CheckpointReference resumeFrom = turn != null ? turn.resumeFrom() : null;

        ExecuteWorkspaceTaskRequest.Builder reqBuilder = ExecuteWorkspaceTaskRequest.newBuilder()
                .setTaskId(taskId)
                .setAttempt(attempt)
                .setSessionId(sessionId)
                .setPrompt(prompt)
                .setOutputSchemaJson(outputSchemaJson)
                .setProfileId(activeProfileId)
                .setPathPolicy(WorkspacePathPolicy.newBuilder()
                        .setWorkspaceRoot(workspaceRoot.toString())
                        .addAllAllowedPaths(allowedPaths)
                        .addAllDeniedPaths(deniedPaths)
                        .setReadOnly(readOnly))
                .setLimits(WorkspaceResourceLimits.newBuilder()
                        .setTimeout(com.google.protobuf.Duration.newBuilder()
                                .setSeconds(turnTimeout.getSeconds())
                                .setNanos(turnTimeout.getNano()))
                        .setMaxOutputBytes(DEFAULT_MAX_OUTPUT_BYTES)
                        .setMaxArtifacts(DEFAULT_MAX_ARTIFACTS));
        if (resumeFrom != null) {
            reqBuilder.setResumeFrom(resumeFrom);
        }
        ExecuteWorkspaceTaskResponse terminal = client.executeTask(reqBuilder.build(), event -> {
            if (event.hasProgress()) {
                progressListener.accept(event.getProgress());
                if (turn != null) {
                    turn.progressListener().accept(event.getProgress());
                }
            } else if (event.hasCheckpoint()) {
                observedCheckpoints.add(event.getCheckpoint());
                checkpointListener.accept(event.getCheckpoint());
                if (turn != null) {
                    turn.checkpointListener().accept(event.getCheckpoint());
                }
            }
        });
        if (terminal.hasFailed()) {
            String message = "local worker sidecar failed (" + terminal.getFailed().getCode()
                    + "): " + terminal.getFailed().getMessage();
            if ("cancelled".equals(terminal.getFailed().getCode())) {
                throw new TurnCancelledException(message);
            }
            throw new AgentHostException(message);
        }
        WorkspaceTaskResult result = terminal.getCompleted();
        if (!result.getSessionId().isEmpty()) {
            this.sessionId = result.getSessionId();
        }
        if (!result.getModelUsed().isEmpty()) {
            this.lastModelUsed = result.getModelUsed();
        }
        if (result.getPromptTokens() > 0 || result.getOutputTokens() > 0) {
            Usage turnUsage = new Usage(result.getPromptTokens(), result.getOutputTokens());
            this.cumulativeUsage = this.cumulativeUsage == null
                    ? turnUsage
                    : this.cumulativeUsage.plus(turnUsage.promptTokens(), turnUsage.outputTokens());
        }
        return result.getResponseText();
    }

    private static String attemptKey(String taskId, int attempt) {
        return taskId + "#" + attempt;
    }

    private List<String> resolveAllowedPaths(TurnContext turn) {
        if (turn == null || turn.allowedPaths().isEmpty()) {
            return defaultAllowedPaths;
        }
        List<String> requested = normalizeBounds(turn.allowedPaths());
        for (String bound : requested) {
            Path path = workspaceRoot.resolve(bound).normalize();
            if (defaultAllowedPaths.stream().noneMatch(prefix ->
                    path.startsWith(workspaceRoot.resolve(prefix).normalize()))) {
                throw new AgentHostException("delegated path exceeds the sidecar workspace policy");
            }
        }
        return requested;
    }

    private static List<String> normalizeBounds(List<String> raw) {
        return raw.stream().map(bound -> {
            Path path;
            try {
                path = Path.of(bound);
            } catch (InvalidPathException invalid) {
                throw new AgentHostException("invalid sidecar workspace bound", invalid);
            }
            if (bound.isBlank() || path.isAbsolute()) {
                throw new AgentHostException("sidecar bounds must be relative workspace paths");
            }
            for (Path part : path) {
                if (part.toString().equals("..")) {
                    throw new AgentHostException("sidecar bounds cannot traverse parent directories");
                }
            }
            return bound;
        }).toList();
    }

    @Override
    public void close() {
        client.close();
    }
}
