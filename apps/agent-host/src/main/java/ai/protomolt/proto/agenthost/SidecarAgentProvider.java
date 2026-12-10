package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.WorkspacePathPolicy;
import ai.protomolt.proto.delegation.v1.WorkspaceResourceLimits;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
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

    private final WorkerSidecarClient client;
    private final Path workspaceRoot;
    private final Duration turnTimeout;
    private final List<String> allowedPaths;
    private final Consumer<WorkspaceTaskProgress> progressListener;
    private final Consumer<WorkspaceTaskCheckpoint> checkpointListener;
    private final List<WorkspaceTaskCheckpoint> observedCheckpoints = new CopyOnWriteArrayList<>();

    private String sessionId;
    private String outputSchemaJson = "";
    private String activeProfileId = "";
    private String lastModelUsed = "";
    private Usage cumulativeUsage;

    /** Creates a sidecar provider over an already-connected {@link WorkerSidecarClient}. */
    public SidecarAgentProvider(WorkerSidecarClient client, Path workspaceRoot,
                                String savedSessionId, Duration turnTimeout) {
        this(client, workspaceRoot, savedSessionId, turnTimeout, List.of(),
                progress -> { }, checkpoint -> { });
    }

    /** Creates a sidecar provider with explicit path bounds and streaming progress/checkpoint hooks. */
    public SidecarAgentProvider(WorkerSidecarClient client,
                                Path workspaceRoot,
                                String savedSessionId,
                                Duration turnTimeout,
                                List<String> allowedPaths,
                                Consumer<WorkspaceTaskProgress> progressListener,
                                Consumer<WorkspaceTaskCheckpoint> checkpointListener) {
        this.client = Objects.requireNonNull(client, "client");
        this.workspaceRoot = Objects.requireNonNull(workspaceRoot, "workspaceRoot")
                .toAbsolutePath().normalize();
        this.sessionId = savedSessionId == null ? "" : savedSessionId;
        this.turnTimeout = Objects.requireNonNull(turnTimeout, "turnTimeout");
        this.allowedPaths = List.copyOf(Objects.requireNonNull(allowedPaths, "allowedPaths"));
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

    @Override
    public String prompt(String prompt) {
        Objects.requireNonNull(prompt, "prompt");
        ExecuteWorkspaceTaskRequest request = ExecuteWorkspaceTaskRequest.newBuilder()
                .setTaskId(UUID.randomUUID().toString())
                .setAttempt(1)
                .setSessionId(sessionId)
                .setPrompt(prompt)
                .setOutputSchemaJson(outputSchemaJson)
                .setProfileId(activeProfileId)
                .setPathPolicy(WorkspacePathPolicy.newBuilder()
                        .setWorkspaceRoot(workspaceRoot.toString())
                        .addAllAllowedPaths(allowedPaths))
                .setLimits(WorkspaceResourceLimits.newBuilder()
                        .setTimeout(com.google.protobuf.Duration.newBuilder()
                                .setSeconds(turnTimeout.getSeconds())
                                .setNanos(turnTimeout.getNano()))
                        .setMaxOutputBytes(DEFAULT_MAX_OUTPUT_BYTES)
                        .setMaxArtifacts(DEFAULT_MAX_ARTIFACTS))
                .build();
        ExecuteWorkspaceTaskResponse terminal = client.executeTask(request, event -> {
            if (event.hasProgress()) {
                progressListener.accept(event.getProgress());
            } else if (event.hasCheckpoint()) {
                observedCheckpoints.add(event.getCheckpoint());
                checkpointListener.accept(event.getCheckpoint());
            }
        });
        if (terminal.hasFailed()) {
            throw new AgentHostException("local worker sidecar failed ("
                    + terminal.getFailed().getCode() + "): " + terminal.getFailed().getMessage());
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

    @Override
    public void close() {
        client.close();
    }
}
