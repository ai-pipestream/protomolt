package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.CancelWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.CancelWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.HealthCheckRequest;
import ai.protomolt.proto.delegation.v1.HealthCheckResponse;
import ai.protomolt.proto.delegation.v1.WorkerWorkspaceExecutionServiceGrpc;
import ai.protomolt.proto.delegation.v1.WorkspacePathPolicy;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskFailure;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

import javax.net.ssl.SSLSession;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Private local Netty mTLS gRPC server exposing {@code WorkerWorkspaceExecutionService}.
 *
 * <p>Binds exclusively to {@code 127.0.0.1}, enforces mutual TLS ({@code ClientAuth.REQUIRE})
 * plus peer X.509 workload identity allowlisting on every RPC, validates every request against
 * {@code worker_sidecar.proto}, and enforces workspace root confinement.</p>
 */
public final class WorkerSidecarServer implements AutoCloseable {

    private static final Context.Key<SidecarWorkloadIdentity.PeerIdentity> PEER_KEY =
            Context.key("protomolt-sidecar-peer-identity");

    /** Task execution callback implemented by the local coding worker behind the sidecar. */
    @FunctionalInterface
    public interface WorkspaceTaskExecutor {
        /**
         * Executes one validated workspace task request and returns a terminal result, optionally
         * emitting progress and checkpoint frames through {@code emitter}.
         */
        WorkspaceTaskResult execute(ExecuteWorkspaceTaskRequest request,
                                    TaskEventEmitter emitter,
                                    AtomicBoolean cancelled) throws Exception;
    }

    /** Stream emitter for non-terminal progress and checkpoint frames during task execution. */
    public interface TaskEventEmitter {
        /** Emits one monotonic progress update. */
        void progress(int progressSeq, String message);

        /** Emits one resumable checkpoint frame. */
        void checkpoint(WorkspaceTaskCheckpoint checkpoint);
    }

    private final String workerIdentity;
    private final Path workspaceRoot;
    private final Server server;

    private WorkerSidecarServer(String workerIdentity, Path workspaceRoot, Server server) {
        this.workerIdentity = workerIdentity;
        this.workspaceRoot = workspaceRoot;
        this.server = server;
    }

    /**
     * Starts a local mTLS {@link WorkerSidecarServer} bound strictly to {@code 127.0.0.1:port}
     * (pass {@code 0} for an ephemeral loopback port).
     */
    public static WorkerSidecarServer startLoopback(int port,
                                                    String workerIdentity,
                                                    Path workspaceRoot,
                                                    SidecarWorkloadIdentity.TlsMaterial tls,
                                                    SidecarWorkloadIdentity.Policy allowedClients,
                                                    WorkspaceTaskExecutor executor)
            throws IOException {
        Objects.requireNonNull(workerIdentity, "workerIdentity");
        Objects.requireNonNull(workspaceRoot, "workspaceRoot");
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(allowedClients, "allowedClients");
        Objects.requireNonNull(executor, "executor");
        if (workerIdentity.isBlank()) {
            throw new IllegalArgumentException("workerIdentity must not be blank");
        }
        Path normalizedRoot = workspaceRoot.toAbsolutePath().normalize();
        if (!Files.isDirectory(normalizedRoot)) {
            throw new IllegalArgumentException("workspaceRoot must be an existing directory");
        }
        ConcurrentHashMap<String, AtomicBoolean> active = new ConcurrentHashMap<>();
        ServiceImpl service = new ServiceImpl(workerIdentity, normalizedRoot, executor, active);
        Server server = NettyServerBuilder.forAddress(
                        new InetSocketAddress("127.0.0.1", port),
                        tls.toServerCredentials())
                .intercept(new WorkloadIdentityInterceptor(allowedClients))
                .addService(service)
                .build()
                .start();
        return new WorkerSidecarServer(workerIdentity, normalizedRoot, server);
    }

    /** Returns the bound loopback port. */
    public int port() {
        return server.getPort();
    }

    /** Returns the private loopback endpoint pointing at this running server. */
    public SidecarWorkloadIdentity.Endpoint endpoint() {
        return SidecarWorkloadIdentity.Endpoint.loopback(server.getPort());
    }

    /** Returns the verified worker identity advertised by this server. */
    public String workerIdentity() {
        return workerIdentity;
    }

    /** Returns the confined workspace root enforced by this server. */
    public Path workspaceRoot() {
        return workspaceRoot;
    }

    @Override
    public void close() {
        server.shutdown();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static final class WorkloadIdentityInterceptor implements ServerInterceptor {
        private final SidecarWorkloadIdentity.Policy policy;

        WorkloadIdentityInterceptor(SidecarWorkloadIdentity.Policy policy) {
            this.policy = policy;
        }

        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                ServerCall<ReqT, RespT> call, Metadata headers,
                ServerCallHandler<ReqT, RespT> next) {
            SSLSession ssl = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            SidecarWorkloadIdentity.PeerIdentity peer =
                    SidecarWorkloadIdentity.fromSslSession(ssl);
            if (!policy.permits(peer)) {
                call.close(Status.PERMISSION_DENIED.withDescription(
                        "client workload identity verification failed"), new Metadata());
                return new ServerCall.Listener<>() { };
            }
            Context withPeer = Context.current().withValue(PEER_KEY, peer);
            return Contexts.interceptCall(withPeer, call, headers, next);
        }
    }

    private static final class ServiceImpl
            extends WorkerWorkspaceExecutionServiceGrpc.WorkerWorkspaceExecutionServiceImplBase {

        private final String workerIdentity;
        private final Path workspaceRoot;
        private final WorkspaceTaskExecutor executor;
        private final ConcurrentHashMap<String, AtomicBoolean> activeTasks;

        ServiceImpl(String workerIdentity, Path workspaceRoot, WorkspaceTaskExecutor executor,
                    ConcurrentHashMap<String, AtomicBoolean> activeTasks) {
            this.workerIdentity = workerIdentity;
            this.workspaceRoot = workspaceRoot;
            this.executor = executor;
            this.activeTasks = activeTasks;
        }

        @Override
        public void healthCheck(HealthCheckRequest request,
                                StreamObserver<HealthCheckResponse> responseObserver) {
            responseObserver.onNext(HealthCheckResponse.newBuilder()
                    .setHealthy(true)
                    .setWorkerIdentity(workerIdentity)
                    .setWorkspaceRoot(workspaceRoot.toString())
                    .setActiveTasks(activeTasks.size())
                    .build());
            responseObserver.onCompleted();
        }

        @Override
        public void cancelWorkspaceTask(CancelWorkspaceTaskRequest request,
                                        StreamObserver<CancelWorkspaceTaskResponse> observer) {
            String violation = validateMessage(request);
            if (violation != null) {
                observer.onError(Status.INVALID_ARGUMENT.withDescription(violation)
                        .asRuntimeException());
                return;
            }
            String key = taskKey(request.getTaskId(), request.getAttempt());
            AtomicBoolean flag = activeTasks.get(key);
            boolean cancelled = flag != null && flag.compareAndSet(false, true);
            observer.onNext(CancelWorkspaceTaskResponse.newBuilder()
                    .setCancelled(cancelled)
                    .setTaskId(request.getTaskId())
                    .setAttempt(request.getAttempt())
                    .build());
            observer.onCompleted();
        }

        @Override
        public void executeWorkspaceTask(ExecuteWorkspaceTaskRequest request,
                                         StreamObserver<ExecuteWorkspaceTaskResponse> observer) {
            String violation = validateMessage(request);
            if (violation != null) {
                observer.onError(Status.INVALID_ARGUMENT.withDescription(violation)
                        .asRuntimeException());
                return;
            }
            String policyError = validatePathPolicy(request.getPathPolicy());
            if (policyError != null) {
                observer.onError(Status.PERMISSION_DENIED.withDescription(policyError)
                        .asRuntimeException());
                return;
            }
            String key = taskKey(request.getTaskId(), request.getAttempt());
            AtomicBoolean cancelled = new AtomicBoolean(false);
            if (activeTasks.putIfAbsent(key, cancelled) != null) {
                observer.onError(Status.ALREADY_EXISTS.withDescription(
                        "workspace task attempt is already active").asRuntimeException());
                return;
            }
            TaskEventEmitter emitter = new TaskEventEmitter() {
                @Override
                public void progress(int progressSeq, String message) {
                    observer.onNext(ExecuteWorkspaceTaskResponse.newBuilder()
                            .setTaskId(request.getTaskId())
                            .setAttempt(request.getAttempt())
                            .setEmittedAt(now())
                            .setProgress(WorkspaceTaskProgress.newBuilder()
                                    .setProgressSeq(progressSeq)
                                    .setMessage(message))
                            .build());
                }

                @Override
                public void checkpoint(WorkspaceTaskCheckpoint checkpoint) {
                    observer.onNext(ExecuteWorkspaceTaskResponse.newBuilder()
                            .setTaskId(request.getTaskId())
                            .setAttempt(request.getAttempt())
                            .setEmittedAt(now())
                            .setCheckpoint(checkpoint)
                            .build());
                }
            };
            try {
                WorkspaceTaskResult result = executor.execute(request, emitter, cancelled);
                if (result == null) {
                    emitFailure(observer, request, "empty-result",
                            "workspace worker returned no result", true);
                } else if (result.getResponseTextBytes().size() > request.getLimits().getMaxOutputBytes()
                        || result.getArtifactsCount() > request.getLimits().getMaxArtifacts()) {
                    emitFailure(observer, request, "result-limit-exceeded",
                            "workspace result exceeds the requested output or artifact limit", false);
                } else {
                    observer.onNext(ExecuteWorkspaceTaskResponse.newBuilder()
                            .setTaskId(request.getTaskId())
                            .setAttempt(request.getAttempt())
                            .setEmittedAt(now())
                            .setCompleted(result)
                            .build());
                }
                observer.onCompleted();
            } catch (Exception e) {
                emitFailure(observer, request, "execution-failed",
                        "workspace task execution failed", true);
                observer.onCompleted();
            } finally {
                activeTasks.remove(key, cancelled);
            }
        }

        private String validatePathPolicy(WorkspacePathPolicy policy) {
            Path requestedRoot = Path.of(policy.getWorkspaceRoot()).toAbsolutePath().normalize();
            if (!requestedRoot.equals(workspaceRoot)) {
                return "requested workspace_root does not match confined sidecar workspace";
            }
            for (String allowed : policy.getAllowedPathsList()) {
                if (escapesWorkspace(allowed)) {
                    return "allowed_paths entry escapes confined workspace";
                }
            }
            for (String denied : policy.getDeniedPathsList()) {
                if (escapesWorkspace(denied)) {
                    return "denied_paths entry escapes confined workspace";
                }
            }
            return null;
        }

        private boolean escapesWorkspace(String rawPath) {
            if (rawPath == null || rawPath.isBlank()) {
                return true;
            }
            Path p = Path.of(rawPath);
            if (p.isAbsolute()) {
                return true;
            }
            Path resolved = workspaceRoot.resolve(p).normalize();
            return !resolved.startsWith(workspaceRoot);
        }

        private static void emitFailure(StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                        ExecuteWorkspaceTaskRequest request,
                                        String code, String message, boolean retryable) {
            observer.onNext(ExecuteWorkspaceTaskResponse.newBuilder()
                    .setTaskId(request.getTaskId())
                    .setAttempt(request.getAttempt())
                    .setEmittedAt(now())
                    .setFailed(WorkspaceTaskFailure.newBuilder()
                            .setCode(code)
                            .setMessage(message)
                            .setRetryable(retryable))
                    .build());
        }

        private static String validateMessage(Message message) {
            ValidationResult result = ProtoValidator.forMessageType(
                    message.getDescriptorForType()).validate(message);
            return result.valid() ? null : result.violations().toString();
        }

        private static String taskKey(String taskId, int attempt) {
            return taskId + "#" + attempt;
        }

        private static Timestamp now() {
            Instant instant = Instant.now();
            return Timestamp.newBuilder()
                    .setSeconds(instant.getEpochSecond())
                    .setNanos(instant.getNano())
                    .build();
        }
    }
}
