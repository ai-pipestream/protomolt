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
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import javax.net.ssl.SSLSession;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Private local Netty mTLS gRPC server exposing {@code WorkerWorkspaceExecutionService}.
 *
 * <p>Binds exclusively to {@code 127.0.0.1}, enforces mutual TLS ({@code ClientAuth.REQUIRE})
 * plus peer X.509 workload identity allowlisting on every RPC, validates every request against
 * {@code worker_sidecar.proto}, enforces workspace root confinement, and enforces server-side
 * hard wall-clock deadlines and client-disconnect cancellation.</p>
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
    private final ScheduledExecutorService deadlineScheduler;
    private final ExecutorService taskWorkers;
    private final ConcurrentHashMap<String, ActiveExecution> activeTasks;

    private WorkerSidecarServer(String workerIdentity, Path workspaceRoot, Server server,
                                ScheduledExecutorService deadlineScheduler,
                                ExecutorService taskWorkers,
                                ConcurrentHashMap<String, ActiveExecution> activeTasks) {
        this.workerIdentity = workerIdentity;
        this.workspaceRoot = workspaceRoot;
        this.server = server;
        this.deadlineScheduler = deadlineScheduler;
        this.taskWorkers = taskWorkers;
        this.activeTasks = activeTasks;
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
        return startLoopback(port, workerIdentity, workspaceRoot, tls, allowedClients,
                executor, ignored -> { });
    }

    /**
     * Starts a local mTLS {@link WorkerSidecarServer} with an explicit per-task workspace cleanup
     * callback invoked once on completion, cancellation, client disconnect, or hard timeout.
     */
    public static WorkerSidecarServer startLoopback(int port,
                                                    String workerIdentity,
                                                    Path workspaceRoot,
                                                    SidecarWorkloadIdentity.TlsMaterial tls,
                                                    SidecarWorkloadIdentity.Policy allowedClients,
                                                    WorkspaceTaskExecutor executor,
                                                    Consumer<ExecuteWorkspaceTaskRequest> onCleanup)
            throws IOException {
        Objects.requireNonNull(workerIdentity, "workerIdentity");
        Objects.requireNonNull(workspaceRoot, "workspaceRoot");
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(allowedClients, "allowedClients");
        Objects.requireNonNull(executor, "executor");
        Objects.requireNonNull(onCleanup, "onCleanup");
        if (workerIdentity.isBlank()) {
            throw new IllegalArgumentException("workerIdentity must not be blank");
        }
        Path normalizedRoot = workspaceRoot.toAbsolutePath().normalize();
        if (!Files.isDirectory(normalizedRoot)) {
            throw new IllegalArgumentException("workspaceRoot must be an existing directory");
        }
        ConcurrentHashMap<String, ActiveExecution> active = new ConcurrentHashMap<>();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "worker-sidecar-deadline");
            t.setDaemon(true);
            return t;
        });
        ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        ServiceImpl service = new ServiceImpl(
                workerIdentity, normalizedRoot, executor, onCleanup, active, scheduler, workers);
        Server server = NettyServerBuilder.forAddress(
                        new InetSocketAddress("127.0.0.1", port),
                        tls.toServerCredentials())
                .intercept(new WorkloadIdentityInterceptor(allowedClients))
                .addService(service)
                .build()
                .start();
        return new WorkerSidecarServer(
                workerIdentity, normalizedRoot, server, scheduler, workers, active);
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
        activeTasks.values().forEach(ActiveExecution::cancelNow);
        server.shutdown();
        deadlineScheduler.shutdownNow();
        taskWorkers.shutdownNow();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static final class ActiveExecution {
        private final AtomicBoolean cancelled = new AtomicBoolean(false);
        private final AtomicBoolean timedOut = new AtomicBoolean(false);
        private final AtomicBoolean finished = new AtomicBoolean(false);
        private boolean cleanedUp;
        private final AtomicReference<Thread> workerThread = new AtomicReference<>();
        private final ReentrantLock observerLock = new ReentrantLock();
        private final Runnable cleanup;

        ActiveExecution(Runnable cleanup) {
            this.cleanup = cleanup;
        }

        boolean cancelNow() {
            boolean first = cancelled.compareAndSet(false, true);
            Thread thread = workerThread.get();
            if (thread != null) {
                thread.interrupt();
            }
            return first;
        }

        void disconnected() {
            if (finished.compareAndSet(false, true)) {
                cancelNow();
                Thread.startVirtualThread(this::runCleanupOnce);
            }
        }

        synchronized void runCleanupOnce() {
            if (!cleanedUp) {
                cleanedUp = true;
                cleanup.run();
            }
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
        private final Consumer<ExecuteWorkspaceTaskRequest> onCleanup;
        private final ConcurrentHashMap<String, ActiveExecution> activeTasks;
        private final ScheduledExecutorService deadlineScheduler;
        private final ExecutorService taskWorkers;

        ServiceImpl(String workerIdentity, Path workspaceRoot, WorkspaceTaskExecutor executor,
                    Consumer<ExecuteWorkspaceTaskRequest> onCleanup,
                    ConcurrentHashMap<String, ActiveExecution> activeTasks,
                    ScheduledExecutorService deadlineScheduler,
                    ExecutorService taskWorkers) {
            this.workerIdentity = workerIdentity;
            this.workspaceRoot = workspaceRoot;
            this.executor = executor;
            this.onCleanup = onCleanup;
            this.activeTasks = activeTasks;
            this.deadlineScheduler = deadlineScheduler;
            this.taskWorkers = taskWorkers;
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
            ActiveExecution active = activeTasks.get(key);
            boolean cancelled = active != null && active.cancelNow();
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
            ActiveExecution execution = new ActiveExecution(() -> onCleanup.accept(request));
            if (activeTasks.putIfAbsent(key, execution) != null) {
                observer.onError(Status.ALREADY_EXISTS.withDescription(
                        "workspace task attempt is already active").asRuntimeException());
                return;
            }
            attachDisconnectHandler(observer, execution);
            Duration hardTimeout = Duration.ofSeconds(
                    request.getLimits().getTimeout().getSeconds(),
                    request.getLimits().getTimeout().getNanos());
            ScheduledFuture<?> deadline = scheduleHardDeadline(observer, execution, hardTimeout);
            TaskEventEmitter emitter = createEmitter(request, observer, execution);
            taskWorkers.execute(() -> runTask(request, observer, execution, deadline, emitter));
        }

        private void attachDisconnectHandler(StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                             ActiveExecution execution) {
            if (observer instanceof ServerCallStreamObserver<?> serverObserver) {
                serverObserver.setOnCancelHandler(execution::disconnected);
            }
            Context.current().addListener(ctx -> execution.disconnected(), Runnable::run);
        }

        private ScheduledFuture<?> scheduleHardDeadline(
                StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                ActiveExecution execution, Duration hardTimeout) {
            return deadlineScheduler.schedule(() -> {
                execution.timedOut.set(true);
                execution.cancelNow();
                if (execution.finished.compareAndSet(false, true)) {
                    Thread.startVirtualThread(execution::runCleanupOnce);
                    execution.observerLock.lock();
                    try {
                        observer.onError(Status.DEADLINE_EXCEEDED.withDescription(
                                "workspace task exceeded hard wall-clock timeout")
                                .asRuntimeException());
                    } finally {
                        execution.observerLock.unlock();
                    }
                }
            }, hardTimeout.toNanos(), TimeUnit.NANOSECONDS);
        }

        private TaskEventEmitter createEmitter(
                ExecuteWorkspaceTaskRequest request,
                StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                ActiveExecution execution) {
            return new TaskEventEmitter() {
                @Override
                public void progress(int progressSeq, String message) {
                    emitNonTerminal(observer, execution, ExecuteWorkspaceTaskResponse.newBuilder()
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
                    emitNonTerminal(observer, execution, ExecuteWorkspaceTaskResponse.newBuilder()
                            .setTaskId(request.getTaskId())
                            .setAttempt(request.getAttempt())
                            .setEmittedAt(now())
                            .setCheckpoint(checkpoint)
                            .build());
                }
            };
        }

        private void runTask(ExecuteWorkspaceTaskRequest request,
                             StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                             ActiveExecution execution, ScheduledFuture<?> deadline,
                             TaskEventEmitter emitter) {
            execution.workerThread.set(Thread.currentThread());
            try {
                if (execution.cancelled.get()) {
                    finishWithResult(request, observer, execution, null);
                    return;
                }
                WorkspaceTaskResult result = executor.execute(request, emitter, execution.cancelled);
                finishWithResult(request, observer, execution, result);
            } catch (Exception e) {
                finishWithException(request, observer, execution);
            } finally {
                execution.workerThread.set(null);
                deadline.cancel(false);
                // Cancellation can complete the RPC while an executor still owns the workspace.
                // Keep the attempt reserved until the executor actually returns.
                try {
                    execution.runCleanupOnce();
                } finally {
                    activeTasks.remove(taskKey(request.getTaskId(), request.getAttempt()), execution);
                }
            }
        }

        private void finishWithResult(ExecuteWorkspaceTaskRequest request,
                                      StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                      ActiveExecution execution, WorkspaceTaskResult result) {
            if (!execution.finished.compareAndSet(false, true)) {
                return;
            }
            execution.observerLock.lock();
            try {
                if (execution.timedOut.get()) {
                    observer.onError(Status.DEADLINE_EXCEEDED.withDescription(
                            "workspace task exceeded hard wall-clock timeout")
                            .asRuntimeException());
                    return;
                }
                if (execution.cancelled.get()) {
                    emitFailure(observer, request, "cancelled",
                            "workspace task execution was cancelled", true);
                    observer.onCompleted();
                    return;
                }
                if (result == null) {
                    emitFailure(observer, request, "empty-result",
                            "workspace worker returned no result", true);
                } else if (result.getResponseTextBytes().size() > request.getLimits().getMaxOutputBytes()
                        || result.getArtifactsCount() > request.getLimits().getMaxArtifacts()) {
                    emitFailure(observer, request, "result-limit-exceeded",
                            "workspace result exceeds the requested output or artifact limit",
                            false);
                } else {
                    observer.onNext(ExecuteWorkspaceTaskResponse.newBuilder()
                            .setTaskId(request.getTaskId())
                            .setAttempt(request.getAttempt())
                            .setEmittedAt(now())
                            .setCompleted(result)
                            .build());
                }
                observer.onCompleted();
            } finally {
                execution.observerLock.unlock();
            }
        }

        private void finishWithException(ExecuteWorkspaceTaskRequest request,
                                         StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                         ActiveExecution execution) {
            if (!execution.finished.compareAndSet(false, true)) {
                return;
            }
            execution.observerLock.lock();
            try {
                if (execution.timedOut.get()) {
                    observer.onError(Status.DEADLINE_EXCEEDED.withDescription(
                            "workspace task exceeded hard wall-clock timeout")
                            .asRuntimeException());
                    return;
                }
                if (execution.cancelled.get()) {
                    emitFailure(observer, request, "cancelled",
                            "workspace task execution was cancelled", true);
                } else {
                    emitFailure(observer, request, "execution-failed",
                            "workspace task execution failed", true);
                }
                observer.onCompleted();
            } finally {
                execution.observerLock.unlock();
            }
        }

        private static void emitNonTerminal(StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                            ActiveExecution execution,
                                            ExecuteWorkspaceTaskResponse frame) {
            execution.observerLock.lock();
            try {
                if (!execution.finished.get() && !execution.cancelled.get()) {
                    observer.onNext(frame);
                }
            } finally {
                execution.observerLock.unlock();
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
