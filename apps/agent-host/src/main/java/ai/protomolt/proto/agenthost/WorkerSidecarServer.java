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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Private local Netty mTLS gRPC server exposing {@code WorkerWorkspaceExecutionService}.
 *
 * <p>Binds exclusively to {@code 127.0.0.1}, enforces mutual TLS ({@code ClientAuth.REQUIRE})
 * plus peer X.509 workload identity allowlisting on every RPC, validates every request against
 * {@code worker_sidecar.proto}, enforces workspace root confinement, and enforces server-side
 * hard wall-clock deadlines and client-disconnect cancellation.</p>
 *
 * <p>Termination: a hard timeout, a cancellation or a client disconnect sets the attempt's
 * cancelled flag, interrupts the executor thread and forcibly destroys every child process the
 * executor handed over through {@link TaskEventEmitter#ownProcess(Process)}, with its
 * descendants. An executor that works in-process and ignores interruption cannot be stopped
 * from here, so it must do its workspace writes in an owned child process. The cleanup
 * callback runs exactly once, from the executor's own thread after the executor has returned
 * and every owned process has exited, so no write of the attempt can land after cleanup. The
 * attempt stays reserved (a second execute of it is refused) until then.</p>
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

    /**
     * The executor's handle on its running attempt: emits non-terminal progress and checkpoint
     * frames, and hands the server the child process that does the attempt's work.
     */
    public interface TaskEventEmitter {
        /** Emits one monotonic progress update. */
        void progress(int progressSeq, String message);

        /** Emits one resumable checkpoint frame. */
        void checkpoint(WorkspaceTaskCheckpoint checkpoint);

        /**
         * Hands the server a child process doing this attempt's work. The server destroys it
         * forcibly, with its descendants, on hard timeout, cancellation or client disconnect,
         * and waits for it to exit before cleanup. A process handed over after the attempt
         * was already stopped is destroyed at once.
         */
        void ownProcess(Process child);
    }

    /** Arms the hard wall-clock deadline of one attempt. */
    @FunctionalInterface
    public interface DeadlineTimer {
        /**
         * Runs {@code onExpiry} once {@code timeout} has elapsed, unless the returned handle
         * is run first to disarm it.
         */
        Runnable arm(Duration timeout, Runnable onExpiry);
    }

    private final String workerIdentity;
    private final Path workspaceRoot;
    private final Server server;
    private final ScheduledExecutorService deadlineScheduler;
    private final ExecutorService taskWorkers;
    private final SidecarAttemptRegistry activeTasks;

    private WorkerSidecarServer(String workerIdentity, Path workspaceRoot, Server server,
                                ScheduledExecutorService deadlineScheduler,
                                ExecutorService taskWorkers,
                                SidecarAttemptRegistry activeTasks) {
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
     * callback, run once per attempt after its executor has returned and its owned processes
     * have exited, whether it completed, was cancelled, was disconnected or timed out.
     */
    public static WorkerSidecarServer startLoopback(int port,
                                                    String workerIdentity,
                                                    Path workspaceRoot,
                                                    SidecarWorkloadIdentity.TlsMaterial tls,
                                                    SidecarWorkloadIdentity.Policy allowedClients,
                                                    WorkspaceTaskExecutor executor,
                                                    Consumer<ExecuteWorkspaceTaskRequest> onCleanup)
            throws IOException {
        return startLoopback(port, workerIdentity, workspaceRoot, tls, allowedClients, executor,
                onCleanup, null);
    }

    /**
     * Starts a local mTLS {@link WorkerSidecarServer} whose hard deadlines are armed by
     * {@code deadlineTimer} instead of the server's own scheduler; {@code null} uses the
     * scheduler.
     */
    public static WorkerSidecarServer startLoopback(int port,
                                                    String workerIdentity,
                                                    Path workspaceRoot,
                                                    SidecarWorkloadIdentity.TlsMaterial tls,
                                                    SidecarWorkloadIdentity.Policy allowedClients,
                                                    WorkspaceTaskExecutor executor,
                                                    Consumer<ExecuteWorkspaceTaskRequest> onCleanup,
                                                    DeadlineTimer deadlineTimer)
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
        SidecarAttemptRegistry active = new SidecarAttemptRegistry();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "worker-sidecar-deadline");
            t.setDaemon(true);
            return t;
        });
        DeadlineTimer timer = deadlineTimer != null ? deadlineTimer : (timeout, onExpiry) -> {
            ScheduledFuture<?> armed = scheduler.schedule(
                    onExpiry, timeout.toNanos(), TimeUnit.NANOSECONDS);
            return () -> armed.cancel(false);
        };
        ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        ServiceImpl service = new ServiceImpl(
                workerIdentity, normalizedRoot, executor, onCleanup, active, timer, workers);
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

    /**
     * Waits until no attempt is reserved: every executor has returned, its owned processes
     * have exited and its cleanup has run. Returns false if that did not happen in time.
     */
    public boolean awaitIdle(Duration timeout) throws InterruptedException {
        return activeTasks.awaitEmpty(timeout);
    }

    @Override
    public void close() {
        activeTasks.forEach(SidecarAttempt::cancelNow);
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
        private final SidecarAttemptRegistry activeTasks;
        private final DeadlineTimer deadlineTimer;
        private final ExecutorService taskWorkers;

        ServiceImpl(String workerIdentity, Path workspaceRoot, WorkspaceTaskExecutor executor,
                    Consumer<ExecuteWorkspaceTaskRequest> onCleanup,
                    SidecarAttemptRegistry activeTasks,
                    DeadlineTimer deadlineTimer,
                    ExecutorService taskWorkers) {
            this.workerIdentity = workerIdentity;
            this.workspaceRoot = workspaceRoot;
            this.executor = executor;
            this.onCleanup = onCleanup;
            this.activeTasks = activeTasks;
            this.deadlineTimer = deadlineTimer;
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
            SidecarAttempt active = activeTasks.get(key);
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
            SidecarAttempt execution = new SidecarAttempt();
            if (!activeTasks.reserve(key, execution)) {
                observer.onError(Status.ALREADY_EXISTS.withDescription(
                        "workspace task attempt is already active").asRuntimeException());
                return;
            }
            attachDisconnectHandler(observer, execution);
            Duration hardTimeout = Duration.ofSeconds(
                    request.getLimits().getTimeout().getSeconds(),
                    request.getLimits().getTimeout().getNanos());
            Runnable disarmDeadline = armHardDeadline(observer, execution, hardTimeout);
            TaskEventEmitter emitter = createEmitter(request, observer, execution);
            taskWorkers.execute(() -> runTask(request, observer, execution, disarmDeadline, emitter));
        }

        private void attachDisconnectHandler(StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                             SidecarAttempt execution) {
            if (observer instanceof ServerCallStreamObserver<?> serverObserver) {
                serverObserver.setOnCancelHandler(execution::disconnected);
            }
            Context.current().addListener(ctx -> execution.disconnected(), Runnable::run);
        }

        private Runnable armHardDeadline(
                StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                SidecarAttempt execution, Duration hardTimeout) {
            return deadlineTimer.arm(hardTimeout, () -> {
                execution.timedOut.set(true);
                execution.cancelNow();
                // The caller hears about the timeout now. Cleanup waits for the executor to
                // return and its owned processes to exit (see runTask).
                if (execution.finished.compareAndSet(false, true)) {
                    execution.observerLock.lock();
                    try {
                        observer.onError(Status.DEADLINE_EXCEEDED.withDescription(
                                "workspace task exceeded hard wall-clock timeout")
                                .asRuntimeException());
                    } finally {
                        execution.observerLock.unlock();
                    }
                }
            });
        }

        private TaskEventEmitter createEmitter(
                ExecuteWorkspaceTaskRequest request,
                StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                SidecarAttempt execution) {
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

                @Override
                public void ownProcess(Process child) {
                    execution.own(child);
                }
            };
        }

        private void runTask(ExecuteWorkspaceTaskRequest request,
                             StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                             SidecarAttempt execution, Runnable disarmDeadline,
                             TaskEventEmitter emitter) {
            execution.workerThread.set(Thread.currentThread());
            WorkspaceTaskResult result = null;
            String failure = null;
            Error executorError = null;
            try {
                if (!execution.cancelled.get()) {
                    result = executor.execute(request, emitter, execution.cancelled);
                }
            } catch (Exception e) {
                failure = "execution-failed";
            } catch (Error error) {
                // Release the attempt and notify the caller before propagating the executor failure.
                executorError = error;
                failure = "execution-failed";
            } finally {
                execution.workerThread.set(null);
                disarmDeadline.run();
            }
            // Cancellation can complete the RPC while an executor still owns the workspace.
            // The attempt stays reserved, and cleanup waits, until the executor has returned
            // here and every process it handed over has exited. Both happen before the result
            // is sent, so a caller that gets it can start the attempt again at once.
            Error fatal = executorError;
            try {
                try {
                    execution.reapOwnedProcesses();
                } catch (RuntimeException | Error e) {
                    failure = "cleanup-failed";
                    fatal = chain(fatal, e);
                }
                try {
                    onCleanup.accept(request);
                } catch (RuntimeException | Error e) {
                    failure = "cleanup-failed";
                    fatal = chain(fatal, e);
                }
            } finally {
                activeTasks.release(taskKey(request.getTaskId(), request.getAttempt()), execution);
            }
            if (failure != null) {
                finishWithException(request, observer, execution, failure);
                if (fatal != null) {
                    throw fatal;
                }
            } else {
                finishWithResult(request, observer, execution, result);
            }
        }

        /** Keeps the first fatal error and suppresses any later one onto it. */
        private static Error chain(Error fatal, Throwable failure) {
            if (!(failure instanceof Error error)) {
                return fatal;
            }
            if (fatal == null) {
                return error;
            }
            if (fatal != error) {
                fatal.addSuppressed(error);
            }
            return fatal;
        }

        private void finishWithResult(ExecuteWorkspaceTaskRequest request,
                                      StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                      SidecarAttempt execution, WorkspaceTaskResult result) {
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
                                         SidecarAttempt execution, String code) {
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
                } else if (code.equals("cleanup-failed")) {
                    emitFailure(observer, request, code,
                            "workspace cleanup failed after the task ran", false);
                } else {
                    emitFailure(observer, request, code,
                            "workspace task execution failed", true);
                }
                observer.onCompleted();
            } finally {
                execution.observerLock.unlock();
            }
        }

        private static void emitNonTerminal(StreamObserver<ExecuteWorkspaceTaskResponse> observer,
                                            SidecarAttempt execution,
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
