package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.WorkerWorkspaceExecutionServiceGrpc;
import ai.protomolt.proto.delegation.v1.WorkspacePathPolicy;
import ai.protomolt.proto.delegation.v1.WorkspaceResourceLimits;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import io.grpc.Context;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test for how a real mTLS {@link WorkerSidecarServer} ends an attempt: a hard
 * deadline, a client disconnect or a normal return. Deadlines fire when the test says so, and
 * the test waits on {@link WorkerSidecarServer#awaitIdle}, so nothing depends on wall-clock
 * timing.
 */
class WorkerSidecarTerminationIT {

    private static final Duration GENEROUS = Duration.ofSeconds(60);

    @TempDir
    Path dir;

    private final ManualDeadlines deadlines = new ManualDeadlines();
    private final List<String> cleaned = new CopyOnWriteArrayList<>();
    private final AtomicReference<WorkerSidecarServer.WorkspaceTaskExecutor> executor =
            new AtomicReference<>();
    private final AtomicReference<Runnable> onCleanup = new AtomicReference<>(() -> { });
    private Path workspace;
    private SidecarTestPki pki;
    private WorkerSidecarServer server;
    private WorkerSidecarClient client;
    private ManagedChannel rawChannel;

    @BeforeEach
    void start() throws Exception {
        workspace = Files.createDirectories(dir.resolve("workspace"));
        pki = SidecarTestPki.issue(dir.resolve("pki"));
        server = WorkerSidecarServer.startLoopback(
                0, "termination-worker", workspace, pki.serverTls(), pki.allowClient(),
                (req, emitter, cancelled) -> executor.get().execute(req, emitter, cancelled),
                req -> {
                    onCleanup.get().run();
                    cleaned.add(req.getTaskId());
                },
                deadlines);
        client = WorkerSidecarClient.connect(
                server.endpoint(), pki.clientTls(), pki.allowServer(), GENEROUS);
        rawChannel = Grpc.newChannelBuilderForAddress(
                server.endpoint().host(), server.endpoint().port(),
                pki.clientTls().toChannelCredentials(pki.allowServer())).build();
    }

    @AfterEach
    void stop() {
        rawChannel.shutdownNow();
        client.close();
        server.close();
    }

    @Test
    void aTimedOutAttemptsChildProcessIsKilledBeforeCleanupSoNothingIsWrittenAfterIt()
            throws Exception {
        Path out = workspace.resolve("out.txt");
        AtomicReference<Process> child = new AtomicReference<>();
        CountDownLatch childRunning = new CountDownLatch(1);
        AtomicBoolean executorReturned = new AtomicBoolean();
        AtomicBoolean executorReturnedAtCleanup = new AtomicBoolean();
        AtomicBoolean anythingAliveAtCleanup = new AtomicBoolean(true);
        AtomicLong sizeAtCleanup = new AtomicLong(-1);
        executor.set((req, emitter, cancelled) -> {
            // A tool that ignores SIGTERM and keeps writing into the workspace.
            Process process = new ProcessBuilder("sh", "-c",
                    "trap '' TERM; echo x >> '" + out + "'; echo ready;"
                            + " while :; do echo x >> '" + out + "'; sleep 0.05; done")
                    .redirectErrorStream(true)
                    .start();
            emitter.ownProcess(process);
            child.set(process);
            try (BufferedReader lines = new BufferedReader(new InputStreamReader(
                    process.getInputStream(), StandardCharsets.UTF_8))) {
                assertThat(lines.readLine()).isEqualTo("ready");
                childRunning.countDown();
                // Like an executor outside the host, this one ignores interruption and only
                // returns once its child has gone.
                while (process.isAlive()) {
                    try {
                        process.waitFor();
                    } catch (InterruptedException ignoredOnPurpose) {
                        // keep waiting for the child
                    }
                }
            }
            executorReturned.set(true);
            return WorkspaceTaskResult.newBuilder().setResponseText("too late").build();
        });
        onCleanup.set(() -> {
            executorReturnedAtCleanup.set(executorReturned.get());
            Process process = child.get();
            anythingAliveAtCleanup.set(process.isAlive()
                    || process.descendants().anyMatch(ProcessHandle::isAlive));
            sizeAtCleanup.set(out.toFile().length());
        });

        String taskId = UUID.randomUUID().toString();
        try (ExecutorService caller = Executors.newSingleThreadExecutor()) {
            Future<ExecuteWorkspaceTaskResponse> call = caller.submit(() -> client.executeTask(
                    request(taskId, "child", GENEROUS), event -> { }));
            assertThat(childRunning.await(30, TimeUnit.SECONDS)).isTrue();
            deadlines.expireLatest();
            assertThatThrownBy(() -> call.get(30, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(AgentHostException.class)
                    .hasMessageContaining("DEADLINE_EXCEEDED");
        }
        assertThat(server.awaitIdle(Duration.ofSeconds(30))).isTrue();

        assertThat(cleaned).containsExactly(taskId);
        assertThat(executorReturnedAtCleanup).isTrue();
        assertThat(anythingAliveAtCleanup).isFalse();
        assertThat(sizeAtCleanup.get()).isPositive();
        // The writer and its descendants were dead before cleanup, so the file cannot grow.
        assertThat(out.toFile().length()).isEqualTo(sizeAtCleanup.get());
    }

    @Test
    void anExecutorThatIgnoresInterruptionKeepsTheAttemptReservedAndCleanupWaitsForIt()
            throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        executor.set((req, emitter, cancelled) -> {
            if (req.getPrompt().equals("resistant")) {
                started.countDown();
                while (release.getCount() != 0) {
                    try {
                        release.await();
                    } catch (InterruptedException ignoredOnPurpose) {
                        // an executor outside the host may not stop when interrupted
                    }
                }
            }
            return WorkspaceTaskResult.newBuilder().setResponseText("returned").build();
        });
        String taskId = UUID.randomUUID().toString();
        var rawStub = WorkerWorkspaceExecutionServiceGrpc.newBlockingStub(rawChannel);
        var stream = rawStub.withDeadlineAfter(60, TimeUnit.SECONDS)
                .executeWorkspaceTask(request(taskId, "resistant", GENEROUS));
        assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
        deadlines.expireLatest();
        assertThatThrownBy(stream::hasNext).isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("DEADLINE_EXCEEDED");

        // The caller has its answer, but the executor still runs: no cleanup yet, and the
        // attempt cannot be started again.
        assertThat(cleaned).isEmpty();
        assertThat(client.healthCheck().getActiveTasks()).isOne();
        assertThatThrownBy(() -> client.executeTask(
                request(taskId, "normal", GENEROUS), event -> { }))
                .isInstanceOf(AgentHostException.class).hasMessageContaining("ALREADY_EXISTS");

        release.countDown();
        assertThat(server.awaitIdle(Duration.ofSeconds(30))).isTrue();
        assertThat(cleaned).containsExactly(taskId);
        assertThat(client.executeTask(request(taskId, "normal", GENEROUS), event -> { })
                .getCompleted().getResponseText()).isEqualTo("returned");
    }

    @Test
    void executorErrorReapsTheChildBeforeCleanupAndReleasesTheAttempt() throws Exception {
        String taskId = UUID.randomUUID().toString();
        Process child = new ProcessBuilder("sleep", "90").start();
        try {
            AtomicBoolean aliveAtCleanup = new AtomicBoolean(true);
            onCleanup.set(() -> aliveAtCleanup.set(child.isAlive()));
            executor.set((req, emitter, cancelled) -> {
                emitter.ownProcess(child);
                throw new AssertionError("executor invariant failed");
            });
            var failed = client.executeTask(request(taskId, "fail", GENEROUS), event -> { });
            assertThat(failed.getFailed().getCode()).isEqualTo("execution-failed");
            assertThat(aliveAtCleanup).isFalse();
            assertThat(cleaned).containsExactly(taskId);
            assertThat(deadlines.armedCount()).isZero();

            executor.set((req, emitter, cancelled) -> WorkspaceTaskResult.newBuilder().setResponseText("ok").build());
            assertThat(client.executeTask(request(taskId, "retry", GENEROUS), event -> { })
                    .getCompleted().getResponseText()).isEqualTo("ok");
            assertThat(cleaned).containsExactly(taskId, taskId);
        } finally {
            child.destroyForcibly().waitFor();
        }
    }

    @Test
    void cleanupFailureStillTerminatesTheRpcAndReleasesTheAttempt() {
        String taskId = UUID.randomUUID().toString();

        onCleanup.set(() -> {
            throw new IllegalStateException("cleanup broke");
        });
        executor.set((req, emitter, cancelled) -> {
            throw new AssertionError("executor invariant failed");
        });
        var failed = client.executeTask(request(taskId, "fail", GENEROUS), event -> { });
        assertThat(failed.getFailed().getCode()).isEqualTo("cleanup-failed");
        assertThat(deadlines.armedCount()).isZero();

        onCleanup.set(() -> {
            throw new AssertionError("cleanup invariant failed");
        });
        executor.set((req, emitter, cancelled) ->
                WorkspaceTaskResult.newBuilder().setResponseText("ok").build());
        var cleanupFailed = client.executeTask(request(taskId, "retry", GENEROUS), event -> { });
        assertThat(cleanupFailed.getFailed().getCode()).isEqualTo("cleanup-failed");

        onCleanup.set(() -> { });
        assertThat(client.executeTask(request(taskId, "retry", GENEROUS), event -> { })
                .getCompleted().getResponseText()).isEqualTo("ok");
    }

    @Test
    void aNormalReturnIsCleanedUpBeforeItsResultSoTheAttemptCanRunAgainAtOnce() {
        executor.set((req, emitter, cancelled) ->
                WorkspaceTaskResult.newBuilder().setResponseText("ok").build());
        String taskId = UUID.randomUUID().toString();
        assertThat(client.executeTask(request(taskId, "normal", GENEROUS), event -> { })
                .getCompleted().getResponseText()).isEqualTo("ok");
        assertThat(cleaned).containsExactly(taskId);
        // The reservation was released before the result was sent, so a repair turn for the
        // same attempt never races it.
        assertThat(client.executeTask(request(taskId, "normal", GENEROUS), event -> { })
                .getCompleted().getResponseText()).isEqualTo("ok");
        assertThat(cleaned).containsExactly(taskId, taskId);
    }

    @Test
    void aHardTimeoutInterruptsABlockedExecutorAndCleansUpAfterItReturns() throws Exception {
        CountDownLatch blocked = new CountDownLatch(1);
        AtomicBoolean sawCancelled = new AtomicBoolean();
        executor.set((req, emitter, cancelled) -> {
            blocked.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                sawCancelled.set(cancelled.get());
                Thread.currentThread().interrupt();
                throw e;
            }
            throw new IllegalStateException("expected the hard timeout to interrupt");
        });
        String taskId = UUID.randomUUID().toString();
        var rawStub = WorkerWorkspaceExecutionServiceGrpc.newBlockingStub(rawChannel);
        var stream = rawStub.withDeadlineAfter(60, TimeUnit.SECONDS)
                .executeWorkspaceTask(request(taskId, "block", GENEROUS));
        assertThat(blocked.await(30, TimeUnit.SECONDS)).isTrue();
        deadlines.expireLatest();
        assertThatThrownBy(stream::hasNext).isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("DEADLINE_EXCEEDED");
        assertThat(server.awaitIdle(Duration.ofSeconds(30))).isTrue();
        assertThat(sawCancelled).isTrue();
        assertThat(cleaned).containsExactly(taskId);
    }

    @Test
    void aClientDisconnectCancelsTheAttemptAndCleansUpAfterTheExecutorReturns() throws Exception {
        CountDownLatch blocked = new CountDownLatch(1);
        AtomicBoolean sawCancelled = new AtomicBoolean();
        executor.set((req, emitter, cancelled) -> {
            blocked.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                sawCancelled.set(cancelled.get());
                Thread.currentThread().interrupt();
                throw e;
            }
            throw new IllegalStateException("expected the disconnect to interrupt");
        });
        String taskId = UUID.randomUUID().toString();
        var rawStub = WorkerWorkspaceExecutionServiceGrpc.newBlockingStub(rawChannel);
        Context.CancellableContext cancellable = Context.current().withCancellation();
        try (ExecutorService caller = Executors.newSingleThreadExecutor()) {
            Future<?> call = caller.submit(() -> cancellable.run(() -> {
                var stream = rawStub.withDeadlineAfter(60, TimeUnit.SECONDS)
                        .executeWorkspaceTask(request(taskId, "disconnect", GENEROUS));
                assertThatThrownBy(() -> {
                    while (stream.hasNext()) {
                        stream.next();
                    }
                }).isInstanceOf(StatusRuntimeException.class);
            }));
            assertThat(blocked.await(30, TimeUnit.SECONDS)).isTrue();
            cancellable.cancel(null);
            call.get(30, TimeUnit.SECONDS);
        } finally {
            cancellable.close();
        }
        assertThat(server.awaitIdle(Duration.ofSeconds(30))).isTrue();
        assertThat(sawCancelled).isTrue();
        assertThat(cleaned).containsExactly(taskId);
        assertThat(deadlines.armedCount()).isZero();
    }

    private ExecuteWorkspaceTaskRequest request(String taskId, String prompt, Duration timeout) {
        return ExecuteWorkspaceTaskRequest.newBuilder()
                .setTaskId(taskId)
                .setAttempt(1)
                .setPrompt(prompt)
                .setPathPolicy(WorkspacePathPolicy.newBuilder()
                        .setWorkspaceRoot(workspace.toString())
                        .addAllowedPaths("."))
                .setLimits(WorkspaceResourceLimits.newBuilder()
                        .setTimeout(com.google.protobuf.Duration.newBuilder()
                                .setSeconds(timeout.getSeconds()))
                        .setMaxOutputBytes(1024)
                        .setMaxArtifacts(4))
                .build();
    }

    /** Deadlines that fire only when the test fires them. */
    private static final class ManualDeadlines implements WorkerSidecarServer.DeadlineTimer {
        private record Armed(Runnable onExpiry, AtomicBoolean disarmed) {
        }

        private final LinkedBlockingDeque<Armed> armed = new LinkedBlockingDeque<>();

        @Override
        public Runnable arm(Duration timeout, Runnable onExpiry) {
            Armed deadline = new Armed(onExpiry, new AtomicBoolean());
            armed.add(deadline);
            return () -> {
                deadline.disarmed().set(true);
                armed.remove(deadline);
            };
        }

        /** Fires the deadline armed last; it must still be armed. */
        void expireLatest() {
            Armed deadline = armed.pollLast();
            assertThat(deadline).as("an armed deadline").isNotNull();
            assertThat(deadline.disarmed()).isFalse();
            deadline.onExpiry().run();
        }

        int armedCount() {
            return armed.size();
        }
    }
}
