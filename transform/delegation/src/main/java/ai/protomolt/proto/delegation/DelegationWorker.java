package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DelegationValidation;

import ai.protomolt.proto.delegation.v1.AgentDelegationServiceGrpc;
import ai.protomolt.proto.delegation.v1.CancelledNotice;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.FailureReport;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.ProgressEvent;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/** Connects a provider-neutral {@link WorkerRunner} to the delegation bidi stream. */
public final class DelegationWorker implements AutoCloseable {

    /** Maximum coordinator task messages buffered for the runner's host to drain. */
    private static final int MAX_BUFFERED_MESSAGES = 256;

    private final ReentrantLock lock = new ReentrantLock();
    private final AgentDelegationServiceGrpc.AgentDelegationServiceStub stub;
    private final WorkerRunner runner;
    private final ExecutorService tasks = Executors.newVirtualThreadPerTaskExecutor();
    private final Map<String, ActiveTask> active = new HashMap<>();
    private final Map<String, Long> sequences = new HashMap<>();
    private final java.util.concurrent.ConcurrentLinkedQueue<TaskMessage> messages =
            new java.util.concurrent.ConcurrentLinkedQueue<>();
    private volatile CountDownLatch admission = new CountDownLatch(1);
    private volatile StreamObserver<DelegateRequest> requests;
    private volatile boolean admitted;
    private volatile Throwable streamFailure;
    private volatile boolean streamTerminated;
    /** Whether this side has ended the current stream. Guarded by the lock. */
    private boolean ended;
    /** Whether the hello of the current stream is sent and has no answer. Guarded by the lock. */
    private boolean helloUnanswered;
    private volatile boolean closed;

    /** Creates a worker bridge for one async delegation stub. */
    public DelegationWorker(AgentDelegationServiceGrpc.AgentDelegationServiceStub stub,
                            WorkerRunner runner) {
        this.stub = Objects.requireNonNull(stub, "stub");
        this.runner = Objects.requireNonNull(runner, "runner");
    }

    /**
     * Opens the stream and sends the runner's hello.
     *
     * <p>After the stream terminates (transport failure or coordinator shutdown) a
     * worker may {@code start()} again: the replacement stream re-sends the hello and
     * this instance's per-scope sequence counters carry over, so the re-hello and every
     * later frame continue the transcript's scopes instead of rewinding them. The
     * coordinator must still hold the worker's recorded transcript (a durable
     * repository, or no restart at all); a coordinator that lost the transcript
     * rejects the continued hello as a sequence gap, which is the honest answer when
     * neither side can prove continuity.</p>
     *
     * <p>That includes a worker whose hello was refused. It may {@code start()} again as soon as
     * {@link #awaitAdmission} has returned. A hello that got no answer, for example because the
     * connection was lost, may or may not be recorded. The next one uses the same number. If the
     * coordinator refuses that with {@code INVALID_ARGUMENT}, because the earlier hello is
     * recorded, the one after it uses the next number.</p>
     *
     * <p>Until the coordinator has admitted the worker again, nothing else is sent: a message or an
     * event of a task that still runs fails as it does while the stream is down. The result of
     * a task waits for the answer to the hello.</p>
     */
    public void start() {
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("worker is closed");
            }
            if (requests != null && !streamTerminated) {
                throw new IllegalStateException("worker is already started");
            }
            requests = stub.delegate(new CoordinatorObserver());
            streamTerminated = false;
            ended = false;
            helloUnanswered = false;
            streamFailure = null;
            admitted = false;
            admission = new CountDownLatch(1);
        } finally {
            lock.unlock();
        }
        send("", 0, () -> DelegateRequest.newBuilder().setHello(runner.hello()), () -> helloUnanswered = true);
    }

    /**
     * Waits for the coordinator's admission decision. After a refusal it also waits for the end of
     * the stream.
     */
    public boolean awaitAdmission(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        admission.await(timeout.toNanos(), TimeUnit.NANOSECONDS);
        return admitted;
    }

    /** Returns the terminal stream failure, when one occurred. */
    public Optional<Throwable> streamFailure() {
        return Optional.ofNullable(streamFailure);
    }

    /**
     * Returns whether the delegation stream is currently open. A host that runs
     * reconnect loops polls this after a failure or coordinator shutdown before
     * calling {@link #start()} again.
     */
    public boolean streamOpen() {
        return requests != null && !streamTerminated;
    }

    /**
     * Drains the buffered coordinator task messages in arrival order. Messages are
     * bounded at {@value MAX_BUFFERED_MESSAGES}; when the buffer is full the oldest
     * message is dropped, so a host that never drains cannot grow memory.
     */
    public java.util.List<TaskMessage> drainTaskMessages() {
        java.util.List<TaskMessage> drained = new java.util.ArrayList<>();
        TaskMessage message;
        while ((message = messages.poll()) != null) {
            drained.add(message);
        }
        return drained;
    }

    /**
     * Sends a non-transitioning task message to the coordinator. The message is
     * recorded and sequenced like any other frame but never moves the lifecycle.
     *
     * @return the emitted message, with its generated id and timestamp
     * @throws IllegalStateException if the worker is not admitted; the message was not sent then
     */
    public TaskMessage sendMessage(String taskId,
                                   ai.protomolt.proto.delegation.v1.TaskMessageKind kind,
                                   String text, String replyTo,
                                   java.util.List<ai.protomolt.proto.grpc.workflow.v1.ArtifactReference> artifacts) {
        Objects.requireNonNull(taskId, "taskId");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(text, "text");
        Objects.requireNonNull(artifacts, "artifacts");
        TaskMessage message = TaskMessage.newBuilder()
                .setMessageId(UUID.randomUUID().toString())
                .setSender(runner.hello().getWorkerId())
                .setRecipient(DelegationValidation.COORDINATOR)
                .setTaskId(taskId)
                .setKind(kind)
                .setReplyTo(replyTo == null ? "" : replyTo)
                .setText(text)
                .addAllArtifacts(artifacts)
                .setSentAt(nowTimestamp())
                .build();
        // Messages sequence in the task's attempt-0 scope on both lanes.
        send(taskId, 0, DelegateRequest.newBuilder().setTaskMessage(message));
        return message;
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            active.values().forEach(task -> task.cancelled.set(true));
            if (requests != null && !ended) {
                ended = true;
                requests.onCompleted();
            }
        } finally {
            lock.unlock();
        }
        tasks.shutdownNow();
    }

    private void handle(DelegateResponse frame) {
        DelegationValidation.validate(frame);
        switch (frame.getPayloadCase()) {
            case ADMISSION -> admission(frame.getAdmission().getAdmitted());
            case OFFER -> acceptAndRun(frame.getTaskId(), frame.getOffer());
            case RENEWAL -> {
                // The active runner continues under the advanced expiry.
            }
            case REVIEW_STARTED, REVIEW_FAILED, REVIEW_DEFERRED -> {
                // Durable review status does not start, revise or cancel work.
                // The coordinator decides separately through a bound verdict.
            }
            case EXPIRED -> stop(frame.getTaskId());
            case CANCELLATION -> cancel(frame.getTaskId(), frame.getCancellation().getReason());
            case REVISION_REQUESTED -> revise(frame.getTaskId(), frame.getRevisionRequested());
            case ACCEPTED -> {
                lock.lock();
                try {
                    active.remove(frame.getTaskId());
                } finally {
                    lock.unlock();
                }
            }
            case TASK_MESSAGE -> {
                // Non-transitioning guidance for the runner's host; buffered, never
                // delivered into the synchronous run loop.
                messages.offer(frame.getTaskMessage());
                while (messages.size() > MAX_BUFFERED_MESSAGES) {
                    messages.poll();
                }
            }
            default -> throw new IllegalArgumentException("unexpected coordinator payload");
        }
    }

    /** A refused stream is of no use. The coordinator leaves it open, so this side ends it. */
    private void admission(boolean decision) {
        boolean end;
        lock.lock();
        try {
            helloUnanswered = false;
            admitted = decision;
            end = !decision && !ended;
            ended |= end;
        } finally {
            lock.unlock();
        }
        if (end) {
            requests.onCompleted();
        }
        if (decision) {
            admission.countDown();
        }
    }

    private void acceptAndRun(String taskId, TaskOffer offer) {
        ActiveTask task = new ActiveTask(taskId, offer);
        lock.lock();
        try {
            if (active.putIfAbsent(taskId, task) != null) {
                throw new IllegalStateException("worker already has task " + taskId);
            }
        } finally {
            lock.unlock();
        }
        send(taskId, offer.getAttempt(), DelegateRequest.newBuilder()
                .setAccept(TaskAccept.newBuilder().setAttempt(offer.getAttempt())));
        execute(task, Optional.empty());
    }

    private void revise(String taskId, RevisionRequested revision) {
        ActiveTask task;
        lock.lock();
        try {
            task = active.get(taskId);
            if (task == null || task.offer.getAttempt() != revision.getAttempt()) {
                throw new IllegalStateException("revision names no active task");
            }
        } finally {
            lock.unlock();
        }
        execute(task, Optional.of(revision));
    }

    private void execute(ActiveTask task, Optional<RevisionRequested> revision) {
        tasks.submit(() -> {
            try {
                WorkerRunner.WorkerTask invocation = new WorkerRunner.WorkerTask(
                        task.taskId, task.offer, revision);
                CompletionCandidate candidate = runner.run(invocation,
                        new EventSink(task));
                awaitAnswer();
                if (task.cancelled.get()) {
                    return;
                }
                if (candidate.getAttempt() != task.offer.getAttempt()
                        || candidate.getRevision() != invocation.expectedRevision()) {
                    throw new IllegalArgumentException(
                            "runner returned the wrong attempt or revision");
                }
                DelegationValidation.validate(candidate);
                send(task.taskId, task.offer.getAttempt(),
                        DelegateRequest.newBuilder().setCompletion(candidate));
            } catch (Exception e) {
                awaitAnswer();
                if (!task.cancelled.get()) {
                    String message = e.getMessage() == null
                            ? e.getClass().getSimpleName() : e.getMessage();
                    if (message.length() > 8_192) {
                        message = message.substring(0, 8_192);
                    }
                    lock.lock();
                    try {
                        active.remove(task.taskId, task);
                    } finally {
                        lock.unlock();
                    }
                    send(task.taskId, task.offer.getAttempt(),
                            DelegateRequest.newBuilder().setFailed(
                                    FailureReport.newBuilder()
                                            .setAttempt(task.offer.getAttempt())
                                            .setError(message)));
                }
            }
        });
    }

    /**
     * Waits while the hello of the current stream has no answer. Nobody could send the result of a
     * task again if it came too early.
     */
    private void awaitAnswer() {
        try {
            admission.await();
        } catch (InterruptedException closing) {
            Thread.currentThread().interrupt();
        }
    }

    private void cancel(String taskId, String note) {
        ActiveTask task;
        lock.lock();
        try {
            task = active.remove(taskId);
            if (task == null) {
                return;
            }
            task.cancelled.set(true);
        } finally {
            lock.unlock();
        }
        send(taskId, task.offer.getAttempt(), DelegateRequest.newBuilder()
                .setCancelled(CancelledNotice.newBuilder()
                        .setAttempt(task.offer.getAttempt())
                        .setNote(note.length() <= 1_024
                                ? note : note.substring(0, 1_024))));
    }

    private void stop(String taskId) {
        lock.lock();
        try {
            ActiveTask task = active.remove(taskId);
            if (task != null) {
                task.cancelled.set(true);
            }
        } finally {
            lock.unlock();
        }
    }

    private void send(String taskId, int attempt, DelegateRequest.Builder payload) {
        send(taskId, attempt, () -> payload, () -> { });
    }

    /**
     * Sends one frame. The payload is built and the frame is checked under the lock, and only a
     * frame that passed takes its number: the coordinator ends the stream at a gap, so a frame
     * that is not sent must not leave one. That is also why only the hello is sent before the
     * worker is admitted: the coordinator drops what follows a hello that it refuses.
     *
     * @param payload builds the payload, with the event number that it carries, if any
     * @param numbered runs under the lock once the frame has passed, to take that event number
     */
    private void send(String taskId, int attempt, Supplier<DelegateRequest.Builder> payload,
                      Runnable numbered) {
        DelegateRequest frame;
        StreamObserver<DelegateRequest> target;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            if (streamTerminated || ended) {
                throw new IllegalStateException(
                        "worker stream is terminated; start() again to reconnect");
            }
            DelegateRequest.Builder built = payload.get();
            if (!admitted && !built.hasHello()) {
                throw new IllegalStateException(
                        "worker is not admitted yet; wait for the answer to its hello");
            }
            String scope = scope(taskId, attempt);
            long seq = sequences.getOrDefault(scope, 1L);
            frame = built
                    .setFrameId(UUID.randomUUID().toString())
                    .setTaskId(taskId)
                    .setSeq(seq)
                    .setSentAt(nowTimestamp())
                    .build();
            DelegationValidation.validate(frame);
            sequences.put(scope, seq + 1);
            numbered.run();
            target = requests;
        } finally {
            lock.unlock();
        }
        target.onNext(frame);
    }

    private static String scope(String taskId, int attempt) {
        return taskId + "\n" + attempt;
    }

    private static Timestamp nowTimestamp() {
        return Timestamps.fromMillis(Instant.now().toEpochMilli());
    }

    private final class CoordinatorObserver implements StreamObserver<DelegateResponse> {
        @Override
        public void onNext(DelegateResponse frame) {
            try {
                handle(frame);
            } catch (RuntimeException e) {
                streamFailure = e;
                admission.countDown();
                requests.onError(e);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            terminated(Status.fromThrowable(throwable).getCode(), throwable);
        }

        @Override
        public void onCompleted() {
            terminated(Status.Code.OK, null);
        }

        /**
         * Gives the number of a hello without an answer back. The coordinator ends the stream with
         * INVALID_ARGUMENT if the number was used before, so then the next hello needs another one.
         * All of this is done before {@link #start} can go on, which would otherwise find the end
         * of this stream in the answer to its own hello.
         */
        private void terminated(Status.Code code, Throwable failure) {
            lock.lock();
            try {
                streamFailure = failure == null ? streamFailure : failure;
                streamTerminated = true;
                if (helloUnanswered && code != Status.Code.INVALID_ARGUMENT) {
                    sequences.computeIfPresent(scope("", 0), (hello, next) -> next - 1);
                }
                helloUnanswered = false;
                admission.countDown();
            } finally {
                lock.unlock();
            }
        }
    }

    private final class EventSink implements WorkerRunner.WorkerEvents {
        private final ActiveTask task;

        private EventSink(ActiveTask task) {
            this.task = task;
        }

        @Override
        public void progress(String message) {
            send(task.taskId, task.offer.getAttempt(), () -> DelegateRequest.newBuilder()
                    .setProgress(ProgressEvent.newBuilder()
                            .setAttempt(task.offer.getAttempt())
                            .setProgressSeq(task.progress + 1)
                            .setMessage(message)), () -> task.progress++);
        }

        @Override
        public void checkpoint(Checkpoint checkpoint) {
            Objects.requireNonNull(checkpoint, "checkpoint");
            send(task.taskId, task.offer.getAttempt(), () -> DelegateRequest.newBuilder()
                    .setCheckpoint(checkpoint.toBuilder()
                            .setAttempt(task.offer.getAttempt())
                            .setCheckpointSeq(task.checkpoints + 1)), () -> task.checkpoints++);
        }

        @Override
        public void heartbeat(String note) {
            send(task.taskId, task.offer.getAttempt(), DelegateRequest.newBuilder()
                    .setHeartbeat(Heartbeat.newBuilder()
                            .setAttempt(task.offer.getAttempt())
                            .setNote(note)));
        }

        @Override
        public boolean cancelled() {
            return task.cancelled.get();
        }
    }

    private static final class ActiveTask {
        private final String taskId;
        private final TaskOffer offer;
        private final AtomicBoolean cancelled = new AtomicBoolean();
        /** Number of the last progress event sent. Guarded by the worker's lock. */
        private int progress;
        /** Number of the last checkpoint sent. Guarded by the worker's lock. */
        private int checkpoints;

        private ActiveTask(String taskId, TaskOffer offer) {
            this.taskId = taskId;
            this.offer = offer;
        }
    }
}
