package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DelegationValidation;

import ai.protomolt.proto.delegation.v1.AgentDelegationServiceGrpc;
import ai.protomolt.proto.delegation.v1.CancelledNotice;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateRequest.PayloadCase;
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
import io.grpc.SynchronizationContext;
import io.grpc.stub.StreamObserver;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Connects a provider-neutral {@link WorkerRunner} to the delegation bidi stream.
 *
 * <p>What happens is decided under one lock. The calls to the stream that follow from it are queued
 * under the lock, so that they keep their order, and made without it: the other side may answer on
 * the same thread, and hold a lock of its own. The runner is never called with the lock either.
 *
 * <p>Until the worker is admitted, only its hello is sent. The result of a task waits, and so does
 * its last report of each kind, over as many calls of {@link #start} as it takes.
 *
 * <p>The coordinator does not say which frames it has recorded, and one that is under way when the
 * stream ends is lost. So the client keeps what it has sent, and sends it again as it was once it is
 * admitted again. The coordinator passes over a frame that it knows. When it ends the stream because
 * of a frame that it refuses, the attempt of that frame is given up. Everything else goes on.
 */
public final class DelegationWorker implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(DelegationWorker.class.getName());

    /** Maximum coordinator task messages buffered for the runner's host to drain. */
    private static final int MAX_BUFFERED_MESSAGES = 256;

    /**
     * How many frames are kept to be sent again. Far fewer are under way at a time, so when there are
     * more, the oldest heartbeat or progress event counts as recorded, or else the oldest frame.
     */
    private static final int MAX_KEPT_FRAMES = 1_000;

    private final ReentrantLock lock = new ReentrantLock();
    /** Signalled when a stream is admitted or ends, when an attempt ends, and by close(). */
    private final Condition changed = lock.newCondition();
    private final AgentDelegationServiceGrpc.AgentDelegationServiceStub stub;
    private final WorkerRunner runner;
    private final ExecutorService tasks = Executors.newVirtualThreadPerTaskExecutor();
    private final Map<String, ActiveTask> active = new HashMap<>();
    private final Map<String, Long> sequences = new HashMap<>();
    /** What the coordinator may not have recorded, in the order in which the last stream got it. */
    private final Deque<Sent> kept = new ArrayDeque<>();
    private final java.util.concurrent.ConcurrentLinkedQueue<TaskMessage> messages =
            new java.util.concurrent.ConcurrentLinkedQueue<>();
    /** The stream of the last {@link #start}, or null before the first one. Set under the lock. */
    private volatile Stream stream;
    /** Set under the lock. No attempt is active any more then, and the stream has ended. */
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
     * <p>Until the coordinator has admitted the worker, nothing else is sent. A message fails then.
     * The results and reports of the tasks wait. An attempt whose lease ends in the meantime is
     * given up, as if the coordinator had declared that: it would refuse everything about the
     * attempt from then on, and end the new stream.</p>
     *
     * <p>A stream that cannot be opened ends at once, which {@link #streamFailure} explains. If the
     * runner has no valid hello, this method throws and nothing has changed.</p>
     */
    public void start() {
        DelegateRequest.Builder hello = DelegateRequest.newBuilder().setHello(runner.hello());
        Stream next;
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("worker is closed");
            }
            if (streamOpen()) {
                throw new IllegalStateException("worker is already started");
            }
            next = new Stream(nextFrame("", 0, hello));
            next.calls.executeLater(next::open);
            stream = next;
        } finally {
            lock.unlock();
        }
        next.calls.drain();
    }

    /**
     * Waits for the coordinator's admission decision. The wait also ends when the stream ends
     * without one, and when the worker is closed.
     */
    public boolean awaitAdmission(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        long remaining = timeout.toNanos();
        lock.lockInterruptibly();
        try {
            Stream awaited = stream;
            while (!closed && remaining > 0 && (awaited == null || awaited.state == State.HELLO_SENT)) {
                remaining = changed.awaitNanos(remaining);
                awaited = awaited == null ? stream : awaited;
            }
            return awaited != null && awaited.admitted;
        } finally {
            lock.unlock();
        }
    }

    /** Returns the terminal stream failure, when one occurred. */
    public Optional<Throwable> streamFailure() {
        Stream last = stream;
        return Optional.ofNullable(last == null ? null : last.failure);
    }

    /**
     * Returns whether the delegation stream is currently open. A host that runs
     * reconnect loops polls this after a failure or coordinator shutdown before
     * calling {@link #start()} again.
     */
    public boolean streamOpen() {
        Stream last = stream;
        return last != null && last.state != State.ENDED;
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
     * recorded and sequenced like any other frame but never moves the lifecycle. After
     * {@link #close} it is not sent. If the coordinator refuses it, for example because
     * another worker has the task now, it is lost, and only the log says so.
     *
     * @return the emitted message, with its generated id and timestamp
     * @throws IllegalStateException if the worker is not admitted; the message was not sent then. If
     *         a runner fails with this exception, also as a cause, its attempt ends without a result,
     *         and the coordinator can offer the task again when the lease ends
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
        Stream target;
        lock.lock();
        try {
            if (closed) {
                return message;
            }
            // Messages sequence in the task's attempt-0 scope on both lanes.
            target = queue(taskId, taskId, 0, DelegateRequest.newBuilder().setTaskMessage(message));
        } finally {
            lock.unlock();
        }
        target.calls.drain();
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
            List.copyOf(active.values()).forEach(this::giveUp);
            if (stream != null) {
                stream.end();
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        if (stream != null) {
            stream.calls.drain();
        }
        tasks.shutdownNow();
    }

    /** Acts on one frame of the current stream. Called with the lock. */
    private void handle(DelegateResponse frame) {
        ActiveTask task = active.get(frame.getTaskId());
        switch (frame.getPayloadCase()) {
            case ADMISSION -> admission(frame);
            case OFFER -> accept(frame, task);
            case RENEWAL -> {
                // The active runner continues under the advanced expiry.
                if (task != null) {
                    task.leaseLastsUntil(DelegationTimes.toInstant(frame.getRenewal().getExpiresAt()));
                }
            }
            case REVIEW_STARTED -> {
                if (task != null && frame.getReviewStarted().getPreviousInvocationId().isEmpty()) {
                    resultArrived(task);
                }
            }
            case REVIEW_FAILED, REVIEW_DEFERRED -> {
                // Durable review status does not start, revise or cancel work.
                // The coordinator decides separately through a bound verdict.
            }
            case EXPIRED, ACCEPTED -> giveUp(task);
            case CANCELLATION -> cancel(task, frame.getCancellation().getReason());
            case REVISION_REQUESTED -> {
                RevisionRequested revision = frame.getRevisionRequested();
                if (task == null || task.offer.getAttempt() != revision.getAttempt()) {
                    throw new IllegalStateException("revision names no active task");
                }
                // The renewal that follows says the same, unless the lease lasts longer already.
                task.inReview = false;
                task.leaseLastsUntil(DelegationTimes.toInstant(frame.getSentAt()).plus(task.leaseLength()));
                execute(task, Optional.of(revision));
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
    private void admission(DelegateResponse frame) {
        stream.helloUnanswered = false;
        stream.admitted = frame.getAdmission().getAdmitted();
        if (!stream.admitted) {
            stream.end();
            return;
        }
        stream.state = State.ADMITTED;
        changed.signalAll();
        Instant now = DelegationTimes.toInstant(frame.getSentAt());
        List.copyOf(active.values()).stream().filter(task -> task.leaseHasEnded(now)).forEach(this::giveUp);
        kept.removeIf(sent -> sent.sender instanceof ActiveTask task && task.leaseHasEnded(now));
        sendAgain();
        for (ActiveTask task : active.values()) {
            List<Report> waiting = List.copyOf(task.waiting.values());
            task.waiting.clear();
            waiting.forEach(report -> send(task, report));
        }
    }

    /**
     * Sends the kept frames once more, those of one sender after those of another. The senders that
     * may have ended an earlier stream come last.
     */
    private void sendAgain() {
        Map<Object, List<Sent>> bySender = kept.stream()
                .collect(Collectors.groupingBy(sent -> sent.sender, LinkedHashMap::new, Collectors.toList()));
        kept.clear();
        bySender.values().stream()
                .sorted(Comparator.comparing(frames -> frames.stream().anyMatch(sent -> sent.suspect)))
                .forEach(frames -> frames.forEach(stream::send));
    }

    /** The first review of a result starts when the coordinator records the result. Called with the lock. */
    private void resultArrived(ActiveTask task) {
        task.inReview = true;
        kept.stream().filter(sent -> sent.sender == task).reduce((earlier, last) -> last).ifPresent(result -> {
            forgetBefore(result);
            kept.removeFirst();
        });
    }

    /** The coordinator has read a frame of this stream, so it has recorded everything before it. */
    private void forgetBefore(Sent read) {
        while (kept.getFirst() != read) {
            kept.removeFirst();
        }
    }

    /**
     * Deals with an error that ended the current stream while the worker was admitted. If the
     * coordinator names the frame that it refused, the attempt of that frame is over for the
     * coordinator, or misses a frame for good. A refused message ends no attempt, and its number is
     * free again. A name that this client never sent says as little as none. Called with the lock.
     */
    private void endedBy(Status.Code code, Throwable error) {
        Optional<String> name = RefusedFrameException.frameId(error);
        Optional<Sent> refused = kept.stream()
                .filter(sent -> name.isPresent() && sent.frame.getFrameId().equals(name.get())).findFirst();
        if (refused.isPresent()) {
            Sent sent = refused.get();
            forgetBefore(sent);
            refuse(sent.sender, error);
            if (sent.frame.hasTaskMessage()) {
                sequences.put(scope(sent.frame.getTaskId(), 0), sent.frame.getSeq());
            }
        } else if (name.isEmpty() || !name.get().isEmpty() && !stream.forgotten.contains(name.get())) {
            endedBySomebody(code == Status.Code.INVALID_ARGUMENT, error);
        }
    }

    /**
     * Nobody says which frame ended the stream: the coordinator is an older one, or the error comes
     * from elsewhere, for example because a frame is too large for the server. If only one sender
     * used the stream, a refusal is about that one. Otherwise nobody can know. But the frames that
     * came first were read, or one of them is the bad one. After a refusal they are not sent again.
     * After any other error they get a second chance behind the others. So a bad frame holds the
     * others up for some connections at most, and none of those gets lost. Called with the lock.
     */
    private void endedBySomebody(boolean refused, Throwable error) {
        Sent last = stream.lastOfTheFirstSender;
        if (last == null) {
            return;
        }
        if (refused && !stream.severalSenders) {
            refuse(last.sender, error);
        }
        List<Sent> dropped = new ArrayList<>();
        for (Sent sent : kept) {
            if (sent.sender.equals(last.sender) && sent.frame.getSeq() <= last.frame.getSeq()) {
                if (refused || sent.suspect) {
                    dropped.add(sent);
                }
                sent.suspect = true;
            }
        }
        if (!dropped.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, dropped.size() + " frame(s) about task "
                    + last.frame.getTaskId() + " are not sent again, because the stream ended with an error that"
                    + " does not name the frame to blame; what is not recorded is lost: " + dropped.stream()
                            .map(sent -> sent.frame.getPayloadCase().name()).distinct()
                            .collect(Collectors.joining(", ")), error);
            dropped.forEach(this::drop);
        }
    }

    /**
     * This side could not send a frame, so no other one is to blame, and what went before it may never
     * have been read. The frame gets a second chance behind the others. Called with the lock.
     */
    private void couldNotSend(Sent sent, Throwable error) {
        if (sent.suspect) {
            LOG.log(System.Logger.Level.WARNING, "the " + sent.frame.getPayloadCase() + " frame about task "
                    + sent.frame.getTaskId() + " is not sent again, because this side could not send it twice;"
                    + " it is lost", error);
            drop(sent);
        }
        sent.suspect = true;
    }

    /**
     * Does not send a frame again, although nobody has said that it is recorded. If it was a result,
     * its attempt is not known to be under review any more. So it ends with its lease, and until then
     * the coordinator can still review the result, if it has it.
     */
    private void drop(Sent sent) {
        kept.remove(sent);
        if (sent.sender instanceof ActiveTask task && sent.frame.hasCompletion()) {
            task.inReview = false;
        }
    }

    /**
     * Makes room among the kept frames. The oldest one goes, whatever it is, because it has most
     * likely arrived. The coordinator refuses everything of an attempt behind a missing frame, so a
     * new report must not go in place of an old result. The log tells about every result, and
     * otherwise only once for each stream.
     */
    private void dropOldest() {
        Sent oldest = kept.getFirst();
        boolean result = oldest.frame.hasCompletion() || oldest.frame.hasFailed();
        if (result || !stream.overTheLimit) {
            LOG.log(result ? System.Logger.Level.WARNING : System.Logger.Level.INFO, "the "
                    + oldest.frame.getPayloadCase() + " frame about task " + oldest.frame.getTaskId()
                    + " is not kept any longer, because more than " + MAX_KEPT_FRAMES
                    + " frames wait for a sign that they are recorded; if the connection is dead already, it is lost");
        }
        stream.overTheLimit = true;
        stream.forgotten.add(oldest.frame.getFrameId());
        drop(oldest);
    }

    private void refuse(Object sender, Throwable error) {
        if (sender instanceof ActiveTask task) {
            LOG.log(System.Logger.Level.WARNING, "attempt " + task.offer.getAttempt() + " of task "
                    + task.taskId + " is given up, because the coordinator refuses its frames", error);
            giveUp(task);
        } else {
            LOG.log(System.Logger.Level.WARNING, "the coordinator refuses the messages about task "
                    + sender + ", so those that it has not recorded are lost", error);
            forget(sender);
        }
    }

    /** The offer of a later attempt also says that the earlier one has ended. */
    private void accept(DelegateResponse frame, ActiveTask earlier) {
        TaskOffer offer = frame.getOffer();
        if (earlier != null && earlier.offer.getAttempt() >= offer.getAttempt()) {
            throw new IllegalStateException("worker already has task " + frame.getTaskId());
        }
        ActiveTask task = new ActiveTask(frame.getTaskId(), offer);
        queue(task, DelegateRequest.newBuilder()
                .setAccept(TaskAccept.newBuilder().setAttempt(offer.getAttempt())));
        giveUp(earlier);
        active.put(task.taskId, task);
        execute(task, Optional.empty());
    }

    private void cancel(ActiveTask task, String note) {
        if (task == null) {
            return;
        }
        giveUp(task);
        queue(task, DelegateRequest.newBuilder()
                .setCancelled(CancelledNotice.newBuilder()
                        .setAttempt(task.offer.getAttempt())
                        .setNote(note.length() <= 1_024
                                ? note : note.substring(0, 1_024))));
        // The attempt is over without the notice too.
        forget(task);
    }

    /** Ends an attempt, if there is one: nothing is sent for it any more. Called with the lock. */
    private void giveUp(ActiveTask task) {
        if (task != null) {
            end(task);
            forget(task);
        }
    }

    private void end(ActiveTask task) {
        task.ended = true;
        active.remove(task.taskId, task);
        changed.signalAll();
    }

    /** Nothing of this sender is sent again. The coordinator can still refuse what is under way. */
    private void forget(Object sender) {
        kept.stream().filter(sent -> sent.sender.equals(sender))
                .forEach(sent -> stream.forgotten.add(sent.frame.getFrameId()));
        kept.removeIf(sent -> sent.sender.equals(sender));
    }

    private void execute(ActiveTask task, Optional<RevisionRequested> revision) {
        tasks.execute(() -> {
            DelegateRequest.Builder result;
            try {
                WorkerRunner.WorkerTask invocation = new WorkerRunner.WorkerTask(
                        task.taskId, task.offer, revision);
                CompletionCandidate candidate = runner.run(invocation,
                        new EventSink(task));
                if (candidate.getAttempt() != task.offer.getAttempt()
                        || candidate.getRevision() != invocation.expectedRevision()) {
                    throw new IllegalArgumentException(
                            "runner returned the wrong attempt or revision");
                }
                result = DelegateRequest.newBuilder().setCompletion(candidate);
            } catch (Exception e) {
                if (isBecauseOfAMessageNotSent(e)) {
                    abandon(task, e);
                    return;
                }
                result = failure(task, e);
            }
            deliver(task, result);
        });
    }

    /**
     * Sends the result of a task as soon as the worker is admitted, unless the attempt ends before
     * that. Nobody could send it again if it came too early.
     */
    private void deliver(ActiveTask task, DelegateRequest.Builder result) {
        Stream target;
        lock.lock();
        try {
            while (!task.ended && stream.state != State.ADMITTED) {
                changed.awaitUninterruptibly();
            }
            if (task.ended) {
                return;
            }
            try {
                target = queue(task, result);
            } catch (IllegalArgumentException invalid) {
                result = failure(task, invalid);
                target = queue(task, result);
            }
            if (result.hasFailed()) {
                end(task);
            } else {
                task.inReview = true;
            }
        } finally {
            lock.unlock();
        }
        target.calls.drain();
    }

    /**
     * Ends an attempt whose runner failed because of a message that this client did not send. That
     * says nothing about the task, and a failure would be final. So the coordinator hears nothing,
     * and can offer the task again when the lease ends.
     */
    private void abandon(ActiveTask task, Exception notSent) {
        LOG.log(System.Logger.Level.WARNING, "attempt " + task.offer.getAttempt() + " of task "
                + task.taskId + " ended without a result, because its runner sent a message while the"
                + " worker was not admitted", notSent);
        lock.lock();
        try {
            giveUp(task);
        } finally {
            lock.unlock();
        }
    }

    private static boolean isBecauseOfAMessageNotSent(Throwable failure) {
        while (failure != null && !(failure instanceof NotSentException)) {
            failure = failure.getCause();
        }
        return failure != null;
    }

    private static DelegateRequest.Builder failure(ActiveTask task, Exception e) {
        String message = e.getMessage() == null || e.getMessage().isBlank()
                ? e.getClass().getSimpleName() : e.getMessage();
        if (message.length() > 8_192) {
            message = message.substring(0, 8_192);
        }
        return DelegateRequest.newBuilder().setFailed(FailureReport.newBuilder()
                .setAttempt(task.offer.getAttempt())
                .setError(message));
    }

    private void send(ActiveTask task, Report report) {
        queue(task, report.payload().get());
        report.sent().run();
    }

    private Stream queue(ActiveTask task, DelegateRequest.Builder payload) {
        return queue(task, task.taskId, task.offer.getAttempt(), payload);
    }

    /**
     * Queues one frame for the stream. Called with the lock. Only a frame that passes the checks
     * takes its number: the coordinator ends the stream at a gap, so a frame that is not sent must
     * not leave one. That is also why nothing follows the hello before the worker is admitted: the
     * coordinator drops what follows a hello that it refuses.
     *
     * @return the stream, whose calls have to be drained without the lock
     */
    private Stream queue(Object sender, String taskId, int attempt, DelegateRequest.Builder payload) {
        Stream target = stream;
        if (target == null) {
            throw new NotSentException("worker is not started");
        }
        if (target.state == State.ENDED) {
            throw new NotSentException("worker stream is terminated; start() again to reconnect");
        }
        if (target.state == State.HELLO_SENT) {
            throw new NotSentException("worker is not admitted yet; wait for the answer to its hello");
        }
        DelegateRequest frame = nextFrame(taskId, attempt, payload);
        sequences.put(scope(taskId, attempt), frame.getSeq() + 1);
        target.send(new Sent(sender, frame));
        if (kept.size() > MAX_KEPT_FRAMES) {
            dropOldest();
        }
        return target;
    }

    /** Builds and checks the next frame of its scope. Its number is not taken yet. */
    private DelegateRequest nextFrame(String taskId, int attempt, DelegateRequest.Builder payload) {
        DelegateRequest frame = payload
                .setFrameId(UUID.randomUUID().toString())
                .setTaskId(taskId)
                .setSeq(sequences.getOrDefault(scope(taskId, attempt), 1L))
                .setSentAt(nowTimestamp())
                .build();
        DelegationValidation.validate(frame);
        return frame;
    }

    private static String scope(String taskId, int attempt) {
        return taskId + "\n" + attempt;
    }

    private static Timestamp nowTimestamp() {
        return Timestamps.fromMillis(Instant.now().toEpochMilli());
    }

    /** A frame other than the hello that came while the worker was not admitted. */
    private static final class NotSentException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        private NotSentException(String message) {
            super(message);
        }
    }

    /** One frame that the coordinator may not have recorded. Guarded by the lock of the worker. */
    private static final class Sent {
        /**
         * The {@link ActiveTask}, or the id of the task for a message about it. The coordinator counts
         * the frames of each sender on their own.
         */
        private final Object sender;
        private final DelegateRequest frame;
        /** Whether it came first on a stream that ended with an error about nobody in particular. */
        private boolean suspect;

        private Sent(Object sender, DelegateRequest frame) {
            this.sender = sender;
            this.frame = frame;
        }
    }

    private enum State {
        /** The stream is being opened, or its hello has no answer yet. */
        HELLO_SENT,
        ADMITTED,
        /** One of the two sides has ended the stream. This side does so after a refusal. */
        ENDED
    }

    /** One stream, from its hello to its end. The fields are guarded by the lock of the worker. */
    private final class Stream implements StreamObserver<DelegateResponse> {
        private final DelegateRequest hello;
        /** Makes the calls to {@link #requests}, one at a time and in the order they were queued. */
        private final SynchronizationContext calls = new SynchronizationContext((thread, failure) -> {
            LOG.log(System.Logger.Level.WARNING, "a call to the stream of the coordinator failed", failure);
            fail(failure, this.sending);
        });
        /** Null until the stream is open. Only used by {@link #calls}. */
        private StreamObserver<DelegateRequest> requests;
        /** The frame that is being sent, or null during another call. Only used by {@link #calls}. */
        private Sent sending;
        private volatile State state = State.HELLO_SENT;
        private volatile Throwable failure;
        /** The answer to the hello, also after the stream has ended. */
        private boolean admitted;
        private boolean helloUnanswered;
        /** The last frame before the second sender began. Null until something is sent. */
        private Sent lastOfTheFirstSender;
        private boolean severalSenders;
        /** Whether more frames than {@link #MAX_KEPT_FRAMES} were kept at a time. */
        private boolean overTheLimit;
        /** The ids of frames that were sent here and are not kept any more. The coordinator may refuse them. */
        private final Set<String> forgotten = Collections.newSetFromMap(new LinkedHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > MAX_KEPT_FRAMES;
            }
        });

        private Stream(DelegateRequest hello) {
            this.hello = hello;
        }

        private void open() {
            requests = stub.delegate(this);
            lock.lock();
            try {
                // The stream can have ended already, for example because there is no server.
                if (state == State.HELLO_SENT) {
                    helloUnanswered = true;
                    sequences.put(scope("", 0), hello.getSeq() + 1);
                    call(observer -> observer.onNext(hello));
                }
            } finally {
                lock.unlock();
            }
        }

        private void call(Consumer<StreamObserver<DelegateRequest>> call) {
            calls.executeLater(() -> {
                sending = null;
                if (requests != null) {
                    call.accept(requests);
                }
            });
        }

        /** Sends a frame, and keeps it. Called with the lock. */
        private void send(Sent sent) {
            severalSenders |= lastOfTheFirstSender != null && !lastOfTheFirstSender.sender.equals(sent.sender);
            if (!severalSenders) {
                lastOfTheFirstSender = sent;
            }
            kept.add(sent);
            call(observer -> {
                sending = sent;
                observer.onNext(sent.frame);
            });
        }

        /** Ends the stream from this side, if it has not ended. Called with the lock. */
        private void end() {
            if (state != State.ENDED) {
                state = State.ENDED;
                changed.signalAll();
                call(StreamObserver::onCompleted);
            }
        }

        /**
         * Ends the stream from this side because of an error.
         *
         * @param notSent the frame that this side could not send, or null if the error is about none
         */
        private void fail(Throwable cause, Sent notSent) {
            lock.lock();
            try {
                if (state != State.ENDED) {
                    ended(Status.Code.CANCELLED, cause);
                    if (notSent != null) {
                        couldNotSend(notSent, cause);
                    }
                    call(observer -> observer.onError(cause));
                }
            } finally {
                lock.unlock();
            }
            calls.drain();
        }

        /**
         * Gives the number of a hello without an answer back. The coordinator ends the stream with
         * INVALID_ARGUMENT if the number was used before, so then the next hello needs another one.
         */
        private void ended(Status.Code code, Throwable cause) {
            lock.lock();
            try {
                failure = failure == null ? cause : failure;
                if (helloUnanswered && code != Status.Code.INVALID_ARGUMENT) {
                    sequences.put(scope("", 0), hello.getSeq());
                }
                helloUnanswered = false;
                state = State.ENDED;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void onNext(DelegateResponse frame) {
            try {
                DelegationValidation.validate(frame);
                lock.lock();
                try {
                    if (state != State.ENDED) {
                        handle(frame);
                    }
                } finally {
                    lock.unlock();
                }
            } catch (RuntimeException e) {
                fail(e, null);
            }
            calls.drain();
        }

        @Override
        public void onError(Throwable throwable) {
            Status.Code code = Status.fromThrowable(throwable).getCode();
            lock.lock();
            try {
                boolean wasAdmitted = state == State.ADMITTED;
                ended(code, throwable);
                // A connection that is lost says nothing about the frames.
                if (wasAdmitted && code != Status.Code.UNAVAILABLE) {
                    endedBy(code, throwable);
                }
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void onCompleted() {
            ended(Status.Code.OK, null);
        }
    }

    /**
     * A report of a running task.
     *
     * @param payload builds the payload, with the event number that it carries, if any
     * @param sent runs once the report has passed the checks, to take that event number
     */
    private record Report(Supplier<DelegateRequest.Builder> payload, Runnable sent) {
    }

    private final class EventSink implements WorkerRunner.WorkerEvents {
        private final ActiveTask task;

        private EventSink(ActiveTask task) {
            this.task = task;
        }

        @Override
        public void progress(String message) {
            report(PayloadCase.PROGRESS, new Report(() -> DelegateRequest.newBuilder()
                    .setProgress(ProgressEvent.newBuilder()
                            .setAttempt(task.offer.getAttempt())
                            .setProgressSeq(task.progress + 1)
                            .setMessage(message)), () -> task.progress++));
        }

        @Override
        public void checkpoint(Checkpoint checkpoint) {
            Objects.requireNonNull(checkpoint, "checkpoint");
            report(PayloadCase.CHECKPOINT, new Report(() -> DelegateRequest.newBuilder()
                    .setCheckpoint(checkpoint.toBuilder()
                            .setAttempt(task.offer.getAttempt())
                            .setCheckpointSeq(task.checkpoints + 1)), () -> task.checkpoints++));
        }

        @Override
        public void heartbeat(String note) {
            report(PayloadCase.HEARTBEAT, new Report(() -> DelegateRequest.newBuilder()
                    .setHeartbeat(Heartbeat.newBuilder()
                            .setAttempt(task.offer.getAttempt())
                            .setNote(note)), () -> task.leaseEnd = task.leaseEnd.plus(task.leaseLength())));
        }

        private void report(PayloadCase kind, Report report) {
            Stream target;
            lock.lock();
            try {
                if (task.ended || task.inReview) {
                    return;
                }
                target = stream;
                if (target.state == State.ADMITTED) {
                    send(task, report);
                } else {
                    // An invalid report fails here, also if it has to wait.
                    nextFrame(task.taskId, task.offer.getAttempt(), report.payload().get());
                    task.waiting.put(kind, report);
                }
            } finally {
                lock.unlock();
            }
            target.calls.drain();
        }

        @Override
        public boolean cancelled() {
            return task.ended;
        }
    }

    /** One attempt that the coordinator has given to this worker. Guarded by the worker's lock. */
    private static final class ActiveTask {
        private final String taskId;
        private final TaskOffer offer;
        /** Whether the attempt is over, for the coordinator or because the worker was closed. */
        private volatile boolean ended;
        /** The last report of each kind that could not be sent yet. */
        private final Map<PayloadCase, Report> waiting = new EnumMap<>(PayloadCase.class);
        /** Number of the last progress event sent. */
        private int progress;
        /** Number of the last checkpoint sent. */
        private int checkpoints;
        /** The end of the lease, if the coordinator gets every heartbeat that was sent. */
        private Instant leaseEnd;
        /** Whether the attempt has sent a result and waits for its review, which has no deadline. */
        private boolean inReview;

        private ActiveTask(String taskId, TaskOffer offer) {
            this.taskId = taskId;
            this.offer = offer;
            leaseEnd = DelegationTimes.toInstant(offer.getExpiresAt());
        }

        /** How long a lease is at first, and how much each heartbeat adds to it. */
        private Duration leaseLength() {
            return Duration.ofSeconds(offer.getLeaseDuration().getSeconds(), offer.getLeaseDuration().getNanos());
        }

        /** The answer to a heartbeat can be under way, so a lease never gets shorter here. */
        private void leaseLastsUntil(Instant end) {
            leaseEnd = end.isAfter(leaseEnd) ? end : leaseEnd;
        }

        /** Whether the lease has ended for certain at a time on the clock of the coordinator. */
        private boolean leaseHasEnded(Instant now) {
            return !inReview && !leaseEnd.isAfter(now);
        }
    }
}
