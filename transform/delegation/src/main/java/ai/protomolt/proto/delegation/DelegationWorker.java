package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.ActiveTask.Report;
import ai.protomolt.proto.delegation.KeptFrames.Sent;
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
import ai.protomolt.proto.delegation.v1.HelloRefusal;
import ai.protomolt.proto.delegation.v1.OpenTask;
import ai.protomolt.proto.delegation.v1.ProgressEvent;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.SessionResumption;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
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
import java.util.function.Predicate;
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
 * <p>A frame that is under way when the stream ends is lost. So the client keeps what it has sent,
 * and sends it again once it is admitted again. With its admission the coordinator says which numbers
 * it expects. A frame that it has not recorded gets the next one of them, and the coordinator passes
 * over a frame that it knows. When it ends the stream because
 * of a frame that it refuses, the attempt of that frame is given up. Everything else goes on.
 */
public final class DelegationWorker implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(DelegationWorker.class.getName());

    /** Maximum coordinator task messages buffered for the runner's host to drain. */
    private static final int MAX_BUFFERED_MESSAGES = 256;

    /**
     * How many frames are kept to be sent again. Far fewer are under way at a time, so when there are
     * more, the oldest frame counts as recorded.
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
    private final KeptFrames kept = new KeptFrames();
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
     * connection was lost, may or may not be recorded. The next one uses the same number.</p>
     *
     * <p>If that number was used before, for example by an earlier program with the same worker id,
     * the coordinator says which one it expects, and this stream sends the hello once more with
     * that number. It does not say so while another stream of the worker is connected, and one of an
     * earlier version never does. Then the stream ends with {@code INVALID_ARGUMENT}, and the
     * hello of the next {@code start()} uses the next number.</p>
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
                if (task == null) {
                    LOG.log(System.Logger.Level.WARNING, "the coordinator asks for a revision of task "
                            + frame.getTaskId() + ", which is not known here; the attempt ends with its lease");
                    return;
                }
                if (task.offer.getAttempt() != revision.getAttempt()) {
                    throw new IllegalStateException("revision names no active task");
                }
                // The result is recorded, maybe from an earlier stream, so this says nothing about other tasks.
                forget(task);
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
        giveUpEach(task -> task.leaseHasEnded(now), "its lease has ended");
        if (frame.getAdmission().hasResumption()) {
            goOnFrom(frame.getAdmission().getResumption());
        }
        kept.sendAgain(stream::send);
        for (ActiveTask task : active.values()) {
            List<Report> waiting = List.copyOf(task.waiting.values());
            task.waiting.clear();
            waiting.forEach(report -> send(task, report));
        }
    }

    /**
     * Gives up attempts that ended while this worker was away. That includes attempts that failed
     * here and whose last frames may not have arrived. Nobody tells the client that a result has
     * arrived, so only a result that has not gone out is certain to be lost. Called with the lock.
     */
    private void giveUpEach(Predicate<ActiveTask> condition, String reason) {
        Set<ActiveTask> over = new LinkedHashSet<>(active.values());
        over.addAll(kept.attempts());
        over.removeIf(condition.negate());
        List<String> reported = new ArrayList<>();
        for (ActiveTask task : over) {
            String name = "attempt " + task.offer.getAttempt() + " of task " + task.taskId;
            if (kept.lastResultOf(task).map(result -> result.left).orElse(task.inReview)) {
                reported.add(name);
            } else {
                LOG.log(System.Logger.Level.WARNING, name + " is given up, because " + reason
                        + "; what the coordinator has not recorded of it is lost");
            }
            giveUp(task);
        }
        if (!reported.isEmpty()) {
            LOG.log(System.Logger.Level.INFO, reported.size() + " attempt(s) ended after their results or failures"
                    + " were sent, and this worker does not know whether those arrived: " + String.join(", ", reported));
        }
    }

    /**
     * Takes over what the coordinator has recorded. An attempt that is not open any more is over,
     * for example because it was cancelled while this worker was away. Called with the lock.
     */
    private void goOnFrom(SessionResumption recorded) {
        Map<String, OpenTask> open = new HashMap<>();
        recorded.getOpenTasksList().forEach(task -> open.put(task.getTaskId(), task));
        giveUpEach(task -> !task.isOpen(open), "it is over for the coordinator");
        int unknown = 0;
        for (OpenTask expected : open.values()) {
            OpenTask next = kept.renumber(expected);
            sequences.put(scope(next.getTaskId(), 0), next.getNextMessageSeq());
            sequences.put(scope(next.getTaskId(), next.getAttempt()), next.getNextSeq());
            ActiveTask task = active.get(next.getTaskId());
            if (task != null) {
                task.progress = next.getNextProgressSeq() - 1;
                task.checkpoints = next.getNextCheckpointSeq() - 1;
            } else if (next.getNextSeq() == expected.getNextSeq()) {
                unknown++;
            }
        }
        if (unknown > 0) {
            LOG.log(System.Logger.Level.INFO, unknown + " open attempt(s) of worker "
                    + stream.hello.getHello().getWorkerId() + " are not known here, because another program began them"
                    + " or their offer was lost; each one ends with its lease or its review");
        }
    }

    /** The first review of a result starts when the coordinator records the result. Called with the lock. */
    private void resultArrived(ActiveTask task) {
        task.inReview = true;
        kept.of(task).stream().reduce((earlier, last) -> last).ifPresent(result -> {
            kept.removeBefore(result);
            kept.remove(result);
        });
    }

    /**
     * Deals with an error that ended the current stream while the worker was admitted. If the
     * coordinator names the frame that it refused, the attempt of that frame is over for the
     * coordinator, or misses a frame for good. A refused message ends no attempt, and its number is
     * free again. A name that this client never sent says as little as none. Called with the lock.
     */
    private void endedBy(Status.Code code, Throwable error) {
        Optional<String> name = RefusedFrameException.frameId(error);
        Optional<Sent> refused = name.flatMap(kept::withId);
        if (refused.isPresent()) {
            Sent sent = refused.get();
            kept.removeBefore(sent);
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
        for (Sent sent : kept.of(last.sender)) {
            if (sent.frame.getSeq() <= last.frame.getSeq()) {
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
     * have been read. The frame gets a second chance behind the others. If it is a message that never
     * left, its number is free then, so that the later messages of its task arrive. Called with the lock.
     */
    private void couldNotSend(Sent sent, Throwable error) {
        if (sent.suspect) {
            LOG.log(System.Logger.Level.WARNING, "the " + sent.frame.getPayloadCase() + " frame about task "
                    + sent.frame.getTaskId() + " is not sent again, because this side could not send it twice;"
                    + " it is lost", error);
            if (sent.frame.hasTaskMessage() && !sent.left) {
                kept.removeWithItsNumber(sent);
                sequences.merge(scope(sent.frame.getTaskId(), 0), -1L, Long::sum);
            } else {
                drop(sent);
            }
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
        Sent oldest = kept.oldest();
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
        // What this program has sent can still be under way, so its own number may be the higher one.
        sequences.merge(scope(task.taskId, 0), Math.max(1, frame.getOpenTask().getNextMessageSeq()), Math::max);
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
        kept.of(sender).forEach(sent -> stream.forgotten.add(sent.frame.getFrameId()));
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

    private enum State {
        /** The stream is being opened, or its hello has no answer yet. */
        HELLO_SENT,
        ADMITTED,
        /** One of the two sides has ended the stream. This side does so after a refusal. */
        ENDED
    }

    /** One stream, from its hello to its end. The fields are guarded by the lock of the worker. */
    private final class Stream implements StreamObserver<DelegateResponse> {
        private DelegateRequest hello;
        /** Whether the coordinator has already told this stream the number of its hello. */
        private boolean helloCorrected;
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
                    DelegateRequest first = hello;
                    call(observer -> observer.onNext(first));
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
                sent.left = true;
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
                if (state == State.HELLO_SENT && helloUnanswered && saysTheNumber(throwable)) {
                    calls.executeLater(this::open);
                    return;
                }
                boolean wasAdmitted = state == State.ADMITTED;
                ended(code, throwable);
                // A connection that is lost says nothing about the frames.
                if (wasAdmitted && code != Status.Code.UNAVAILABLE) {
                    endedBy(code, throwable);
                }
            } finally {
                lock.unlock();
                calls.drain();
            }
        }

        /**
         * Takes the number that the coordinator expects, so that the hello can be sent again at once.
         * That happens once for each {@link #start}. If somebody else was faster, the next one uses the
         * new number. A number that is lower than the last one stays
         * out: that coordinator misses hellos that another one may have recorded.
         */
        private boolean saysTheNumber(Throwable refusal) {
            long expected = HelloNumbers.refusal(refusal).map(HelloRefusal::getExpectedSeq).orElse(0L);
            if (expected <= hello.getSeq()) {
                return false;
            }
            if (helloCorrected) {
                sequences.put(scope("", 0), expected);
                return false;
            }
            helloCorrected = true;
            helloUnanswered = false;
            hello = hello.toBuilder().setFrameId(UUID.randomUUID().toString()).setSeq(expected)
                    .setSentAt(nowTimestamp()).build();
            return true;
        }

        @Override
        public void onCompleted() {
            ended(Status.Code.OK, null);
        }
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
}
