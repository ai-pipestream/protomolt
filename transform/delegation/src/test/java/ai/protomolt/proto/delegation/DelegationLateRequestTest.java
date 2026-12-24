package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.delegation.DelegationFixtures.TranscriptBuilder;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AcceptTaskRequest;
import ai.protomolt.proto.delegation.v1.CancelTaskRequest;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.RecordCheckpointRequest;
import ai.protomolt.proto.delegation.v1.ReportProgressRequest;
import ai.protomolt.proto.delegation.v1.ReviewCandidateRequest;
import ai.protomolt.proto.delegation.v1.ReviewDecision;
import ai.protomolt.proto.delegation.v1.SendTaskMessageRequest;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Message;
import com.google.protobuf.util.Timestamps;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.Named.named;

/**
 * A request that comes too late gets a code of its own, so that its sender stops sending it. Only
 * such a request gets it: one that is early, or a coordinator that cannot save, is another matter.
 */
class DelegationLateRequestTest {

    private static final String OTHER = DelegationFixtures.SECOND_WORKER;
    private static final String SECOND_TASK = DelegationFixtures.uuid("second-task");
    private static final TaskSpec SPEC = DelegationFixtures.spec("tests");
    private static final String LATE = "task-moved-on";

    private final Outage transcripts = new Outage();
    private InProcessDelegationCoordinator coordinator;
    private DelegationBridge bridge;
    private ActionCatalog catalog;

    @BeforeEach
    void start() {
        coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), Clock.systemUTC(), transcripts);
        bridge = new DelegationBridge(coordinator);
        catalog = DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);
        bridge.registerWorker(hello(WORKER));
        bridge.offer(WORKER, TASK, SPEC, Duration.ofMinutes(5), null);
        bridge.accept(WORKER, TASK, 1);
    }

    @AfterEach
    void stop() {
        bridge.close();
        coordinator.close();
    }

    @Test
    void aLateFrameLeavesTheWorkersStreamOpen() throws Exception {
        bridge.offer(WORKER, SECOND_TASK, SPEC, Duration.ofMinutes(5), null);
        bridge.accept(WORKER, SECOND_TASK, 1);
        bridge.cancel(TASK, "no longer needed");
        Transcript before = coordinator.transcript();

        assertThat(refusal("delegation-progress", progress(TASK))).isEqualTo(LATE);
        assertThat(coordinator.transcript()).isEqualTo(before);
        catalog.execute("delegation-progress", progress(SECOND_TASK));
    }

    /** Progress behind the worker's own candidate goes through when a revision is asked for. */
    @Test
    void aFrameThatIsOnlyEarlyIsNotCalledLate() throws Exception {
        bridge.submitCandidate(WORKER, TASK, candidate(1));

        assertThat(refusal("delegation-progress", progress(TASK))).isEqualTo("worker-stream-failed");
        bridge.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.revise("once more", List.of()));
        bridge.registerWorker(hello(WORKER));
        catalog.execute("delegation-progress", progress(TASK));
    }

    @Test
    void aKeyedFrameThatWasRecordedInTimeIsStillAnsweredAsRecorded() throws Exception {
        RecordCheckpointRequest request = RecordCheckpointRequest.newBuilder()
                .setWorkerId(WORKER).setTaskId(TASK).setAttempt(1)
                .setResumeToken("half-done").setIdempotencyKey("checkpoint-1").build();
        Message answer = catalog.execute("delegation-checkpoint", request);
        bridge.cancel(TASK, "no longer needed");

        assertThat(catalog.execute("delegation-checkpoint", request)).isEqualTo(answer);
        assertThat(refusal("delegation-checkpoint",
                request.toBuilder().setIdempotencyKey("checkpoint-2").build())).isEqualTo(LATE);
    }

    /** Whether the worker is there or not does not matter for an offer that lost. */
    @Test
    void anOfferToAnAbsentWorkerWaitsForItUnlessAnAttemptIsOpen() {
        assertThat(refusal("delegation-offer", offer(TASK, OTHER))).isEqualTo(LATE);
        assertThat(refusal("delegation-offer", offer(SECOND_TASK, OTHER))).isEqualTo("delegation-rejected");
        bridge.cancel(TASK, "no longer needed");
        assertThat(refusal("delegation-offer", offer(TASK, OTHER))).isEqualTo("delegation-rejected");
    }

    /** Each of them goes through once the transcript can be saved again, so none may be called late. */
    @Test
    void aCoordinatorThatCannotSaveCallsNothingLate() throws Exception {
        bridge.submitCandidate(WORKER, TASK, candidate(1));
        bridge.offer(WORKER, SECOND_TASK, SPEC, Duration.ofMinutes(5), null);
        bridge.accept(WORKER, SECOND_TASK, 1);
        Map<String, Message> requests = new LinkedHashMap<>();
        requests.put("delegation-review", ReviewCandidateRequest.newBuilder().setTaskId(TASK)
                .setAttempt(1).setRevision(1).setDecision(ReviewDecision.REVIEW_DECISION_ACCEPT)
                .setVerdict("good").build());
        requests.put("delegation-message", SendTaskMessageRequest.newBuilder().setTaskId(TASK)
                .setSender("coordinator").setRecipient(WORKER)
                .setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE).setText("a note").build());
        requests.put("delegation-progress", progress(SECOND_TASK));
        requests.put("delegation-cancel", CancelTaskRequest.newBuilder()
                .setTaskId(SECOND_TASK).setReason("no longer needed").build());

        transcripts.away = true;
        for (int round = 1; round <= 2; round++) {
            requests.forEach((tool, request) ->
                    assertThat(refusal(tool, request)).as(tool)
                            .isIn("delegation-rejected", "worker-stream-failed", "delegation-unavailable"));
        }
        transcripts.away = false;
        coordinator.reloadFromTranscript();
        bridge.registerWorker(hello(WORKER));
        for (Map.Entry<String, Message> request : requests.entrySet()) {
            catalog.execute(request.getKey(), request.getValue());
        }
    }

    /** What it remembers of the task may be behind the transcript, so it leaves the answer to the stream. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aCoordinatorThatIsClosedOrFencedCallsNoFrameLate(boolean closed) {
        bridge.offer(WORKER, SECOND_TASK, SPEC, Duration.ofMinutes(5), null);
        bridge.cancel(TASK, "no longer needed");
        assertThat(refusal("delegation-progress", progress(TASK))).isEqualTo(LATE);

        if (closed) {
            coordinator.close();
        } else {
            transcripts.away = true;
            assertThat(refusal("delegation-cancel", CancelTaskRequest.newBuilder()
                    .setTaskId(SECOND_TASK).setReason("no longer needed").build())).isEqualTo("delegation-rejected");
        }
        assertThat(refusal("delegation-progress", progress(TASK))).isEqualTo("worker-stream-failed");
    }

    /**
     * A worker that was not admitted, or that another stream has replaced, learns nothing about any
     * task: not whether it exists, whose it is or how far it is.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aSenderThatIsNotTheAdmittedWorkerIsToldNothingAboutTasks(boolean replaced) {
        AdmissionPolicy onlyTheOwner = hello -> hello.getWorkerId().equals(WORKER) || replaced
                ? AdmissionPolicy.Decision.admit() : AdmissionPolicy.Decision.reject("unknown here");
        try (var strict = new InProcessDelegationCoordinator(onlyTheOwner, CandidateReviewer.manual());
             var workers = new DelegationBridge(strict)) {
            ActionCatalog verbs = DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), workers);
            workers.registerWorker(hello(WORKER));
            workers.offer(WORKER, TASK, SPEC, Duration.ofMinutes(5), null);
            Set<List<String>> answers = new HashSet<>();
            for (Message request : List.of(
                    AcceptTaskRequest.newBuilder().setWorkerId(OTHER).setTaskId(TASK).setAttempt(1).build(),
                    AcceptTaskRequest.newBuilder().setWorkerId(OTHER).setTaskId(SECOND_TASK).setAttempt(1).build(),
                    SendTaskMessageRequest.newBuilder().setTaskId(TASK).setSender(OTHER).setRecipient("coordinator")
                            .setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE).setText("a note").build(),
                    SendTaskMessageRequest.newBuilder().setTaskId(SECOND_TASK).setSender(OTHER)
                            .setRecipient("coordinator").setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE)
                            .setText("a note").build())) {
                assertThat(workers.registerWorker(hello(OTHER)).admitted()).isEqualTo(replaced);
                if (replaced) {
                    openAnotherStream(strict, OTHER);
                }
                Transcript before = strict.transcript();
                String tool = request instanceof AcceptTaskRequest ? "delegation-accept" : "delegation-message";
                List<String> texts = new ArrayList<>();
                for (int sent = 1; sent <= 2; sent++) {
                    ActionException refused = catchThrowableOfType(
                            () -> verbs.execute(tool, request), ActionException.class);
                    assertThat(refused.code()).isIn("worker-stream-failed", "unknown-worker");
                    texts.add(refused.getMessage());
                }
                answers.add(texts);
                assertThat(strict.transcript()).as("nothing is recorded").isEqualTo(before);
            }
            assertThat(answers).as("the same answers for every task and for every request").hasSize(1);
        }
    }

    private static void openAnotherStream(InProcessDelegationCoordinator coordinator, String workerId) {
        long seq = coordinator.workerResumption(workerId)
                .lastSequence(new InProcessDelegationCoordinator.Scope("", 0)) + 1;
        Answer answer = new Answer();
        coordinator.delegate(answer).onNext(DelegateRequest.newBuilder()
                .setFrameId(DelegationFixtures.uuid("another stream " + seq)).setSeq(seq)
                .setSentAt(Timestamps.fromMillis(1_700_000_000_000L)).setHello(hello(workerId)).build());
        assertThat(answer.error).isNull();
    }

    /** The worker would start over from a state that is not the one it is told to go on with. */
    @Test
    void anOfferThatResumesNamesTheCheckpointThatWasRecorded() throws Exception {
        catalog.execute("delegation-checkpoint", RecordCheckpointRequest.newBuilder()
                .setWorkerId(WORKER).setTaskId(TASK).setAttempt(1).setResumeToken("half-done").build());
        bridge.cancel(TASK, "no longer needed");
        CheckpointReference recorded = CheckpointReference.newBuilder()
                .setAttempt(1).setCheckpointSeq(1).setResumeToken("half-done").build();

        for (CheckpointReference other : List.of(
                recorded.toBuilder().setResumeToken("made-up").build(),
                recorded.toBuilder().setCheckpointSeq(2).build(),
                recorded.toBuilder().setAttempt(2).build())) {
            assertThat(refusal("delegation-offer", offer(TASK, WORKER).toBuilder().setResumeFrom(other).build()))
                    .as(other.toString()).isEqualTo("delegation-not-recorded");
        }
        catalog.execute("delegation-offer", offer(TASK, WORKER).toBuilder().setResumeFrom(recorded).build());
    }

    /** How far a task can be, with a clock that is before or after the end of its lease. */
    static Stream<Named<Moment>> moments() {
        UnaryOperator<TranscriptBuilder> offered = log -> log.offer(TASK, WORKER, 1, SPEC);
        UnaryOperator<TranscriptBuilder> leased = log -> offered.apply(log).accept(TASK, WORKER, 1);
        UnaryOperator<TranscriptBuilder> submitted = log -> leased.apply(log).candidate(TASK, WORKER, 1, SPEC);
        UnaryOperator<TranscriptBuilder> revised =
                log -> submitted.apply(log).revisionRequested(TASK, WORKER, 1, "once more");
        UnaryOperator<TranscriptBuilder> cancelled = log -> leased.apply(log).cancel(TASK, WORKER, 1, "stop");
        return Stream.of(
                named("offered", new Moment(offered, false)),
                named("offer ran out", new Moment(offered, true)),
                named("leased", new Moment(leased, false)),
                named("lease ran out", new Moment(leased, true)),
                named("submitted", new Moment(submitted, false)),
                named("submitted long ago", new Moment(submitted, true)),
                named("revision requested", new Moment(revised, false)),
                named("accepted", new Moment(log -> submitted.apply(log).accepted(TASK, WORKER, 1, "good"), false)),
                named("rejected", new Moment(log -> offered.apply(log).reject(TASK, WORKER, 1, "busy"), false)),
                named("cancelled", new Moment(cancelled, false)),
                named("offered again", new Moment(log -> cancelled.apply(log).offer(TASK, WORKER, 2, SPEC), false)),
                named("moved", new Moment(log -> cancelled.apply(log).offer(TASK, OTHER, 2, SPEC), false)));
    }

    /** The answer before the stream may never refuse a frame that the stream would take. */
    @ParameterizedTest
    @MethodSource("moments")
    void theStreamRefusesEveryFrameThatIsCalledLate(Moment moment) {
        Map<String, UnaryOperator<TranscriptBuilder>> frames = new LinkedHashMap<>();
        for (int attempt = 1; attempt <= 3; attempt++) {
            int named = attempt;
            frames.put("accept " + attempt, log -> log.accept(TASK, WORKER, named));
            frames.put("reject " + attempt, log -> log.reject(TASK, WORKER, named, "busy"));
            frames.put("progress " + attempt, log -> log.progress(TASK, WORKER, named, 1, "halfway"));
            frames.put("checkpoint " + attempt, log -> log.checkpoint(TASK, WORKER, named, 1, "token"));
            for (int revision = 1; revision <= 3; revision++) {
                int submitted = revision;
                frames.put("candidate " + attempt + "." + revision, log ->
                        log.candidateForAttempt(TASK, WORKER, named, submitted, SPEC));
            }
        }
        frames.put("message", log -> log.workerMessage(TASK, WORKER, "a note"));

        int late = 0;
        for (Map.Entry<String, UnaryOperator<TranscriptBuilder>> frame : frames.entrySet()) {
            TranscriptBuilder log = moment.reached.apply(new TranscriptBuilder()
                    .hello(WORKER).admit(WORKER).hello(OTHER).admit(OTHER));
            InMemoryTranscriptRepository stored = new InMemoryTranscriptRepository();
            stored.save(log.build());
            Clock clock = Clock.fixed(Instant.ofEpochSecond(moment.tooLate ? 4_000_000_000L : 1_700_000_000L),
                    ZoneOffset.UTC);
            try (var restored = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                    CandidateReviewer.manual(), clock, stored, false)) {
                Answer answer = new Answer();
                StreamObserver<DelegateRequest> stream = restored.delegate(answer);
                stream.onNext(log.hello(WORKER).lastEntry().getWorkerFrame());
                assertThat(answer.error).isNull();
                DelegateRequest sent = frame.getValue().apply(log).lastEntry().getWorkerFrame();
                RuntimeException refused = catchThrowableOfType(() ->
                        restored.requireStillOpenFor(WORKER, answer, TASK, sent), RuntimeException.class);

                stream.onNext(sent);

                if (refused != null) {
                    late++;
                    assertThat(refused).isInstanceOfAny(TaskMovedOnException.class, TaskNotAssignedException.class);
                    assertThat(answer.error).as(frame.getKey() + ": " + refused.getMessage()).isNotNull();
                }
            }
        }
        assertThat(late).isPositive();
    }

    private record Moment(UnaryOperator<TranscriptBuilder> reached, boolean tooLate) {
    }

    private String refusal(String tool, Message request) {
        ActionException refused = catchThrowableOfType(() -> catalog.execute(tool, request), ActionException.class);
        assertThat(refused).as(tool + " went through").isNotNull();
        return refused.code();
    }

    private static ReportProgressRequest progress(String task) {
        return ReportProgressRequest.newBuilder().setWorkerId(WORKER).setTaskId(task)
                .setAttempt(1).setMessage("halfway").build();
    }

    private static OfferTaskRequest offer(String task, String worker) {
        return OfferTaskRequest.newBuilder().setWorkerId(worker).setTaskId(task).setSpec(SPEC).build();
    }

    private static CompletionCandidate candidate(int revision) {
        return CompletionCandidate.newBuilder().setAttempt(1).setRevision(revision)
                .setSummary("implemented and proven")
                .addEvidence(DelegationFixtures.evidence("tests"))
                .addCommits(DelegationFixtures.commit("late-request")).build();
    }

    private static WorkerHello hello(String workerId) {
        return WorkerHello.newBuilder().setWorkerId(workerId).setProtocolVersion(1)
                .setProvider("scripted").setModel("deterministic").build();
    }

    private static final class Answer implements StreamObserver<DelegateResponse> {
        private Throwable error;

        @Override
        public void onNext(DelegateResponse value) {
        }

        @Override
        public void onError(Throwable throwable) {
            error = throwable;
        }

        @Override
        public void onCompleted() {
        }
    }

    /** A repository that can be away. */
    private static final class Outage implements TranscriptRepository {
        private final InMemoryTranscriptRepository committed = new InMemoryTranscriptRepository();
        private volatile boolean away;

        @Override
        public Optional<Transcript> load() {
            requireThere();
            return committed.load();
        }

        @Override
        public void save(Transcript transcript) {
            requireThere();
            committed.save(transcript);
        }

        private void requireThere() {
            if (away) {
                throw new IllegalStateException("the transcript store is away");
            }
        }
    }
}
