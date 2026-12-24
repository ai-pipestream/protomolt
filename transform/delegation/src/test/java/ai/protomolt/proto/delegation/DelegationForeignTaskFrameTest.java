package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.delegation.DelegationFixtures.TranscriptBuilder;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.SendTaskMessageRequest;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Frames about a task that belongs to another worker. They are refused before they are stored,
 * and a transcript in which an earlier version stored one still loads.
 */
class DelegationForeignTaskFrameTest {

    private static final String OTHER = DelegationFixtures.SECOND_WORKER;
    private static final TaskSpec SPEC = DelegationFixtures.spec("tests");
    /** Before every timestamp of {@link TranscriptBuilder}, so no lease has ended. */
    private static final Clock CLOCK =
            Clock.fixed(Instant.ofEpochSecond(1_700_000_000L), ZoneOffset.UTC);

    private final InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();

    /** Every payload a worker can send for a task, in a phase in which the task's own worker may send it. */
    static Stream<Arguments> foreignWorkerFrames() {
        UnaryOperator<TranscriptBuilder> offered = log -> log;
        UnaryOperator<TranscriptBuilder> leased = log -> log.accept(TASK, WORKER, 1);
        UnaryOperator<TranscriptBuilder> cancelled =
                log -> leased.apply(log).cancel(TASK, WORKER, 1, "no longer needed");
        return Stream.of(
                foreign("accept", offered, log -> log.accept(TASK, OTHER, 1)),
                foreign("reject", offered, log -> log.reject(TASK, OTHER, 1, "busy")),
                foreign("heartbeat", leased, log -> log.heartbeat(TASK, OTHER, 1)),
                foreign("progress", leased, log -> log.progress(TASK, OTHER, 1, 1, "halfway")),
                foreign("checkpoint", leased, log -> log.checkpoint(TASK, OTHER, 1, 1, "token")),
                foreign("blocked", leased, log -> log.blocked(TASK, OTHER, 1, "no access")),
                foreign("failed", leased, log -> log.failed(TASK, OTHER, 1, "crashed")),
                foreign("completion", leased, log -> log.candidate(TASK, OTHER, 1, SPEC)),
                foreign("task message", leased, log -> log.workerMessage(TASK, OTHER, "mine?")),
                foreign("cancelled notice", cancelled, log -> log.cancelledNotice(TASK, OTHER, 1)));
    }

    @ParameterizedTest
    @MethodSource("foreignWorkerFrames")
    void aWorkerFrameForAnotherWorkersTaskIsRefusedBeforeItIsStored(
            UnaryOperator<TranscriptBuilder> phase, UnaryOperator<TranscriptBuilder> foreign) {
        TranscriptBuilder log = phase.apply(offered());
        repository.save(log.build());
        try (var coordinator = coordinator(repository)) {
            Responses responses = new Responses();
            StreamObserver<DelegateRequest> stream = coordinator.delegate(responses);
            stream.onNext(log.hello(OTHER).lastEntry().getWorkerFrame());
            Transcript before = coordinator.transcript();

            DelegateRequest refused = foreign.apply(log).lastEntry().getWorkerFrame();
            stream.onNext(refused);

            assertThat(responses.error).isNotNull();
            assertThat(Status.fromThrowable(responses.error).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(RefusedFrameException.frameId(responses.error)).contains(refused.getFrameId());
            assertThat(coordinator.transcript()).isEqualTo(before);
            assertThat(repository.load()).contains(before);
            assertLoads(before);
        }
    }

    /** The usual way to such a message: the task moved on while its first worker was away. */
    @Test
    void aMessageOfTheFormerWorkerIsRefusedAndTheNewWorkerGoesOn() {
        try (var coordinator = coordinator(repository);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER));
            bridge.registerWorker(hello(OTHER));
            bridge.offer(WORKER, TASK, SPEC, Duration.ofMinutes(5), null);
            bridge.sendWorkerMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_QUESTION, "first", "", List.of());
            bridge.reject(WORKER, TASK, 1, "busy", true);
            bridge.offer(OTHER, TASK, SPEC, Duration.ofMinutes(5), null);
            Transcript before = coordinator.transcript();

            assertThatThrownBy(() -> bridge.sendWorkerMessage(WORKER, TASK,
                    TaskMessageKind.TASK_MESSAGE_KIND_QUESTION, "late", "", List.of()))
                    .hasMessageContaining("task is assigned to another worker");

            assertThat(coordinator.transcript()).isEqualTo(before);
            assertLoads(before);
            bridge.accept(OTHER, TASK, 2);
            String next = UUID.randomUUID().toString();
            bridge.offer(WORKER, next, SPEC, Duration.ofMinutes(5), null);
            bridge.accept(WORKER, next, 1);
            coordinator.reloadFromTranscript();
            assertThat(coordinator.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.LEASED);
        }
    }

    @Test
    void aCoordinatorMessageToAWorkerWithoutTheTaskIsRefusedBeforeItIsStored() {
        repository.save(offered().accept(TASK, WORKER, 1).build());
        try (var coordinator = coordinator(repository)) {
            Transcript before = coordinator.transcript();

            assertThatThrownBy(() -> coordinator.sendMessage(OTHER, TASK,
                    TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE, "carry on", "", List.of()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(TASK).hasMessageContaining(WORKER).hasMessageContaining(OTHER);

            assertThat(coordinator.transcript()).isEqualTo(before);
            assertLoads(before);
            coordinator.sendMessage(WORKER, TASK,
                    TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE, "carry on", "", List.of());
            assertLoads(coordinator.transcript());
        }
    }

    /** A stored refusal would answer the retry of the same key as if the message had been sent. */
    @ParameterizedTest
    @MethodSource("messageDirections")
    void aRefusedKeyedMessageIsRefusedAgainOnRetry(String sender, String recipient, String code)
            throws Exception {
        try (var coordinator = coordinator(repository);
             var bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello(WORKER));
            bridge.registerWorker(hello(OTHER));
            bridge.offer(WORKER, TASK, SPEC, Duration.ofMinutes(5), null);
            var request = SendTaskMessageRequest.newBuilder().setTaskId(TASK)
                    .setSender(sender).setRecipient(recipient)
                    .setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE).setText("a note")
                    .setIdempotencyKey("note-1").build();
            for (int attempt = 0; attempt < 2; attempt++) {
                bridge.ensureWorker(hello(OTHER));
                Transcript before = coordinator.transcript();
                assertThatThrownBy(() -> catalog.execute("delegation-message", request))
                        .isInstanceOf(ActionException.class).hasMessageContaining("assigned to")
                        .extracting(refusal -> ((ActionException) refusal).code()).isEqualTo(code);
                assertThat(coordinator.transcript()).isEqualTo(before);
            }
            assertLoads(coordinator.transcript());
        }
    }

    static Stream<Arguments> messageDirections() {
        return Stream.of(arguments(OTHER, "coordinator", "task-not-assigned"),
                arguments("coordinator", OTHER, "task-not-assigned"));
    }

    /** A frame that was stored while its worker had the task is answered as stored, not refused. */
    @ParameterizedTest
    @MethodSource("framesOfTheFormerWorker")
    void aRepeatedFrameOfTheFormerWorkerIsStillRecognised(UnaryOperator<TranscriptBuilder> stored) {
        TranscriptBuilder log = stored.apply(offered().accept(TASK, WORKER, 1));
        DelegateRequest repeated = log.lastEntry().getWorkerFrame();
        if (!repeated.hasCancelled()) {
            log.cancel(TASK, WORKER, 1, "start again");
        }
        repository.save(log.offer(TASK, OTHER, 2, SPEC).build());
        try (var coordinator = coordinator(repository)) {
            Responses responses = new Responses();
            StreamObserver<DelegateRequest> stream = coordinator.delegate(responses);
            stream.onNext(log.hello(WORKER).lastEntry().getWorkerFrame());
            Transcript before = coordinator.transcript();

            stream.onNext(repeated);

            assertThat(responses.error).isNull();
            assertThat(coordinator.transcript()).isEqualTo(before);
            assertLoads(before);
        }
    }

    static Stream<Named<UnaryOperator<TranscriptBuilder>>> framesOfTheFormerWorker() {
        return Stream.of(
                named("task message", log -> log.workerMessage(TASK, WORKER, "a question")),
                named("progress", log -> log.progress(TASK, WORKER, 1, 1, "halfway")),
                named("cancelled notice", log -> log.cancel(TASK, WORKER, 1, "start again")
                        .cancelledNotice(TASK, WORKER, 1)));
    }

    @ParameterizedTest
    @MethodSource("sendersOfTheFirstWorker")
    void aRepeatedKeyedMessageIsStillAnsweredAfterTheTaskHasMoved(String sender, String recipient)
            throws Exception {
        try (var coordinator = coordinator(repository);
             var bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello(WORKER));
            bridge.registerWorker(hello(OTHER));
            bridge.offer(WORKER, TASK, SPEC, Duration.ofMinutes(5), null);
            var request = SendTaskMessageRequest.newBuilder().setTaskId(TASK)
                    .setSender(sender).setRecipient(recipient)
                    .setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE).setText("a note")
                    .setIdempotencyKey("note-1").build();
            var answer = catalog.execute("delegation-message", request);
            bridge.reject(WORKER, TASK, 1, "busy", true);
            bridge.offer(OTHER, TASK, SPEC, Duration.ofMinutes(5), null);
            Transcript before = coordinator.transcript();

            assertThat(catalog.execute("delegation-message", request)).isEqualTo(answer);
            assertThat(coordinator.transcript()).isEqualTo(before);
        }
    }

    static Stream<Arguments> sendersOfTheFirstWorker() {
        return Stream.of(arguments(WORKER, "coordinator"), arguments("coordinator", WORKER));
    }

    /** What an earlier version stored: a note, a cancelled notice, and a coordinator message. */
    @Test
    void aTranscriptThatHoldsForeignFramesLoadsWithoutThem() throws Exception {
        TranscriptBuilder log = offered().accept(TASK, WORKER, 1)
                .workerMessage(TASK, OTHER, "a stray note");
        String firstFrame = log.lastEntry().getWorkerFrame().getFrameId();
        int firstEntry = log.build().getEntriesCount();
        log.coordinatorMessage(TASK, OTHER, "a stray answer")
                .cancel(TASK, WORKER, 1, "start again")
                .cancelledNotice(TASK, OTHER, 1)
                .offer(TASK, OTHER, 2, SPEC);
        Transcript damaged = log.build();
        repository.save(damaged);

        try (var logged = new CoordinatorLog(); var coordinator = coordinator(repository)) {
            assertThat(coordinator.transcript()).isEqualTo(damaged);
            assertThat(coordinator.state().clean()).isTrue();
            assertThat(coordinator.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(logged.messages()).singleElement().asString()
                    .contains("another worker: 3,", "entry " + firstEntry, firstFrame, OTHER, TASK);

            // The scopes go on after the ignored entries, and the result is a loadable transcript.
            try (var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(hello(OTHER));
                bridge.accept(OTHER, TASK, 2);
                bridge.sendWorkerMessage(OTHER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "mine now", "", List.of());
                coordinator.sendMessage(OTHER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "yes", "", List.of());
            }
            coordinator.reloadFromTranscript();
            assertThat(coordinator.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.LEASED);
        }
    }

    /** Only frames that change nothing can be left out. Any other one is an error that names it. */
    @Test
    void aStoredFrameThatChangesAnotherWorkersTaskStopsTheLoadAndIsNamed() {
        TranscriptBuilder log = offered().accept(TASK, WORKER, 1).renew(TASK, OTHER, 1);
        String frame = log.lastEntry().getCoordinatorFrame().getFrameId();
        repository.save(log.build());

        assertThatThrownBy(() -> coordinator(repository))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(frame).hasMessageContaining(TASK)
                .hasMessageContaining(OTHER).hasMessageContaining(WORKER);
    }

    @Test
    void anOrdinaryTranscriptLoadsWithoutAWarning() throws Exception {
        repository.save(offered().accept(TASK, WORKER, 1).workerMessage(TASK, WORKER, "a question")
                .coordinatorMessage(TASK, WORKER, "an answer").cancel(TASK, WORKER, 1, "enough")
                .cancelledNotice(TASK, WORKER, 1).offer(TASK, OTHER, 2, SPEC).build());
        try (var logged = new CoordinatorLog(); var coordinator = coordinator(repository)) {
            assertThat(coordinator.state().clean()).isTrue();
            assertThat(logged.messages()).isEmpty();
        }
    }

    private static TranscriptBuilder offered() {
        return new TranscriptBuilder().hello(WORKER).admit(WORKER).hello(OTHER).admit(OTHER)
                .offer(TASK, WORKER, 1, SPEC);
    }

    private static void assertLoads(Transcript transcript) {
        InMemoryTranscriptRepository stored = new InMemoryTranscriptRepository();
        stored.save(transcript);
        try (var loaded = coordinator(stored)) {
            assertThat(loaded.transcript()).isEqualTo(transcript);
            assertThat(loaded.state().clean()).isTrue();
        }
    }

    private static InProcessDelegationCoordinator coordinator(TranscriptRepository transcripts) {
        return new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), CLOCK, transcripts, false);
    }

    private static Arguments foreign(String name, UnaryOperator<TranscriptBuilder> phase,
                                     UnaryOperator<TranscriptBuilder> frame) {
        return arguments(named(name, phase), frame);
    }

    private static WorkerHello hello(String workerId) {
        return WorkerHello.newBuilder().setWorkerId(workerId).setProtocolVersion(1)
                .setProvider("scripted").setModel("deterministic").build();
    }

    private static final class Responses implements StreamObserver<DelegateResponse> {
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

    private static final class CoordinatorLog extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(InProcessDelegationCoordinator.class.getName());
        private final List<String> messages = new ArrayList<>();

        CoordinatorLog() {
            logger.addHandler(this);
        }

        synchronized List<String> messages() {
            return List.copyOf(messages);
        }

        @Override
        public synchronized void publish(LogRecord record) {
            messages.add(record.getMessage());
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
