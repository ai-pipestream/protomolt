package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AcceptTaskRequest;
import ai.protomolt.proto.delegation.v1.AcceptTaskResponse;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.CancelTaskRequest;
import ai.protomolt.proto.delegation.v1.CancelTaskResponse;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.OfferTaskResponse;
import ai.protomolt.proto.delegation.v1.RecordCheckpointRequest;
import ai.protomolt.proto.delegation.v1.RecordCheckpointResponse;
import ai.protomolt.proto.delegation.v1.RegisterWorkerRequest;
import ai.protomolt.proto.delegation.v1.RegisterWorkerResponse;
import ai.protomolt.proto.delegation.v1.ReportProgressRequest;
import ai.protomolt.proto.delegation.v1.ReportProgressResponse;
import ai.protomolt.proto.delegation.v1.SendTaskMessageRequest;
import ai.protomolt.proto.delegation.v1.SendTaskMessageResponse;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies caller-supplied idempotency: replay from the transcript entry that committed a keyed
 * request, conflict denial, restart durability, lost acknowledgements, and registration replay
 * limited to a live session.
 */
class DelegationIdempotencyTest {

    private static final String WORKER = "idempotent-worker";

    @Test
    void exactReplayReturnsCommittedResponseWithoutDuplicatingTranscriptEvents() throws Exception {
        InMemoryTranscriptRepository transcripts = new InMemoryTranscriptRepository();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionContext ctx = ActionContext.create();
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ctx), bridge);

            RegisterWorkerRequest regReq = RegisterWorkerRequest.newBuilder()
                    .setWorkerId(WORKER)
                    .setProvider("codex")
                    .setIdempotencyKey("reg-1")
                    .build();
            RegisterWorkerResponse reg1 = (RegisterWorkerResponse) catalog
                    .execute("delegation-worker-register", regReq);
            int entriesAfterReg = coordinator.transcript().getEntriesCount();
            RegisterWorkerResponse reg2 = (RegisterWorkerResponse) catalog
                    .execute("delegation-worker-register", regReq);
            assertThat(reg2).isEqualTo(reg1);
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterReg);

            // Offer with omitted task_id: replay must return the exact same generated task_id.
            OfferTaskRequest offerReq = OfferTaskRequest.newBuilder()
                    .setWorkerId(WORKER)
                    .setSpec(spec("build project"))
                    .setLeaseSeconds(60)
                    .setIdempotencyKey("offer-req:1")
                    .build();
            OfferTaskResponse offer1 = (OfferTaskResponse) catalog
                    .execute("delegation-offer", offerReq);
            int entriesAfterOffer = coordinator.transcript().getEntriesCount();
            OfferTaskResponse offer2 = (OfferTaskResponse) catalog
                    .execute("delegation-offer", offerReq);
            assertThat(offer2).isEqualTo(offer1);
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterOffer);

            String taskId = offer1.getTaskId();
            AcceptTaskRequest acceptReq = AcceptTaskRequest.newBuilder()
                    .setWorkerId(WORKER).setTaskId(taskId).setAttempt(1)
                    .setIdempotencyKey("accept-1").build();
            AcceptTaskResponse accept1 = (AcceptTaskResponse) catalog
                    .execute("delegation-accept", acceptReq);
            int entriesAfterAccept = coordinator.transcript().getEntriesCount();
            AcceptTaskResponse accept2 = (AcceptTaskResponse) catalog
                    .execute("delegation-accept", acceptReq);
            assertThat(accept2).isEqualTo(accept1);
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterAccept);

            ReportProgressRequest progReq = ReportProgressRequest.newBuilder()
                    .setWorkerId(WORKER).setTaskId(taskId).setAttempt(1)
                    .setMessage("compiled").setIdempotencyKey("prog-1").build();
            ReportProgressResponse prog1 = (ReportProgressResponse) catalog
                    .execute("delegation-progress", progReq);
            int entriesAfterProg = coordinator.transcript().getEntriesCount();
            ReportProgressResponse prog2 = (ReportProgressResponse) catalog
                    .execute("delegation-progress", progReq);
            assertThat(prog2).isEqualTo(prog1);
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterProg);

            RecordCheckpointRequest cpReq = RecordCheckpointRequest.newBuilder()
                    .setWorkerId(WORKER).setTaskId(taskId).setAttempt(1)
                    .setResumeToken("tok-1").setIdempotencyKey("cp-1").build();
            RecordCheckpointResponse cp1 = (RecordCheckpointResponse) catalog
                    .execute("delegation-checkpoint", cpReq);
            int entriesAfterCp = coordinator.transcript().getEntriesCount();
            RecordCheckpointResponse cp2 = (RecordCheckpointResponse) catalog
                    .execute("delegation-checkpoint", cpReq);
            assertThat(cp2).isEqualTo(cp1);
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterCp);

            SendTaskMessageRequest msgReq = SendTaskMessageRequest.newBuilder()
                    .setTaskId(taskId).setSender("coordinator").setRecipient(WORKER)
                    .setKind(TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE)
                    .setText("keep going").setIdempotencyKey("msg-1").build();
            SendTaskMessageResponse msg1 = (SendTaskMessageResponse) catalog
                    .execute("delegation-message", msgReq);
            int entriesAfterMsg = coordinator.transcript().getEntriesCount();
            SendTaskMessageResponse msg2 = (SendTaskMessageResponse) catalog
                    .execute("delegation-message", msgReq);
            assertThat(msg2).isEqualTo(msg1);
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterMsg);

            CancelTaskRequest cancelReq = CancelTaskRequest.newBuilder()
                    .setTaskId(taskId).setReason("done testing")
                    .setIdempotencyKey("cancel-1").build();
            CancelTaskResponse cancel1 = (CancelTaskResponse) catalog
                    .execute("delegation-cancel", cancelReq);
            int entriesAfterCancel = coordinator.transcript().getEntriesCount();
            CancelTaskResponse cancel2 = (CancelTaskResponse) catalog
                    .execute("delegation-cancel", cancelReq);
            assertThat(cancel2).isEqualTo(cancel1);
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterCancel);
        }
    }

    @Test
    void conflictingPayloadFailsClosedAndReplaySurvivesRestart() throws Exception {
        InMemoryTranscriptRepository transcripts = new InMemoryTranscriptRepository();
        OfferTaskRequest originalOffer = OfferTaskRequest.newBuilder()
                .setWorkerId(WORKER)
                .setSpec(spec("first objective"))
                .setLeaseSeconds(60)
                .setIdempotencyKey("offer-restart-1")
                .build();
        OfferTaskResponse firstResponse;
        int entriesAfterFirstRun;

        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            catalog.execute("delegation-worker-register",
                    RegisterWorkerRequest.newBuilder().setWorkerId(WORKER).build());
            firstResponse = (OfferTaskResponse) catalog.execute("delegation-offer", originalOffer);
            entriesAfterFirstRun = coordinator.transcript().getEntriesCount();

            OfferTaskRequest conflicting = originalOffer.toBuilder()
                    .setSpec(spec("different objective")).build();
            assertThatThrownBy(() -> catalog.execute("delegation-offer", conflicting))
                    .isInstanceOf(ActionException.class)
                    .extracting(e -> ((ActionException) e).code())
                    .isEqualTo("idempotency-conflict");
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(entriesAfterFirstRun);
        }

        // Restart coordinator and bridge over the same transcript: the keyed offer's binding
        // is on the entry that committed it.
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge restartedBridge = new DelegationBridge(restarted)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), restartedBridge);
            OfferTaskResponse replayed = (OfferTaskResponse) catalog.execute(
                    "delegation-offer", originalOffer);
            assertThat(replayed).isEqualTo(firstResponse);
            assertThat(restarted.transcript().getEntriesCount()).isEqualTo(entriesAfterFirstRun);

            OfferTaskRequest conflictingAfterRestart = originalOffer.toBuilder()
                    .setLeaseSeconds(120).build();
            assertThatThrownBy(() -> catalog.execute("delegation-offer", conflictingAfterRestart))
                    .isInstanceOf(ActionException.class)
                    .extracting(e -> ((ActionException) e).code())
                    .isEqualTo("idempotency-conflict");
        }
    }

    @Test
    void aFencedRetryReplaysTheCommittedOfferWithoutAnotherWrite() throws Exception {
        FaultInjectingTranscripts transcripts = new FaultInjectingTranscripts();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello());
            OfferTaskRequest request = OfferTaskRequest.newBuilder()
                    .setWorkerId(WORKER).setSpec(spec("single offer"))
                    .setLeaseSeconds(60).setIdempotencyKey("offer-retry").build();

            transcripts.rejectNextSaves(1);
            transcripts.loseNextAcknowledgement();
            OfferTaskResponse response = (OfferTaskResponse) catalog.execute("delegation-offer", request);

            assertThat(transcripts.acknowledgementsLost()).isOne();
            assertThat(response.getTaskId()).isNotBlank();
            assertThat(offersOf(coordinator.transcript(), response.getTaskId())).isOne();
            assertThat(coordinator.state().tasks()).hasSize(1);
            assertThat(coordinator.isPublicationFenced()).isFalse();
            assertThat(catalog.execute("delegation-offer", request)).isEqualTo(response);
        }
    }

    @Test
    void twoRejectedWritesReportTheConflictWithoutAThirdAttempt() throws Exception {
        FaultInjectingTranscripts transcripts = new FaultInjectingTranscripts();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello());
            OfferTaskRequest request = OfferTaskRequest.newBuilder()
                    .setWorkerId(WORKER).setSpec(spec("no third write"))
                    .setLeaseSeconds(60).setIdempotencyKey("offer-rejected").build();

            transcripts.rejectNextSaves(2);
            assertThatThrownBy(() -> catalog.execute("delegation-offer", request))
                    .isInstanceOf(ActionException.class)
                    .hasMessageContaining("revision conflict");
            assertThat(coordinator.state().tasks()).isEmpty();
            assertThat(coordinator.isPublicationFenced()).isFalse();
        }
    }

    @Test
    void aKeyedRequestIsUnavailableAndNotRejectedWhileTheTranscriptCannotBeReached() throws Exception {
        FaultInjectingTranscripts transcripts = new FaultInjectingTranscripts();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello());
            String taskId = UUID.randomUUID().toString();
            bridge.offer(WORKER, taskId, spec("outlast an outage"), Duration.ofMinutes(5), null);
            bridge.accept(WORKER, taskId, 1);
            RecordCheckpointRequest request = RecordCheckpointRequest.newBuilder()
                    .setWorkerId(WORKER).setTaskId(taskId).setAttempt(1)
                    .setResumeToken("half-done").setIdempotencyKey("checkpoint-outage").build();

            transcripts.unreachable(true);
            for (int attempt = 1; attempt <= 2; attempt++) {
                assertThatThrownBy(() -> catalog.execute("delegation-checkpoint", request))
                        .isInstanceOfSatisfying(ActionException.class, failure -> {
                            assertThat(failure.code()).isEqualTo("delegation-unavailable");
                            assertThat(failure).hasMessageContaining("the transcript store is away")
                                    .hasRootCauseMessage("the transcript store is away");
                        });
            }

            transcripts.unreachable(false);
            // The failed save closed the worker's stream.
            assertThatThrownBy(() -> catalog.execute("delegation-checkpoint", request))
                    .isInstanceOfSatisfying(ActionException.class, failure ->
                            assertThat(failure.code()).isEqualTo("worker-stream-failed"));
            bridge.registerWorker(hello());
            assertThat(((RecordCheckpointResponse) catalog.execute("delegation-checkpoint", request))
                    .getCheckpointSeq()).isEqualTo(1);
            assertThat(coordinator.transcript().getEntriesList())
                    .filteredOn(entry -> entry.getWorkerFrame().hasCheckpoint()).hasSize(1);
        }
    }

    /** The agent host sends later checkpoints after {@code delegation-rejected}, so it must not be that. */
    @Test
    void aFailedSaveOfAKeyedCheckpointIsNotReportedAsARefusalOfItsContents() throws Exception {
        FaultInjectingTranscripts transcripts = new FaultInjectingTranscripts();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello());
            String taskId = UUID.randomUUID().toString();
            bridge.offer(WORKER, taskId, spec("save it later"), Duration.ofMinutes(5), null);
            bridge.accept(WORKER, taskId, 1);
            RecordCheckpointRequest request = RecordCheckpointRequest.newBuilder()
                    .setWorkerId(WORKER).setTaskId(taskId).setAttempt(1)
                    .setResumeToken("half-done").setIdempotencyKey("checkpoint-save").build();

            for (int stream = 1; stream <= 2; stream++) {
                transcripts.rejectNextSaves(1);
                assertThatThrownBy(() -> catalog.execute("delegation-checkpoint", request))
                        .isInstanceOfSatisfying(ActionException.class, failure ->
                                assertThat(failure.code()).isEqualTo("worker-stream-failed"));
                bridge.registerWorker(hello());
            }
            assertThat(((RecordCheckpointResponse) catalog.execute("delegation-checkpoint", request))
                    .getCheckpointSeq()).isEqualTo(1);
        }
    }

    @Test
    void aLostAcknowledgementOnAKeyedMessageReplaysTheCommittedMessageInsteadOfAppendingASecond()
            throws Exception {
        FaultInjectingTranscripts transcripts = new FaultInjectingTranscripts();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello());
            String taskId = UUID.randomUUID().toString();
            bridge.offer(WORKER, taskId, spec("lost ack message"), Duration.ofSeconds(60), null);
            bridge.accept(WORKER, taskId, 1);

            SendTaskMessageRequest message = SendTaskMessageRequest.newBuilder()
                    .setTaskId(taskId).setSender("coordinator").setRecipient(WORKER)
                    .setKind(TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE)
                    .setText("exactly once").setIdempotencyKey("msg-lost-ack").build();
            transcripts.loseNextAcknowledgement();
            SendTaskMessageResponse first = (SendTaskMessageResponse) catalog
                    .execute("delegation-message", message);
            assertThat(transcripts.acknowledgementsLost()).isOne();
            SendTaskMessageResponse retried = (SendTaskMessageResponse) catalog
                    .execute("delegation-message", message);

            assertThat(retried).isEqualTo(first);
            assertThat(messagesWithText(coordinator.transcript(), "exactly once")).isOne();
            assertThat(coordinator.isPublicationFenced()).isFalse();
            assertThat(coordinator.workers()).anySatisfy(worker -> {
                assertThat(worker.workerId()).isEqualTo(WORKER);
                assertThat(worker.connected()).isTrue();
            });
        }
    }

    @Test
    void aKeyedReofferWithResumeFromReplaysAfterALostAcknowledgement() throws Exception {
        FaultInjectingTranscripts transcripts = new FaultInjectingTranscripts();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            bridge.registerWorker(hello());
            String taskId = UUID.randomUUID().toString();
            bridge.offer(WORKER, taskId, spec("resumable"), Duration.ofSeconds(60), null);
            bridge.accept(WORKER, taskId, 1);
            bridge.checkpoint(WORKER, taskId, 1, "resume-here", "saved", null);
            bridge.cancel(taskId, "operator restarts it");

            OfferTaskRequest reoffer = OfferTaskRequest.newBuilder()
                    .setWorkerId(WORKER).setTaskId(taskId).setSpec(spec("resumable"))
                    .setLeaseSeconds(60)
                    .setResumeFrom(CheckpointReference.newBuilder()
                            .setAttempt(1).setCheckpointSeq(1).setResumeToken("resume-here"))
                    .setIdempotencyKey("reoffer-2").build();
            transcripts.loseNextAcknowledgement();
            OfferTaskResponse first = (OfferTaskResponse) catalog.execute("delegation-offer", reoffer);
            OfferTaskResponse retried = (OfferTaskResponse) catalog.execute("delegation-offer", reoffer);

            assertThat(transcripts.acknowledgementsLost()).isOne();
            assertThat(first.getOffer().getAttempt()).isEqualTo(2);
            assertThat(retried).isEqualTo(first);
            assertThat(offersOf(coordinator.transcript(), taskId)).isEqualTo(2);
        }
    }

    @Test
    void aKeyedRegistrationReplaysOnlyWhileItsSessionIsLive() throws Exception {
        InMemoryTranscriptRepository transcripts = new InMemoryTranscriptRepository();
        RegisterWorkerRequest register = RegisterWorkerRequest.newBuilder()
                .setWorkerId(WORKER).setProvider("codex").setIdempotencyKey("reg-live").build();
        String firstSession;
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            RegisterWorkerResponse first = (RegisterWorkerResponse) catalog
                    .execute("delegation-worker-register", register);
            firstSession = first.getSessionId();
            assertThat(catalog.execute("delegation-worker-register", register)).isEqualTo(first);
            assertThatThrownBy(() -> catalog.execute("delegation-worker-register",
                    register.toBuilder().setProvider("claude").build()))
                    .isInstanceOf(ActionException.class)
                    .extracting(e -> ((ActionException) e).code())
                    .isEqualTo("idempotency-conflict");
        }

        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(restarted)) {
            ActionCatalog catalog = DelegationActions.register(
                    ActionCatalog.defaults(ActionContext.create()), bridge);
            RegisterWorkerResponse again = (RegisterWorkerResponse) catalog
                    .execute("delegation-worker-register", register);

            assertThat(again.getAdmitted()).isTrue();
            assertThat(again.getSessionId()).isNotEqualTo(firstSession);
            OfferTaskResponse offered = (OfferTaskResponse) catalog.execute("delegation-offer",
                    OfferTaskRequest.newBuilder().setWorkerId(WORKER)
                            .setSpec(spec("after restart")).setLeaseSeconds(60).build());
            assertThat(offered.getOffer().getAttempt()).isEqualTo(1);
        }
    }

    private static WorkerHello hello() {
        return WorkerHello.newBuilder()
                .setWorkerId(WORKER)
                .setProtocolVersion(1)
                .setProvider("codex")
                .build();
    }

    private static long messagesWithText(Transcript transcript, String text) {
        return transcript.getEntriesList().stream()
                .filter(entry -> entry.getCoordinatorFrame().getTaskMessage().getText().equals(text)
                        || entry.getWorkerFrame().getTaskMessage().getText().equals(text))
                .count();
    }

    private static long offersOf(Transcript transcript, String taskId) {
        return transcript.getEntriesList().stream()
                .filter(entry -> entry.getCoordinatorFrame().hasOffer()
                        && entry.getCoordinatorFrame().getTaskId().equals(taskId))
                .count();
    }

    /**
     * Simulates a revision conflict before a save, a lost acknowledgement after commit, or a
     * store that cannot be reached.
     */
    private static final class FaultInjectingTranscripts implements TranscriptRepository {
        private final InMemoryTranscriptRepository committed = new InMemoryTranscriptRepository();
        private final AtomicInteger rejectionsRemaining = new AtomicInteger();
        private final AtomicBoolean loseNext = new AtomicBoolean();
        private final AtomicBoolean unreachable = new AtomicBoolean();
        private final AtomicInteger lost = new AtomicInteger();

        void rejectNextSaves(int count) {
            rejectionsRemaining.set(count);
        }

        void loseNextAcknowledgement() {
            loseNext.set(true);
        }

        void unreachable(boolean away) {
            unreachable.set(away);
        }

        private void requireReachable() {
            if (unreachable.get()) {
                throw new IllegalStateException("the transcript store is away");
            }
        }

        int acknowledgementsLost() {
            return lost.get();
        }

        @Override
        public Optional<Transcript> load() {
            requireReachable();
            return committed.load();
        }

        @Override
        public void save(Transcript transcript) {
            requireReachable();
            if (rejectionsRemaining.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
                throw new TranscriptConflictException("transcript compare-and-set revision conflict");
            }
            committed.save(transcript);
            if (loseNext.compareAndSet(true, false)) {
                lost.incrementAndGet();
                throw new IllegalStateException("transcript save acknowledgement was lost");
            }
        }
    }

    private static TaskSpec spec(String objective) {
        return TaskSpec.newBuilder()
                .setObjective(objective)
                .addAllowedScope("transform/delegation/**")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName("unit-tests").setDescription("tests pass"))
                .build();
    }
}
