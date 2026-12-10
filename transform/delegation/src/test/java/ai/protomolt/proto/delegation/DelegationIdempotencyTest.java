package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.v1.AcceptTaskRequest;
import ai.protomolt.proto.delegation.v1.AcceptTaskResponse;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.CancelTaskRequest;
import ai.protomolt.proto.delegation.v1.CancelTaskResponse;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies caller-supplied idempotency replay, conflict denial, and restart durability. */
class DelegationIdempotencyTest {

    private static final String WORKER = "idempotent-worker";

    @Test
    void failedFileCommitLeavesNoReplayAndCanBeRetried(@TempDir Path directory) throws Exception {
        Path parent = directory.resolve("state");
        Path ledger = parent.resolve("ledger");
        var store = DelegationIdempotencyStore.fileBacked(ledger);
        var key = new DelegationIdempotencyStore.Key("delegation-message", "task", "retry-1");
        var entry = new DelegationIdempotencyStore.Entry(key, "a".repeat(64),
                SendTaskMessageResponse.getDescriptor().getFullName(),
                SendTaskMessageResponse.newBuilder().setOk(true).build().toByteArray());

        java.nio.file.Files.createFile(parent);
        assertThatThrownBy(() -> store.record(entry)).isInstanceOf(IllegalStateException.class);
        assertThat(store.find(key)).isEmpty();
        java.nio.file.Files.delete(parent);

        store.record(entry);
        var reopened = DelegationIdempotencyStore.fileBacked(ledger);
        assertThat(reopened.find(key).orElseThrow().responseBytes()).isEqualTo(entry.responseBytes());
    }

    @Test
    void exactReplayReturnsRecordedResponseWithoutDuplicatingTranscriptEvents(@TempDir Path dir)
            throws Exception {
        Path ledger = dir.resolve("idempotency.ledger");
        InMemoryTranscriptRepository transcripts = new InMemoryTranscriptRepository();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(
                     coordinator, DelegationIdempotencyStore.fileBacked(ledger))) {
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
    void conflictingPayloadFailsClosedAndLedgerSurvivesRestart(@TempDir Path dir) throws Exception {
        Path ledger = dir.resolve("durable-idempotency.ledger");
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
             DelegationBridge bridge = new DelegationBridge(
                     coordinator, DelegationIdempotencyStore.fileBacked(ledger))) {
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

        // Restart coordinator and bridge over the same transcript and ledger file.
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge restartedBridge = new DelegationBridge(
                     restarted, DelegationIdempotencyStore.fileBacked(ledger))) {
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

    private static TaskSpec spec(String objective) {
        return TaskSpec.newBuilder()
                .setObjective(objective)
                .addAllowedScope("transform/delegation/**")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName("unit-tests").setDescription("tests pass"))
                .build();
    }
}
