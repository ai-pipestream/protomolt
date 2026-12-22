package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.lifecycle.DelegationReviewBindings;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.OfferTaskResponse;
import ai.protomolt.proto.delegation.v1.RegisterWorkerRequest;
import ai.protomolt.proto.delegation.v1.SubmitCandidateRequest;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.Message;
import java.time.Clock;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.commit;
import static ai.protomolt.proto.delegation.DelegationFixtures.evidence;
import static ai.protomolt.proto.delegation.DelegationFixtures.spec;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DelegationPrincipalTest {
    private static final Caller POSTER = Caller.scoped("operator", Set.of(Scopes.WORKER_COORDINATE));

    @Test
    void aNamedCallerCannotReplayTheProcessRegistrationOrExplicitTask() throws Exception {
        try (var coordinator = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(),
                    new InMemoryTranscriptRepository());
             var bridge = new DelegationBridge(coordinator)) {
            var catalog = catalog(bridge);
            var register = RegisterWorkerRequest.newBuilder().setWorkerId(WORKER)
                    .setIdempotencyKey("register").build();
            var admission = catalog.execute("delegation-worker-register", register);
            assertThatThrownBy(() -> catalog.execute("delegation-worker-register", register, POSTER))
                    .isInstanceOf(ActionException.class).hasMessageContaining("already registered");
            assertThat(catalog.execute("delegation-worker-register", register)).isEqualTo(admission);

            var request = OfferTaskRequest.newBuilder().setTaskId(TASK).setWorkerId(WORKER)
                    .setSpec(spec("build")).setIdempotencyKey("same-key").build();
            var offer = catalog.execute("delegation-offer", request);
            assertThatThrownBy(() -> catalog.execute("delegation-offer", request, POSTER))
                    .isInstanceOf(ActionException.class)
                    .extracting(error -> ((ActionException) error).code()).isEqualTo("idempotency-conflict");
            assertThat(catalog.execute("delegation-offer", request)).isEqualTo(offer);
            assertThat(coordinator.state().tasks()).containsOnlyKeys(TASK);
        }
    }

    @Test
    void aBindingWithoutPrincipalSurvivesRestartButCannotSatisfyAnAuthenticatedRetry() throws Exception {
        var store = new InMemoryTranscriptRepository();
        var request = OfferTaskRequest.newBuilder().setWorkerId(WORKER)
                .setSpec(spec("build")).setIdempotencyKey("shared").build();
        var register = RegisterWorkerRequest.newBuilder().setWorkerId(WORKER).build();
        OfferTaskResponse original;
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(),
                     new InMemoryTranscriptRepository());
             var bridge = new DelegationBridge(coordinator)) {
            var catalog = catalog(bridge);
            catalog.execute("delegation-worker-register", register);
            original = (OfferTaskResponse) catalog.execute("delegation-offer", request);
            var snapshot = coordinator.transcript().toBuilder();
            snapshot.getEntriesBuilder(snapshot.getEntriesCount() - 1)
                    .getRequestBindingBuilder().clearPrincipal().clearProcessAuthority();
            store.save(snapshot.build());
        }
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(), store);
             var bridge = new DelegationBridge(coordinator)) {
            var catalog = catalog(bridge);
            catalog.execute("delegation-worker-register", register, POSTER);
            var fresh = (OfferTaskResponse) catalog.execute("delegation-offer", request, POSTER);
            assertThat(fresh.getTaskId()).isNotEqualTo(original.getTaskId());
            assertThat(catalog.execute("delegation-offer", request, POSTER)).isEqualTo(fresh);
            assertThat(coordinator.state().tasks()).containsOnlyKeys(original.getTaskId(), fresh.getTaskId());
        }
    }

    @Test
    void reviewBindsTheExactKeyedCandidateCommittedUnderTheWorkerPrincipal() throws Exception {
        var store = new InMemoryTranscriptRepository();
        var request = SubmitCandidateRequest.newBuilder().setTaskId(TASK).setWorkerId(WORKER)
                .setCandidate(CompletionCandidate.newBuilder().setAttempt(1).setRevision(1)
                        .setSummary("built").addCommits(commit("verified")).addEvidence(evidence("build")))
                .setIdempotencyKey("candidate").build();
        var worker = Caller.scoped("builder", Set.of(Scopes.WORKER_COORDINATE));
        Message response;
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(), store);
             var bridge = new DelegationBridge(coordinator)) {
            var catalog = catalog(bridge);
            catalog.execute("delegation-worker-register", RegisterWorkerRequest.newBuilder()
                    .setWorkerId(WORKER).build(), worker);
            catalog.execute("delegation-offer", OfferTaskRequest.newBuilder().setWorkerId(WORKER)
                    .setTaskId(TASK).setSpec(spec("build")).setIdempotencyKey("offer").build(), POSTER);
            bridge.accept(WORKER, TASK, 1);
            response = catalog.execute("delegation-candidate", request, worker);
            var committed = coordinator.transcript().getEntriesList().stream()
                    .filter(TranscriptEntry::hasRequestBinding).toList();
            assertThat(committed).extracting(entry -> entry.getRequestBinding().getPrincipal())
                    .containsExactly("operator", "builder", "builder");
            var identity = committed.getLast().getCoordinatorFrame().getReviewStarted().getIdentity();
            assertThat(identity.getCandidateEntrySha256())
                    .isEqualTo(DelegationReviewBindings.digest(committed.get(1)));
            assertThat(identity.getOfferEntrySha256())
                    .isEqualTo(DelegationReviewBindings.digest(committed.getFirst()));
            assertThat(coordinator.state().clean()).isTrue();
        }
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(), store);
             var bridge = new DelegationBridge(coordinator)) {
            var catalog = catalog(bridge);
            var before = coordinator.transcript();
            assertThat(catalog.execute("delegation-candidate", request, worker)).isEqualTo(response);
            assertThatThrownBy(() -> catalog.execute("delegation-candidate", request, POSTER))
                    .isInstanceOf(ActionException.class);
            assertThat(coordinator.transcript()).isEqualTo(before);
        }
    }

    private static ActionCatalog catalog(DelegationBridge bridge) {
        return DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);
    }
}
