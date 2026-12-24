package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.delegation.v1.AcceptTaskRequest;
import ai.protomolt.proto.delegation.v1.CancelTaskRequest;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.RecordCheckpointRequest;
import ai.protomolt.proto.delegation.v1.RejectTaskRequest;
import ai.protomolt.proto.delegation.v1.ReportProgressRequest;
import ai.protomolt.proto.delegation.v1.ReviewCandidateRequest;
import ai.protomolt.proto.delegation.v1.ReviewDecision;
import ai.protomolt.proto.delegation.v1.RouteTaskRequest;
import ai.protomolt.proto.delegation.v1.SendTaskMessageRequest;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.SubmitCandidateRequest;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.WatchEventsRequest;
import ai.protomolt.proto.delegation.v1.WatchEventsResponse;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.Named.named;

/**
 * Two coordinators on one transcript, and a request for the one that has not seen what the other one
 * saved. Its answer may not say that the request can never go through, because its sender gives the
 * request up then.
 */
class CoordinatorBehindTest extends CoordinatorLeaseFixture {

    private static final TaskSpec SPEC = DelegationFixtures.spec("tests");
    private static final Duration LEASE_OF_TASK = Duration.ofMinutes(5);
    private static final String BEHIND = "behind";

    private final AtomicInteger loads = new AtomicInteger();
    private Side ahead;
    private Side behind;

    /** One coordinator with its worker streams and its verbs. */
    private final class Side implements AutoCloseable {
        final InProcessDelegationCoordinator coordinator;
        final DelegationBridge bridge;
        final ActionCatalog catalog;

        Side(String name) {
            coordinator = coordinatorWithoutTimers(name);
            bridge = new DelegationBridge(coordinator);
            catalog = DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);
        }

        void offer(String worker) {
            bridge.offer(worker, TASK, SPEC, LEASE_OF_TASK, null);
        }

        void submit(int revision) {
            bridge.submitCandidate(WORKER, TASK, candidate(revision));
            settle();
        }

        /** Every candidate is left for a manual review, in a frame of its own behind the candidate. */
        void settle() {
            try {
                long candidates = store.entries().filter(entry -> entry.getWorkerFrame().hasCompletion()).count();
                long cursor = 0;
                while (candidates > 0) {
                    var event = coordinator.waitForEvent(TASK, cursor, PATIENCE).orElseThrow();
                    cursor = event.cursor();
                    if (event.entry().getCoordinatorFrame().hasReviewDeferred()) {
                        candidates--;
                    }
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
        }

        void revise(int revision) {
            bridge.review(TASK, 1, revision, CandidateReviewer.ReviewDecision.revise("once more", List.of()));
        }

        void pass(Duration time) {
            clock.advance(time);
        }

        String refusal(String tool, Message request) {
            ActionException refused =
                    catchThrowableOfType(() -> catalog.execute(tool, request), ActionException.class);
            assertThat(refused).as(tool + " went through").isNotNull();
            return refused.code();
        }

        @Override
        public void close() {
            bridge.close();
            coordinator.close();
        }
    }

    /**
     * A request that the coordinator behind refuses for what it remembers.
     *
     * @param known what happened before that coordinator looked last
     * @param news what the other one saved since
     */
    private record Late(Consumer<Side> known, Consumer<Side> news, String tool, Message request) {

        /** A key belongs to the first offer of a task, so with a key a later one is a conflict everywhere. */
        boolean canHaveAKey() {
            return !(request instanceof RouteTaskRequest
                    || request instanceof OfferTaskRequest offer && !offer.hasResumeFrom());
        }
    }

    @BeforeEach
    void start() {
        WorkerHello routed = hello("routed-worker").toBuilder()
                .setProvider("routed").setModel("routed-1").addProfileIds("routed-profile")
                .addProfiles(ModelProfile.newBuilder().setProfileId("routed-profile").setProvider("routed")
                        .setModelId("routed-1").setToolUse(true).setContextWindow(128_000).setCurrency("USD")
                        .setStructuredOutput(StructuredOutput.STRUCTURED_OUTPUT_ENFORCED)
                        .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD).addTierTags("tier-1")
                        .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(1800)))
                .build();
        ahead = new Side("ahead");
        List<WorkerHello> workers = List.of(hello(WORKER), hello(HEALTHY_WORKER), routed);
        workers.forEach(ahead.bridge::registerWorker);
        behind = new Side(BEHIND);
        workers.forEach(behind.bridge::registerWorker);
        ahead.coordinator.reloadFromTranscript();
    }

    @AfterEach
    void stop() {
        store.beforeLoad = view -> { };
        behind.close();
        ahead.close();
    }

    private void leaveBehind(Consumer<Side> known, Consumer<Side> news) {
        known.accept(ahead);
        behind.coordinator.reloadFromTranscript();
        news.accept(ahead);
        store.beforeLoad = view -> {
            if (view.equals(BEHIND)) {
                assertThat(behind.coordinator.publicationLock().isHeldByCurrentThread())
                        .as("nobody waits for the store with this lock").isFalse();
                assertThat(behind.bridge.mutationLock().isHeldByCurrentThread())
                        .as("nobody waits for the store with this lock").isFalse();
                loads.incrementAndGet();
            }
        };
    }

    static Stream<Named<Late>> requests() {
        Consumer<Side> nothing = side -> { };
        Consumer<Side> offered = side -> side.offer(WORKER);
        Consumer<Side> leased = offered.andThen(side -> side.bridge.accept(WORKER, TASK, 1));
        Consumer<Side> stopped = side -> side.bridge.cancel(TASK, "stop");
        Consumer<Side> cancelled = offered.andThen(stopped);
        Consumer<Side> offeredToAnother = side -> side.offer(HEALTHY_WORKER);
        Consumer<Side> handedOver = stopped.andThen(offered);
        Consumer<Side> stoppedAfterACheckpoint = side -> {
            side.bridge.checkpoint(WORKER, TASK, 1, "half-done", "", null);
            stopped.accept(side);
        };
        // The lease goes on after the end of the offer, because a revision was asked for.
        Consumer<Side> revised = side -> {
            side.bridge.accept(WORKER, TASK, 1);
            side.bridge.progress(WORKER, TASK, 1, "begun");
            side.bridge.checkpoint(WORKER, TASK, 1, "begun", "", null);
            side.submit(1);
            side.pass(Duration.ofMinutes(4));
            side.revise(1);
            side.pass(Duration.ofMinutes(2));
        };
        return Stream.of(
                named("the review of a candidate", new Late(leased, side -> side.submit(1),
                        "delegation-review", review(1))),
                named("the review of the next revision", new Late(leased.andThen(side -> side.submit(1)),
                        side -> {
                            side.revise(1);
                            side.submit(2);
                        }, "delegation-review", review(2))),
                named("the end of a task that is new", new Late(nothing, offered,
                        "delegation-cancel", cancel())),
                named("the end of a new attempt", new Late(cancelled, offered,
                        "delegation-cancel", cancel())),
                named("an offer after a cancellation", new Late(leased, stopped,
                        "delegation-offer", offer())),
                named("a routed offer after a cancellation", new Late(leased, stopped, "delegation-route",
                        RouteTaskRequest.newBuilder().setTaskId(TASK).setSpec(SPEC).build())),
                named("an offer from a new checkpoint", new Late(leased, stoppedAfterACheckpoint,
                        "delegation-offer", offer().toBuilder().setResumeFrom(CheckpointReference.newBuilder()
                                .setAttempt(1).setCheckpointSeq(1).setResumeToken("half-done")).build())),
                named("a message to the worker that has the task now", new Late(offeredToAnother, handedOver,
                        "delegation-message", message("coordinator", WORKER))),
                named("a message about a task that is new", new Late(nothing, offered,
                        "delegation-message", message("coordinator", WORKER))),
                named("a message of the worker that has the task now", new Late(offeredToAnother, handedOver,
                        "delegation-message", message(WORKER, "coordinator"))),
                named("the acceptance of a new attempt", new Late(cancelled, offered, "delegation-accept",
                        AcceptTaskRequest.newBuilder().setWorkerId(WORKER).setTaskId(TASK).setAttempt(2).build())),
                named("the rejection of a new attempt", new Late(cancelled, offered, "delegation-reject",
                        RejectTaskRequest.newBuilder().setWorkerId(WORKER).setTaskId(TASK).setAttempt(2)
                                .setReason("busy").build())),
                named("progress after the end of the offer", new Late(offered, revised, "delegation-progress",
                        progress())),
                named("a checkpoint after the end of the offer", new Late(offered, revised,
                        "delegation-checkpoint", RecordCheckpointRequest.newBuilder().setWorkerId(WORKER)
                                .setTaskId(TASK).setAttempt(1).setResumeToken("half-done").build())),
                named("a candidate after the end of the offer", new Late(offered, revised,
                        "delegation-candidate", submission(2))));
    }

    @ParameterizedTest
    @MethodSource("requests")
    void aRequestThatOnlyLooksLateGoesThrough(Late late) throws Exception {
        leaveBehind(late.known, late.news);
        long stored = store.entries().count();

        behind.catalog.execute(late.tool, late.request);

        assertThat(store.entries().count()).isGreaterThan(stored);
        assertThat(loads).hasValue(1);
        assertThat(behind.coordinator.isPublicationFenced()).isFalse();
        assertThat(behind.coordinator.state().clean()).isTrue();
    }

    static Stream<Named<Late>> requestsWithAKey() {
        return requests().filter(late -> late.getPayload().canHaveAKey());
    }

    @ParameterizedTest
    @MethodSource("requestsWithAKey")
    void aRequestWithAKeyThatOnlyLooksLateGoesThrough(Late late) throws Exception {
        leaveBehind(late.known, late.news);
        long stored = store.entries().count();

        behind.catalog.execute(late.tool, keyed(late.request));

        assertThat(store.entries().count()).isGreaterThan(stored);
        assertThat(loads).hasValue(1);
        assertThat(behind.coordinator.isPublicationFenced()).isFalse();
    }

    /** The answer of the first coordinator was lost, and the sender asks the second one. */
    @ParameterizedTest
    @MethodSource("requestsWithAKey")
    void aRequestThatWentThroughElsewhereIsAnsweredFromThere(Late late) throws Exception {
        leaveBehind(late.known, late.news);
        Message answer = ahead.catalog.execute(late.tool, keyed(late.request));
        ahead.settle();
        Transcript stored = store.stored();

        assertThat(behind.catalog.execute(late.tool, keyed(late.request))).isEqualTo(answer);

        assertThat(store.stored()).isEqualTo(stored);
        assertThat(loads).hasValue(1);
        assertThat(behind.coordinator.isPublicationFenced()).isFalse();
    }

    /** Nobody can know then, so the sender keeps the request and sends it again. */
    @ParameterizedTest
    @MethodSource("requests")
    void aRequestIsNotCalledLateWhileTheStoreCannotBeRead(Late late) throws Exception {
        leaveBehind(late.known, late.news);
        store.beforeLoad = view -> {
            throw new IllegalStateException("storage went away");
        };

        assertThat(behind.refusal(late.tool, late.request)).isEqualTo("delegation-unavailable");
        if (late.canHaveAKey()) {
            assertThat(behind.refusal(late.tool, keyed(late.request))).isEqualTo("delegation-unavailable");
        }
        assertThat(behind.coordinator.isPublicationFenced()).as("no save is in doubt").isFalse();

        store.beforeLoad = view -> { };
        behind.catalog.execute(late.tool, late.request);
    }

    /** What is stored does not continue what this coordinator knows, so it cannot judge the request. */
    @Test
    void aStoredTranscriptThatIsAnotherOneConfirmsNothing() {
        Transcript older = store.stored();
        leaveBehind(side -> side.offer(WORKER), side -> { });
        store.replace(older);

        assertThat(behind.refusal("delegation-review", review(1))).isEqualTo("delegation-unavailable");
        assertThat(behind.coordinator.isPublicationFenced()).as("a request alone does not stop it").isFalse();
        assertThat(behind.coordinator.state().tasks()).containsKey(TASK);
    }

    /** The entries are there then, but not all that follows from them, so nothing more is saved. */
    @Test
    void aLookThatFailsAfterItTookTheEntriesOverStopsTheCoordinator() throws Exception {
        AtomicBoolean full = new AtomicBoolean();
        behind.coordinator.attachProfileStore(new ModelProfileStore() {
            private final ModelProfileStore profiles = ModelProfileStore.inMemory();

            @Override
            public void save(ModelProfile profile) {
                if (full.get()) {
                    throw new IllegalStateException("the profile store is full");
                }
                profiles.save(profile);
            }

            @Override
            public Optional<ModelProfile> find(String profileId) {
                return profiles.find(profileId);
            }

            @Override
            public List<ModelProfile> list() {
                return profiles.list();
            }
        });
        leaveBehind(side -> { }, side -> side.offer(WORKER));
        full.set(true);

        assertThat(behind.refusal("delegation-cancel", cancel())).isEqualTo("delegation-unavailable");
        assertThat(behind.coordinator.isPublicationFenced()).isTrue();

        full.set(false);
        store.beforeLoad = view -> { };
        behind.coordinator.reloadFromTranscript();
        behind.catalog.execute("delegation-cancel", cancel());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRequestThatIsLateIsStillCalledLate(boolean withKey) {
        leaveBehind(side -> side.offer(WORKER), side -> {
            side.bridge.accept(WORKER, TASK, 1);
            side.submit(1);
            side.bridge.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.accept("good"));
        });
        int asked = 0;
        List<Named<Message>> requests = new ArrayList<>(List.of(named("delegation-review", review(1)),
                named("delegation-cancel", cancel()), named("delegation-candidate", submission(2))));
        if (!withKey) {
            requests.add(named("delegation-offer", offer()));
        }
        for (Named<Message> request : requests) {
            Message sent = withKey ? keyed(request.getPayload()) : request.getPayload();
            assertThat(behind.refusal(request.getName(), sent)).as(request.getName()).isEqualTo("task-moved-on");
            assertThat(loads).as("loads after " + request.getName()).hasValue(++asked);
        }
        assertThat(behind.coordinator.isPublicationFenced()).isFalse();
    }

    @Test
    void nothingIsLoadedForRequestsThatGoThrough() throws Exception {
        leaveBehind(side -> side.offer(WORKER), side -> { });

        behind.catalog.execute("delegation-accept",
                AcceptTaskRequest.newBuilder().setWorkerId(WORKER).setTaskId(TASK).setAttempt(1).build());
        behind.catalog.execute("delegation-progress", keyed(progress()));
        behind.catalog.execute("delegation-candidate", submission(1));
        behind.catalog.execute("delegation-review", keyed(review(1)));

        assertThat(loads).hasValue(0);
    }

    /** A host that has read those events waits for a coordinator that has them. */
    @Test
    void aReaderWhoHasReadFurtherMakesItCatchUp() throws Exception {
        leaveBehind(side -> side.offer(WORKER), side -> side.bridge.accept(WORKER, TASK, 1));
        long known = behind.coordinator.eventsAfter(null, 0).size();

        assertThat(watch(known).getEventsList()).as("a reader who has read as far as it knows").isEmpty();
        assertThat(loads).hasValue(0);

        assertThat(watch(store.entries().count()).getEventsList()).isEmpty();
        assertThat(loads).hasValue(1);
        assertThat(watch(known).getEventsList()).singleElement().satisfies(event ->
                assertThat(event.getEntry().getWorkerFrame().hasAccept()).isTrue());
        assertThat(loads).hasValue(1);
    }

    @Test
    void aReaderWhoHasReadFurtherWaitsWhileTheStoreCannotBeRead() {
        leaveBehind(side -> { }, side -> side.offer(WORKER));
        store.beforeLoad = view -> {
            throw new IllegalStateException("storage went away");
        };

        assertThat(behind.refusal("delegation-watch", WatchEventsRequest.newBuilder()
                .setAfterCursor(store.entries().count()).setTimeoutMs(0).build())).isEqualTo("delegation-unavailable");
        assertThat(behind.coordinator.isPublicationFenced()).isFalse();
    }

    private WatchEventsResponse watch(long afterCursor) throws ActionException {
        return (WatchEventsResponse) behind.catalog.execute("delegation-watch",
                WatchEventsRequest.newBuilder().setAfterCursor(afterCursor).setTimeoutMs(0).build());
    }

    /** The console and the workflow verbs ask the bridge, and not the catalog. */
    @Test
    void aCallerOfTheBridgeGetsTheSameAnswer() {
        leaveBehind(side -> side.offer(WORKER), side -> {
            side.bridge.accept(WORKER, TASK, 1);
            side.submit(1);
        });

        behind.bridge.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.accept("good"));

        assertThat(loads).hasValue(1);
    }

    /** The type of a result is in the offer, and without that offer the request cannot even be read. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aResultOfATypeFromANewOfferIsRead(boolean storeIsThere) throws Exception {
        TaskSpec withContract = SPEC.toBuilder().setContract(DeliverableFixtures.contract()).build();
        leaveBehind(side -> { }, side -> {
            side.bridge.offer(WORKER, TASK, withContract, LEASE_OF_TASK, null);
            side.bridge.accept(WORKER, TASK, 1);
        });
        SubmitCandidateRequest.Builder request = submission(1).toBuilder();
        request.getCandidateBuilder().setResult(DeliverableFixtures.result("nothing is wrong", 1));
        ObjectNode sent = (ObjectNode) new ObjectMapper().readTree(JsonFormat.printer()
                .usingTypeRegistry(JsonFormat.TypeRegistry.newBuilder().add(DeliverableFixtures.reportType()).build())
                .print(request));

        if (storeIsThere) {
            assertThat(behind.catalog.execute("delegation-candidate", sent).path("ok").asBoolean()).isTrue();
            assertThat(loads).hasValue(1);
        } else {
            store.beforeLoad = view -> {
                throw new IllegalStateException("storage went away");
            };
            assertThat(catchThrowableOfType(() -> behind.catalog.execute("delegation-candidate", sent),
                    ActionException.class).code()).isEqualTo("delegation-unavailable");
        }
    }

    /** Such a request cannot be read, and the coordinator looks at its store before it says so. */
    @Test
    void aCallerOverItsRateMakesItReadNothing() throws Exception {
        leaveBehind(side -> side.offer(WORKER), side -> { });
        SubmitCandidateRequest.Builder request = submission(1).toBuilder();
        request.getCandidateBuilder().setResult(DeliverableFixtures.result("nothing is wrong", 1));
        ObjectNode sent = (ObjectNode) new ObjectMapper().readTree(JsonFormat.printer()
                .usingTypeRegistry(JsonFormat.TypeRegistry.newBuilder().add(DeliverableFixtures.reportType()).build())
                .print(request));
        String scope = behind.catalog.get("delegation-candidate").requiredScope();
        Caller budgeted = Caller.scoped("a-worker", Set.of(scope), Map.of(scope, new Caller.Budget(5, 0)));

        List<String> codes = new ArrayList<>();
        for (int call = 0; call < 200; call++) {
            codes.add(catchThrowableOfType(() -> behind.catalog.execute("delegation-candidate", sent, budgeted),
                    ActionException.class).code());
        }

        assertThat(loads).hasValue(5);
        assertThat(codes.subList(0, 5)).containsOnly("invalid-input");
        assertThat(codes.subList(5, 200)).containsOnly("resource-exhausted");
    }

    private static Message keyed(Message request) {
        return request.toBuilder().setField(
                request.getDescriptorForType().findFieldByName("idempotency_key"), "the-same-key").build();
    }

    private static ReviewCandidateRequest review(int revision) {
        return ReviewCandidateRequest.newBuilder().setTaskId(TASK).setAttempt(1).setRevision(revision)
                .setDecision(ReviewDecision.REVIEW_DECISION_ACCEPT).setVerdict("good").build();
    }

    private static CancelTaskRequest cancel() {
        return CancelTaskRequest.newBuilder().setTaskId(TASK).setReason("no longer needed").build();
    }

    private static OfferTaskRequest offer() {
        return OfferTaskRequest.newBuilder().setWorkerId(WORKER).setTaskId(TASK).setSpec(SPEC).build();
    }

    private static ReportProgressRequest progress() {
        return ReportProgressRequest.newBuilder().setWorkerId(WORKER).setTaskId(TASK).setAttempt(1)
                .setMessage("halfway").build();
    }

    private static SendTaskMessageRequest message(String sender, String recipient) {
        return SendTaskMessageRequest.newBuilder().setSender(sender).setRecipient(recipient).setTaskId(TASK)
                .setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE).setText("a note").build();
    }

    private static SubmitCandidateRequest submission(int revision) {
        return SubmitCandidateRequest.newBuilder()
                .setWorkerId(WORKER).setTaskId(TASK).setCandidate(candidate(revision)).build();
    }

    private static CompletionCandidate candidate(int revision) {
        return CompletionCandidate.newBuilder().setAttempt(1).setRevision(revision).setSummary("done")
                .addCommits(DelegationFixtures.commit("done"))
                .addEvidence(DelegationFixtures.evidence("tests")).build();
    }
}
