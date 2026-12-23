package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.ReadTranscriptRequest;
import ai.protomolt.proto.delegation.v1.ReadTranscriptResponse;
import ai.protomolt.proto.delegation.v1.RecordCheckpointRequest;
import ai.protomolt.proto.delegation.v1.RouteTaskRequest;
import ai.protomolt.proto.delegation.v1.RouteTaskResponse;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WatchEventsRequest;
import ai.protomolt.proto.delegation.v1.WatchEventsResponse;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.util.Timestamps;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies automatic checkpoint re-offer on lease expiry and restart, plus multi-coordinator
 * compare-and-set conflict fencing and authoritative transcript reload recovery.
 */
class CoordinatorCheckpointReofferAndConflictTest {

    private static final Instant START = Instant.parse("2026-12-10T06:00:00Z");
    private static final String WORKER_A = "worker-alpha";
    private static final String WORKER_B = "worker-beta";

    @ParameterizedTest
    @ValueSource(longs = {30_000_000_000L, 30_000_123_456L, 500_000L})
    void leaseExpiryAutoReoffersFromLatestCheckpointAndSkipsAttemptsWithoutCheckpoint(
            long leaseNanos) {
        MutableClock clock = new MutableClock(START);
        String withCheckpoint = UUID.randomUUID().toString();
        String withoutCheckpoint = UUID.randomUUID().toString();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock,
                     new InMemoryTranscriptRepository(), false);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER_A));

            TaskOffer original = bridge.offer(WORKER_A, withCheckpoint,
                    reofferingSpec("task with checkpoint", false),
                    Duration.ofNanos(leaseNanos), null);
            bridge.accept(WORKER_A, withCheckpoint, 1);
            bridge.checkpoint(WORKER_A, withCheckpoint, 1, "cp-token-1", "first", null);
            bridge.checkpoint(WORKER_A, withCheckpoint, 1, "cp-token-2", "latest", null);

            bridge.offer(WORKER_A, withoutCheckpoint,
                    reofferingSpec("task without checkpoint", false),
                    Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, withoutCheckpoint, 1);

            clock.advance(Duration.ofSeconds(31));
            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(2);

            // Attempt with checkpoint is automatically re-offered as attempt 2 from cp-token-2.
            DelegationReducer.TaskState reofferedState =
                    coordinator.state().tasks().get(withCheckpoint);
            assertThat(reofferedState.attempt()).isEqualTo(2);
            assertThat(reofferedState.phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            TaskOffer attempt2 = latestOffer(coordinator.transcript(), withCheckpoint);
            assertThat(attempt2.getAttempt()).isEqualTo(2);
            assertThat(attempt2.getLeaseDuration()).isEqualTo(original.getLeaseDuration());
            assertThat(attempt2.getResumeFrom().getAttempt()).isEqualTo(1);
            assertThat(attempt2.getResumeFrom().getCheckpointSeq()).isEqualTo(2);
            assertThat(attempt2.getResumeFrom().getResumeToken()).isEqualTo("cp-token-2");

            // Attempt without checkpoint remains EXPIRED.
            DelegationReducer.TaskState expiredState =
                    coordinator.state().tasks().get(withoutCheckpoint);
            assertThat(expiredState.attempt()).isEqualTo(1);
            assertThat(expiredState.phase()).isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void expiryAllowsOnlyReplayOfACommittedCheckpointBeforeTheTimerFires() throws Exception {
        MutableClock clock = new MutableClock(START);
        String taskId = UUID.randomUUID().toString();
        try (var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), clock, new InMemoryTranscriptRepository(), false);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, taskId, reofferingSpec("checkpoint deadline", false),
                    Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, taskId, 1);
            var actions = DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);
            var saved = RecordCheckpointRequest.newBuilder()
                    .setWorkerId(WORKER_A).setTaskId(taskId).setAttempt(1)
                    .setResumeToken("in-time").setIdempotencyKey("saved").build();
            var response = actions.execute("delegation-checkpoint", saved);
            var committed = coordinator.transcript();

            clock.advance(Duration.ofSeconds(30));
            assertThat(actions.execute("delegation-checkpoint", saved)).isEqualTo(response);
            assertThatThrownBy(() -> bridge.checkpoint(WORKER_A, taskId, 1, "late", "", null))
                    .hasMessageContaining("expired");
            assertThat(coordinator.transcript()).isEqualTo(committed);
            coordinator.expireLeases(clock.instant());
            bridge.registerWorker(hello(WORKER_A));
            assertThat(latestOffer(coordinator.transcript(), taskId).getResumeFrom().getResumeToken())
                    .isEqualTo("in-time");
        }
    }

    @Test
    void manualOfferAfterAutoReofferIsRefusedNamingTheOpenAttempt() {
        MutableClock clock = new MutableClock(START);
        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        String taskId = UUID.randomUUID().toString();

        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, taskId, reofferingSpec("raced task", false),
                    Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, taskId, 1);
            bridge.checkpoint(WORKER_A, taskId, 1, "saved-token", "saved", null);
        }

        clock.advance(Duration.ofSeconds(60));
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge restartedBridge = new DelegationBridge(restarted)) {
            // The reconnect sweep commits the automatic re-offer first.
            restartedBridge.registerWorker(hello(WORKER_A));
            assertThat(restarted.state().tasks().get(taskId).attempt()).isEqualTo(2);

            assertThatThrownBy(() -> restartedBridge.offer(WORKER_A, taskId,
                    reofferingSpec("raced task", false), Duration.ofSeconds(30), null))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("attempt 2")
                    .hasMessageContaining(WORKER_A);
            assertThat(restarted.state().clean()).isTrue();
        }
    }

    @Test
    void cancellingAnExpiredTaskKeepsItFromAutoReofferOnReconnect() {
        MutableClock clock = new MutableClock(START);
        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        String taskId = UUID.randomUUID().toString();

        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, taskId, reofferingSpec("held task", false),
                    Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, taskId, 1);
            bridge.checkpoint(WORKER_A, taskId, 1, "saved-token", "saved", null);
        }

        clock.advance(Duration.ofSeconds(60));
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge restartedBridge = new DelegationBridge(restarted)) {
            assertThat(restarted.expireLeases(clock.instant())).isEqualTo(1);
            assertThat(restarted.state().tasks().get(taskId).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);

            restartedBridge.cancel(taskId, "poster holds this task");
            restartedBridge.registerWorker(hello(WORKER_A));
            assertThat(restarted.state().tasks().get(taskId).phase())
                    .isEqualTo(DelegationReducer.Phase.CANCELLED);
        }

        // Replay the cancellation before reconnecting so the hold is tested across a process restart.
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge restartedBridge = new DelegationBridge(restarted)) {
            restartedBridge.registerWorker(hello(WORKER_A));

            var held = restarted.state().tasks().get(taskId);
            assertThat(held.phase()).isEqualTo(DelegationReducer.Phase.CANCELLED);
            assertThat(held.attempt()).isEqualTo(1);
            assertThat(latestOffer(restarted.transcript(), taskId).getAttempt()).isEqualTo(1);
            assertThat(restarted.state().clean()).isTrue();

            // The hold is not terminal for the task: an explicit offer resumes it.
            restartedBridge.offer(WORKER_A, taskId, reofferingSpec("held task", false),
                    Duration.ofSeconds(30), null);
            var resumed = restarted.state().tasks().get(taskId);
            assertThat(resumed.attempt()).isEqualTo(2);
            assertThat(resumed.phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(restarted.state().clean()).isTrue();
        }
    }

    @Test
    void reofferResumesFromTheLatestOfTwoCheckpointsOnOneAttempt() throws Exception {
        MutableClock clock = new MutableClock(START);
        String taskId = UUID.randomUUID().toString();
        try (var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), clock, new InMemoryTranscriptRepository(), false);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, taskId, reofferingSpec("retried turn", false),
                    Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, taskId, 1);
            var actions = DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);
            for (String call : List.of("first-call", "second-call")) {
                actions.execute("delegation-checkpoint", RecordCheckpointRequest.newBuilder()
                        .setWorkerId(WORKER_A).setTaskId(taskId).setAttempt(1)
                        .setResumeToken(call).setIdempotencyKey(call).build());
            }
            clock.advance(Duration.ofSeconds(30));
            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);
            assertThat(latestOffer(coordinator.transcript(), taskId).getResumeFrom().getResumeToken())
                    .isEqualTo("second-call");
        }
    }

    @Test
    void restartRecoveringElapsedLeaseAutoReoffersUponWorkerReconnect() {
        MutableClock clock = new MutableClock(START);
        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        String taskId = UUID.randomUUID().toString();

        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, taskId, reofferingSpec("restart task", false),
                    Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, taskId, 1);
            bridge.checkpoint(WORKER_A, taskId, 1, "before-crash-token", "saved", null);
        }

        // Advance past lease expiry while coordinator is offline, then restart.
        clock.advance(Duration.ofSeconds(60));
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge restartedBridge = new DelegationBridge(restarted)) {
            // Reconnecting worker triggers elapsed-lease expiry + automatic checkpoint re-offer.
            restartedBridge.registerWorker(hello(WORKER_A));

            DelegationReducer.TaskState state = restarted.state().tasks().get(taskId);
            assertThat(state.attempt()).isEqualTo(2);
            assertThat(state.phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            TaskOffer attempt2 = latestOffer(restarted.transcript(), taskId);
            assertThat(attempt2.getResumeFrom().getResumeToken()).isEqualTo("before-crash-token");
            assertThat(restarted.state().clean()).isTrue();
        }
    }

    @Test
    void concurrentCoordinatorCasConflictFencesStaleWriterAndReloadRecoversAuthoritativeState() {
        MutableClock clock = new MutableClock(START);
        CasBackingStore backing = new CasBackingStore();
        String taskId = UUID.randomUUID().toString();

        try (InProcessDelegationCoordinator coordA = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     clock, backing.newView(), false);
             DelegationBridge bridgeA = new DelegationBridge(coordA)) {
            bridgeA.registerWorker(hello(WORKER_A));
            bridgeA.offer(WORKER_A, taskId, spec("shared task"), Duration.ofSeconds(60), null);

            // Competing coordinator B loads the same transcript and commits a cancellation.
            try (InProcessDelegationCoordinator coordB = new InProcessDelegationCoordinator(
                         AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                         clock, backing.newView(), false)) {
                coordB.cancel(taskId, "coordinator B took ownership");

                // Stale coordinator A tries to mutate the same task: CAS fails closed and fences A.
                assertThatThrownBy(() -> coordA.cancel(taskId, "stale coordinator A write"))
                        .isInstanceOf(TranscriptConflictException.class);
                assertThat(coordA.isPublicationFenced()).isTrue();

                // Subsequent stale writes on fenced coordinator A fail closed.
                assertThatThrownBy(() -> coordA.offer(WORKER_A, UUID.randomUUID().toString(),
                        spec("denied while fenced"), Duration.ofSeconds(30)))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("unavailable");

                // Authoritative storage was never overwritten by stale coordinator A.
                assertThat(coordB.state().tasks().get(taskId).phase())
                        .isEqualTo(DelegationReducer.Phase.CANCELLED);

                // Explicit conflict recovery reconciles coordinator A from authoritative state.
                Optional<DelegationReducer.TaskState> recovered =
                        coordA.reloadTaskFromTranscript(taskId);
                assertThat(coordA.isPublicationFenced()).isFalse();
                assertThat(recovered).isPresent();
                assertThat(recovered.get().phase()).isEqualTo(DelegationReducer.Phase.CANCELLED);
                assertThat(coordA.transcript()).isEqualTo(coordB.transcript());

                // After reload and worker re-registration, coordinator A can publish cleanly.
                try (DelegationBridge freshBridge = new DelegationBridge(coordA)) {
                    freshBridge.registerWorker(hello(WORKER_B));
                    TaskOffer next = coordA.offer(WORKER_B, taskId, spec("recovered attempt"),
                            Duration.ofSeconds(60));
                    assertThat(next.getAttempt()).isEqualTo(2);
                }
            }
        }
    }

    @Test
    void failedReloadKeepsPublicationFencedUntilAuthoritativeReplaySucceeds() {
        CasBackingStore backing = new CasBackingStore();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     new MutableClock(START), backing.newView(), false);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER_A));
            Transcript valid = coordinator.transcript();
            Transcript invalid = valid.toBuilder().addEntries(TranscriptEntry.getDefaultInstance()).build();
            TranscriptRepository competing = backing.newView();
            competing.load();
            competing.save(invalid);

            assertThatThrownBy(() -> coordinator.offer(WORKER_A, UUID.randomUUID().toString(),
                    spec("revision conflict"), Duration.ofSeconds(30)))
                    .isInstanceOf(TranscriptConflictException.class);
            assertThatThrownBy(coordinator::reloadFromTranscript)
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(coordinator.isPublicationFenced()).isTrue();
            assertThatThrownBy(() -> coordinator.offer(WORKER_A, UUID.randomUUID().toString(),
                    spec("denied during recovery"), Duration.ofSeconds(30)))
                    .hasMessageContaining("unavailable");
            assertThat(backing.stored.get()).isEqualTo(invalid);

            competing.save(valid);
            coordinator.reloadFromTranscript();
            assertThat(coordinator.isPublicationFenced()).isFalse();
            assertThat(coordinator.transcript()).isEqualTo(valid);
            // The failed replay never replaced the live projection, and the successful one
            // carried the connected worker's stream across.
            assertThat(coordinator.workers()).singleElement().satisfies(worker -> {
                assertThat(worker.workerId()).isEqualTo(WORKER_A);
                assertThat(worker.connected()).isTrue();
            });
            assertThat(coordinator.offer(WORKER_A, UUID.randomUUID().toString(),
                    spec("after recovery"), Duration.ofSeconds(30)).getAttempt()).isOne();
        }
    }

    @Test
    void aConflictTriggeredReloadKeepsTheConnectedWorkersStreamLive() {
        MutableClock clock = new MutableClock(START);
        CasBackingStore backing = new CasBackingStore();
        String working = UUID.randomUUID().toString();
        String other = UUID.randomUUID().toString();
        String spare = UUID.randomUUID().toString();
        try (InProcessDelegationCoordinator coordA = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     clock, backing.newView(), false);
             DelegationBridge bridgeA = new DelegationBridge(coordA)) {
            bridgeA.registerWorker(hello(WORKER_A));
            bridgeA.offer(WORKER_A, working, spec("in progress"), Duration.ofSeconds(60), null);
            bridgeA.accept(WORKER_A, working, 1);
            bridgeA.offer(WORKER_A, other, spec("cancelled elsewhere"), Duration.ofSeconds(60),
                    null);
            bridgeA.offer(WORKER_A, spare, spec("loses the race"), Duration.ofSeconds(60), null);

            try (InProcessDelegationCoordinator coordB = new InProcessDelegationCoordinator(
                         AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                         clock, backing.newView(), false)) {
                coordB.cancel(other, "coordinator B took it back");
            }
            // Coordinator A's own action loses the compare-and-set; the worker's stream is
            // not involved and stays open.
            assertThatThrownBy(() -> coordA.cancel(spare, "lost to the race"))
                    .isInstanceOf(TranscriptConflictException.class);
            assertThat(coordA.isPublicationFenced()).isTrue();

            coordA.reloadFromTranscript();

            assertThat(coordA.workers()).singleElement().satisfies(worker ->
                    assertThat(worker.connected()).isTrue());
            assertThat(bridgeA.progress(WORKER_A, working, 1, "still working")).isPositive();
            assertThat(coordA.state().tasks().get(other).phase())
                    .isEqualTo(DelegationReducer.Phase.CANCELLED);
            assertThat(coordA.state().tasks().get(spare).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(coordA.state().clean()).isTrue();
        }
    }

    @Test
    void anExpiredCheckpointedAttemptWithoutOptInWaitsForAnExplicitOfferAfterRestart() {
        MutableClock clock = new MutableClock(START);
        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        String taskId = UUID.randomUUID().toString();
        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, taskId, spec("historical task"), Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, taskId, 1);
            bridge.checkpoint(WORKER_A, taskId, 1, "old-token", "saved", null);
        }
        clock.advance(Duration.ofSeconds(60));
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(restarted)) {
            bridge.registerWorker(hello(WORKER_A));

            DelegationReducer.TaskState state = restarted.state().tasks().get(taskId);
            assertThat(state.attempt()).isEqualTo(1);
            assertThat(state.phase()).isEqualTo(DelegationReducer.Phase.EXPIRED);
        }
    }

    @Test
    void automaticReofferStopsAtTheAttemptCeilingAndAfterTheResumeWindow() {
        MutableClock clock = new MutableClock(START);
        String capped = UUID.randomUUID().toString();
        String stale = UUID.randomUUID().toString();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock,
                     new InMemoryTranscriptRepository(), false);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER_A));
            TaskSpec twoAttempts = reofferingSpec("capped", false).toBuilder()
                    .setAutoReoffer(reofferingSpec("capped", false).getAutoReoffer().toBuilder()
                            .setMaxAttempt(2))
                    .build();
            bridge.offer(WORKER_A, capped, twoAttempts, Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, capped, 1);
            bridge.checkpoint(WORKER_A, capped, 1, "capped-1", "saved", null);
            clock.advance(Duration.ofSeconds(31));
            coordinator.expireLeases(clock.instant());
            assertThat(coordinator.state().tasks().get(capped).attempt()).isEqualTo(2);

            bridge.accept(WORKER_A, capped, 2);
            bridge.checkpoint(WORKER_A, capped, 2, "capped-2", "saved", null);
            clock.advance(Duration.ofSeconds(31));
            coordinator.expireLeases(clock.instant());
            DelegationReducer.TaskState atCeiling = coordinator.state().tasks().get(capped);
            assertThat(atCeiling.attempt()).isEqualTo(2);
            assertThat(atCeiling.phase()).isEqualTo(DelegationReducer.Phase.EXPIRED);
        }

        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, stale, reofferingSpec("stale", false), Duration.ofSeconds(30),
                    null);
            bridge.accept(WORKER_A, stale, 1);
            bridge.checkpoint(WORKER_A, stale, 1, "stale-1", "saved", null);
        }
        // The resume window is one hour after the lease deadline.
        clock.advance(Duration.ofHours(2));
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(restarted)) {
            bridge.registerWorker(hello(WORKER_A));
            DelegationReducer.TaskState state = restarted.state().tasks().get(stale);
            assertThat(state.attempt()).isEqualTo(1);
            assertThat(state.phase()).isEqualTo(DelegationReducer.Phase.EXPIRED);
        }
    }

    @Test
    void anExplicitlyTargetedTaskIsReofferedOnlyToItsOwnWorkerUnlessOthersAreAllowed() {
        MutableClock clock = new MutableClock(START);
        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        String pinned = UUID.randomUUID().toString();
        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, pinned, reofferingSpec("pinned", false),
                    Duration.ofSeconds(30), null);
            bridge.accept(WORKER_A, pinned, 1);
            bridge.checkpoint(WORKER_A, pinned, 1, "workspace-of-a", "saved", null);
        }
        clock.advance(Duration.ofSeconds(60));
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridgeB = new DelegationBridge(restarted);
             DelegationBridge bridgeA = new DelegationBridge(restarted)) {
            bridgeB.registerWorker(hello(WORKER_B));
            assertThat(restarted.expireLeases(clock.instant())).isOne();
            assertThat(restarted.state().tasks().get(pinned).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);

            bridgeA.registerWorker(hello(WORKER_A));
            DelegationReducer.TaskState reoffered = restarted.state().tasks().get(pinned);
            assertThat(reoffered.attempt()).isEqualTo(2);
            assertThat(reoffered.phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(latestOfferEntry(restarted.transcript(), pinned).getWorkerId())
                    .isEqualTo(WORKER_A);
        }
    }

    @Test
    void workerStreamAndReplayedEventsCarryProfileSelectionWithoutThePosterPolicy() throws Exception {
        var clock = new MutableClock(START);
        var store = new InMemoryTranscriptRepository();
        var profile = profile("enforced", "openai", "model", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED);
        var route = RouteTaskRequest.newBuilder().setSpec(spec("routed task"))
                .setPolicy(enforcedOnlyPolicy()).setIdempotencyKey("route-1").build();
        var poster = Caller.scoped("poster", Set.of(Scopes.WORKER_COORDINATE));
        var other = Caller.scoped("other", Set.of(Scopes.WORKER_COORDINATE));
        var frames = new ArrayList<DelegateResponse>();
        RouteTaskResponse first;
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             var bridge = new DelegationBridge(coordinator)) {
            coordinator.delegate(new StreamObserver<>() {
                @Override public void onNext(DelegateResponse value) { frames.add(value); }
                @Override public void onError(Throwable error) { throw new AssertionError(error); }
                @Override public void onCompleted() { }
            }).onNext(DelegateRequest.newBuilder().setFrameId(UUID.randomUUID().toString())
                    .setSeq(1).setSentAt(Timestamps.fromMillis(START.toEpochMilli()))
                    .setHello(helloWithProfile(WORKER_A, profile)).build());
            var catalog = DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);
            first = (RouteTaskResponse) catalog.execute("delegation-route", route, poster);
            var saved = latestOffer(coordinator.transcript(), first.getTaskId());
            assertThat(saved.getRoutingPolicy()).isEqualTo(route.getPolicy());
            assertThat(saved.getAllowedProfileIdsList()).containsExactly(profile.getProfileId());
            assertThat(first.getOffer()).isEqualTo(saved.toBuilder().clearRoutingPolicy().build());
            assertThat(frames.getLast().getOffer()).isEqualTo(first.getOffer());
            var second = (RouteTaskResponse) catalog.execute("delegation-route", route, other);
            assertThat(second.getTaskId()).isNotEqualTo(first.getTaskId());
            assertThat(frames.getLast().getOffer()).isEqualTo(second.getOffer());
            assertThat(second.getOffer().hasRoutingPolicy()).isFalse();
        }
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             var bridge = new DelegationBridge(coordinator)) {
            var catalog = DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);
            assertThat(catalog.execute("delegation-route", route, poster)).isEqualTo(first);
            var watch = (WatchEventsResponse) catalog.execute("delegation-watch",
                    WatchEventsRequest.newBuilder().setTaskId(first.getTaskId()).setTimeoutMs(0).build(), other);
            var read = (ReadTranscriptResponse) catalog.execute("delegation-transcript",
                    ReadTranscriptRequest.newBuilder().setTaskId(first.getTaskId()).build(), other);
            assertThat(read.getEventsList()).isEqualTo(watch.getEventsList()).singleElement().satisfies(event -> {
                assertThat(event.getEntry().hasRequestBinding()).isFalse();
                assertThat(event.getEntry().getCoordinatorFrame().getOffer()).isEqualTo(first.getOffer());
            });
            assertThat(latestOffer(coordinator.transcript(), first.getTaskId()).getRoutingPolicy())
                    .isEqualTo(route.getPolicy());
        }
    }

    @Test
    void perOfferRoutingPolicyOverrideRejectsPromptedFallbackOnLiveCheckpointReoffer() {
        MutableClock clock = new MutableClock(START);
        String taskId = UUID.randomUUID().toString();
        ModelProfile enforced = profile("enforced-profile", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED);
        ModelProfile prompted = profile("prompted-profile", "cursor", "auto",
                StructuredOutput.STRUCTURED_OUTPUT_PROMPTED);
        RoutingPolicy enforcedOnly = enforcedOnlyPolicy();

        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock,
                     new InMemoryTranscriptRepository(), false);
             DelegationBridge bridgeA = new DelegationBridge(coordinator);
             DelegationBridge bridgeB = new DelegationBridge(coordinator)) {
            bridgeA.registerWorker(helloWithProfile(WORKER_A, enforced));
            bridgeB.registerWorker(helloWithProfile(WORKER_B, prompted));

            // Coordinator has no global poster policy; only the per-offer override requires ENFORCED.
            var routed = bridgeA.routeOffer(taskId, reofferingSpec("strictly enforced task", true),
                    Duration.ofSeconds(30), null, enforcedOnly);
            assertThat(routed.workerId()).isEqualTo(WORKER_A);
            assertThat(routed.offer().getRoutingPolicy()).isEqualTo(enforcedOnly);
            bridgeA.accept(WORKER_A, taskId, 1, enforced.getProfileId());
            bridgeA.checkpoint(WORKER_A, taskId, 1, "cp-enforced-1", "saved", null);

            // Disconnect the ENFORCED worker so only the PROMPTED worker remains connected.
            bridgeA.close();
            clock.advance(Duration.ofSeconds(31));
            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);

            // Attempt 2 MUST NOT re-offer to the PROMPTED-only worker.
            DelegationReducer.TaskState afterExpiry = coordinator.state().tasks().get(taskId);
            assertThat(afterExpiry.attempt()).isEqualTo(1);
            assertThat(afterExpiry.phase()).isEqualTo(DelegationReducer.Phase.EXPIRED);

            // Once an ENFORCED worker connects, automatic checkpoint re-offer succeeds with policy intact.
            try (DelegationBridge bridgeC = new DelegationBridge(coordinator)) {
                bridgeC.registerWorker(helloWithProfile("worker-enforced-2", enforced));
                DelegationReducer.TaskState reoffered = coordinator.state().tasks().get(taskId);
                assertThat(reoffered.attempt()).isEqualTo(2);
                assertThat(reoffered.phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
                TaskOffer attempt2 = latestOffer(coordinator.transcript(), taskId);
                assertThat(attempt2.getResumeFrom().getResumeToken()).isEqualTo("cp-enforced-1");
                assertThat(attempt2.getAllowedProfileIdsList())
                        .containsExactly(enforced.getProfileId());
                assertThat(attempt2.getRoutingPolicy()).isEqualTo(enforcedOnly);
                assertThat(coordinator.state().clean()).isTrue();
            }
        }
    }

    @Test
    void perOfferRoutingPolicyOverridePersistsAcrossRestartAndRejectsPromptedWorker() {
        MutableClock clock = new MutableClock(START);
        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        String taskId = UUID.randomUUID().toString();
        ModelProfile enforced = profile("enforced-profile", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED);
        ModelProfile prompted = profile("prompted-profile", "cursor", "auto",
                StructuredOutput.STRUCTURED_OUTPUT_PROMPTED);
        RoutingPolicy enforcedOnly = enforcedOnlyPolicy();

        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(helloWithProfile(WORKER_A, enforced));
            bridge.routeOffer(taskId, reofferingSpec("restart enforced task", false),
                    Duration.ofSeconds(30), null, enforcedOnly);
            bridge.accept(WORKER_A, taskId, 1, enforced.getProfileId());
            bridge.checkpoint(WORKER_A, taskId, 1, "cp-restart-enforced", "saved", null);
        }

        // Advance past expiry while offline, then start a fresh coordinator with no global policy.
        clock.advance(Duration.ofSeconds(60));
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge restartedBridge = new DelegationBridge(restarted)) {
            // Connecting a PROMPTED-only worker and sweeping elapsed leases MUST reject PROMPTED.
            restartedBridge.registerWorker(helloWithProfile(WORKER_B, prompted));
            assertThat(restarted.expireLeases(clock.instant())).isEqualTo(1);
            DelegationReducer.TaskState rejectedState = restarted.state().tasks().get(taskId);
            assertThat(rejectedState.attempt()).isEqualTo(1);
            assertThat(rejectedState.phase()).isEqualTo(DelegationReducer.Phase.EXPIRED);

            // Connecting an ENFORCED worker re-offers attempt 2 with the persisted policy intact.
            restartedBridge.registerWorker(helloWithProfile(WORKER_A, enforced));
            DelegationReducer.TaskState reoffered = restarted.state().tasks().get(taskId);
            assertThat(reoffered.attempt()).isEqualTo(2);
            assertThat(reoffered.phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            TaskOffer attempt2 = latestOffer(restarted.transcript(), taskId);
            assertThat(attempt2.getResumeFrom().getResumeToken()).isEqualTo("cp-restart-enforced");
            assertThat(attempt2.getAllowedProfileIdsList())
                    .containsExactly(enforced.getProfileId());
            assertThat(attempt2.getRoutingPolicy()).isEqualTo(enforcedOnly);
            var visible = restarted.eventsAfter(taskId, 0).getLast().entry().getCoordinatorFrame().getOffer();
            assertThat(visible).isEqualTo(attempt2.toBuilder().clearRoutingPolicy().build());
            assertThat(restarted.state().clean()).isTrue();
        }
    }

    private static RoutingPolicy enforcedOnlyPolicy() {
        return RoutingPolicy.newBuilder()
                .setPolicyId("enforced-only-override")
                .addRules(RoutingRule.newBuilder()
                        .setId("require-enforced")
                        .setWhen("profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("task requires ENFORCED structured output")
                        .build())
                .build();
    }

    private static ModelProfile profile(String id, String provider, String model,
                                        StructuredOutput output) {
        return ModelProfile.newBuilder()
                .setProfileId(id)
                .setProvider(provider)
                .setModelId(model)
                .addTierTags("tier-1")
                .addSkillTags("java-gradle")
                .setStructuredOutput(output)
                .setToolUse(true)
                .setContextWindow(128000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(1800).build())
                .setCostInput(1.0)
                .setCostOutput(2.0)
                .setCurrency("USD")
                .build();
    }

    private static WorkerHello helloWithProfile(String workerId, ModelProfile profile) {
        return WorkerHello.newBuilder()
                .setWorkerId(workerId)
                .setProtocolVersion(1)
                .setProvider(profile.getProvider())
                .setModel(profile.getModelId())
                .addProfileIds(profile.getProfileId())
                .addProfiles(profile)
                .build();
    }

    private static TaskOffer latestOffer(Transcript transcript, String taskId) {
        return transcript.getEntriesList().stream()
                .filter(e -> e.hasCoordinatorFrame()
                        && e.getCoordinatorFrame().getTaskId().equals(taskId)
                        && e.getCoordinatorFrame().hasOffer())
                .map(e -> e.getCoordinatorFrame().getOffer())
                .reduce((first, second) -> second)
                .orElseThrow();
    }

    private static WorkerHello hello(String workerId) {
        return WorkerHello.newBuilder()
                .setWorkerId(workerId)
                .setProtocolVersion(1)
                .setProvider("codex")
                .build();
    }

    /** A spec that opts in to automatic re-offer up to attempt 3 within one hour. */
    private static TaskSpec reofferingSpec(String objective, boolean allowOtherWorkers) {
        return spec(objective).toBuilder()
                .setAutoReoffer(AutoReofferPolicy.newBuilder()
                        .setMaxAttempt(3)
                        .setResumeWindow(com.google.protobuf.Duration.newBuilder()
                                .setSeconds(3_600))
                        .setAllowOtherWorkers(allowOtherWorkers))
                .build();
    }

    private static TranscriptEntry latestOfferEntry(Transcript transcript, String taskId) {
        TranscriptEntry latest = null;
        for (TranscriptEntry entry : transcript.getEntriesList()) {
            if (entry.getCoordinatorFrame().hasOffer()
                    && entry.getCoordinatorFrame().getTaskId().equals(taskId)) {
                latest = entry;
            }
        }
        assertThat(latest).as("an offer for task %s", taskId).isNotNull();
        return latest;
    }

    private static TaskSpec spec(String objective) {
        return TaskSpec.newBuilder()
                .setObjective(objective)
                .addAllowedScope("transform/delegation/**")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName("tests").setDescription("tests pass"))
                .build();
    }

    /** Multi-view CAS transcript store simulating competing coordinators sharing one document. */
    private static final class CasBackingStore {
        private final AtomicLong revision = new AtomicLong(0);
        private final AtomicReference<Transcript> stored = new AtomicReference<>();

        TranscriptRepository newView() {
            return new View(this);
        }

        private static final class View implements TranscriptRepository {
            private final CasBackingStore backing;
            private long expectedRevision;
            private boolean fenced;

            View(CasBackingStore backing) {
                this.backing = backing;
            }

            @Override
            public synchronized Optional<Transcript> load() {
                if (fenced) {
                    throw new IllegalStateException("fenced view");
                }
                expectedRevision = backing.revision.get();
                return Optional.ofNullable(backing.stored.get());
            }

            @Override
            public synchronized void save(Transcript transcript) {
                if (fenced) {
                    throw new IllegalStateException("fenced view");
                }
                synchronized (backing) {
                    if (backing.revision.get() != expectedRevision) {
                        fenced = true;
                        throw new TranscriptConflictException(
                                "compare-and-set revision conflict");
                    }
                    backing.stored.set(transcript);
                    expectedRevision = backing.revision.incrementAndGet();
                }
            }

            @Override
            public TranscriptRepository freshForRecovery() {
                return backing.newView();
            }
        }
    }

    private static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant start) {
            this.current = start;
        }

        void advance(Duration delta) {
            current = current.plus(delta);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }
}
