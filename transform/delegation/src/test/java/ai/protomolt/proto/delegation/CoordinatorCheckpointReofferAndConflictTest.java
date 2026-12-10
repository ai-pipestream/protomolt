package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Optional;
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

            TaskOffer original = bridge.offer(WORKER_A, withCheckpoint, spec("task with checkpoint"),
                    Duration.ofNanos(leaseNanos), null);
            bridge.accept(WORKER_A, withCheckpoint, 1);
            bridge.checkpoint(WORKER_A, withCheckpoint, 1, "cp-token-1", "first", null);
            bridge.checkpoint(WORKER_A, withCheckpoint, 1, "cp-token-2", "latest", null);

            bridge.offer(WORKER_A, withoutCheckpoint, spec("task without checkpoint"),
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
    void restartRecoveringElapsedLeaseAutoReoffersUponWorkerReconnect() {
        MutableClock clock = new MutableClock(START);
        InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();
        String taskId = UUID.randomUUID().toString();

        try (InProcessDelegationCoordinator first = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store, false);
             DelegationBridge bridge = new DelegationBridge(first)) {
            bridge.registerWorker(hello(WORKER_A));
            bridge.offer(WORKER_A, taskId, spec("restart task"), Duration.ofSeconds(30), null);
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
        }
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
