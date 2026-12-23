package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskReject;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Timestamp;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every lease has a timer after the coordinator restarts or reloads its transcript, and that
 * timer respects what another coordinator wrote to the same transcript.
 */
class CoordinatorRestoredLeaseTest {
    private static final Instant START = Instant.parse("2026-12-10T06:00:00Z");
    /**
     * The timer sleeps in real time and looks at the clock once, so a test has this long to
     * bring its task into place before it moves the clock.
     */
    private static final Duration LEASE = Duration.ofSeconds(3);
    private static final Duration PATIENCE = Duration.ofSeconds(20);
    private static final String REVIEWED_TASK = uuid("reviewed-task");

    private final MutableClock clock = new MutableClock();
    private final InMemoryTranscriptRepository store = new InMemoryTranscriptRepository();

    @Test
    void anOfferAcceptedAfterARestartExpiresWhenItsWorkerDisappears() throws Exception {
        try (var first = coordinator(CandidateReviewer.manual())) {
            new Worker(first, 1);
            first.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        }
        try (var restarted = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(restarted, 2);
            worker.accept(TASK, 1);
            worker.disconnect();
            clock.advance(LEASE);

            awaitExpiry(restarted, 1);
        }
    }

    @Test
    void anOfferAcceptedAfterAReloadExpiresAlsoWhenAnEarlierAttemptWasRejected() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.send(TASK, 1, DelegateRequest.newBuilder()
                    .setReject(TaskReject.newBuilder().setAttempt(1).setReason("busy")));
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);

            coordinator.reloadFromTranscript();
            worker.accept(TASK, 2);
            worker.disconnect();
            clock.advance(LEASE);

            awaitExpiry(coordinator, 2);
        }
    }

    @Test
    void anIdleCoordinatorSeesTheRenewalOfAnotherOneInsteadOfExpiringTheLease() throws Exception {
        CountDownLatch reviewing = new CountDownLatch(1);
        CountDownLatch verdict = new CountDownLatch(1);
        CandidateReviewer slow = context -> {
            reviewing.countDown();
            verdict.await();
            return CandidateReviewer.ReviewDecision.accept("good");
        };
        try (var busy = coordinator(slow); var idle = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(busy, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            busy.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE.multipliedBy(100));
            worker.accept(TASK, 1);
            worker.accept(REVIEWED_TASK, 1);
            idle.reloadFromTranscript();
            long seen = idle.transcript().getEntriesCount();

            worker.send(TASK, 1, DelegateRequest.newBuilder()
                    .setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
            worker.send(REVIEWED_TASK, 1, DelegateRequest.newBuilder().setCompletion(candidate()));
            reviewing.await();
            clock.advance(LEASE);

            // The timer of the lease as it was before the renewal wakes the idle coordinator.
            assertThat(idle.waitForEvent(TASK, seen, PATIENCE)).isPresent();
            assertThat(idle.isPublicationFenced()).isFalse();
            assertThat(idle.transcript()).isEqualTo(busy.transcript());
            assertThat(idle.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.LEASED);

            verdict.countDown();
            assertThat(busy.waitForEvent(REVIEWED_TASK, busy.transcript().getEntriesCount(), PATIENCE))
                    .hasValueSatisfying(event ->
                            assertThat(event.entry().getCoordinatorFrame().hasAccepted()).isTrue());
        } finally {
            verdict.countDown();
        }
    }

    private InProcessDelegationCoordinator coordinator(CandidateReviewer reviewer) {
        return new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(), reviewer, clock, store);
    }

    private static void awaitExpiry(InProcessDelegationCoordinator coordinator, int attempt)
            throws InterruptedException {
        long cursor = coordinator.transcript().getEntriesList().stream()
                .takeWhile(entry -> !entry.getCoordinatorFrame().hasExpired()).count();
        assertThat(coordinator.waitForEvent(TASK, cursor, PATIENCE)).hasValueSatisfying(event ->
                assertThat(event.entry().getCoordinatorFrame().getExpired().getAttempt()).isEqualTo(attempt));
        assertThat(coordinator.state().clean()).isTrue();
    }

    private static CompletionCandidate candidate() {
        return CompletionCandidate.newBuilder().setAttempt(1).setRevision(1).setSummary("done")
                .addCommits(DelegationFixtures.commit("done"))
                .addArtifacts(DelegationFixtures.artifact("done"))
                .addEvidence(DelegationFixtures.evidence("tests")).build();
    }

    /** A worker stream that sends exactly the frames a test asks for. */
    private final class Worker {
        private final Map<String, Long> sequences = new HashMap<>();
        private final StreamObserver<DelegateRequest> requests;
        private Throwable failure;

        Worker(InProcessDelegationCoordinator coordinator, long helloSequence) {
            requests = coordinator.delegate(new StreamObserver<>() {
                @Override
                public void onNext(DelegateResponse value) {
                }

                @Override
                public void onError(Throwable error) {
                    failure = error;
                }

                @Override
                public void onCompleted() {
                }
            });
            sequences.put(" 0", helloSequence - 1);
            send("", 0, DelegateRequest.newBuilder().setHello(WorkerHello.newBuilder()
                    .setWorkerId(WORKER).setProtocolVersion(1).setProvider("fixture").setModel("fixture-1")
                    .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation"))));
        }

        void accept(String taskId, int attempt) {
            send(taskId, attempt, DelegateRequest.newBuilder()
                    .setAccept(TaskAccept.newBuilder().setAttempt(attempt)));
        }

        void send(String taskId, int attempt, DelegateRequest.Builder payload) {
            requests.onNext(payload.setFrameId(UUID.randomUUID().toString()).setTaskId(taskId)
                    .setSeq(sequences.merge(taskId + " " + attempt, 1L, Long::sum))
                    .setSentAt(Timestamp.newBuilder().setSeconds(clock.instant().getEpochSecond()))
                    .build());
            assertThat(failure).isNull();
        }

        void disconnect() {
            requests.onCompleted();
        }
    }

    private static final class MutableClock extends Clock {
        private volatile Instant instant = START;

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
            return instant;
        }

        private void advance(Duration duration) {
            instant = instant.plus(duration);
        }
    }
}
