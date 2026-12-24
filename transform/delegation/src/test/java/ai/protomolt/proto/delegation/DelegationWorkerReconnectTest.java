package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;

import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;

import ai.protomolt.proto.delegation.v1.AgentDelegationServiceGrpc;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.commit;
import static ai.protomolt.proto.delegation.DelegationFixtures.evidence;
import static ai.protomolt.proto.delegation.DelegationFixtures.spec;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The worker-side adapter across stream termination. A worker whose stream died opens
 * a replacement stream with {@code start()}; its per-scope sequence counters carry
 * over, so the re-hello and every later frame continue the recorded transcript. A
 * frame consumed by the dead stream but never recorded is the one case the
 * replacement cannot hide: the reducer reports the gap loudly on the next frame.
 */
class DelegationWorkerReconnectTest {

    private static final Instant NOW = Instant.parse("2026-08-12T12:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    @Test
    void reconnectAcrossACoordinatorRestartContinuesTheRecordedScopes() throws Exception {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        AtomicReference<InProcessDelegationCoordinator> target =
                new AtomicReference<>(coordinator(repository));
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new ForwardingService(target)).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        DelegationWorker worker = new DelegationWorker(
                AgentDelegationServiceGrpc.newStub(channel),
                new ScriptedWorkerRunner(hello(), List.of((task, events) -> {
                    events.progress("mapped the envelope");
                    parked.countDown();
                    finish.await();
                    return candidate(task);
                })));
        try {
            worker.start();
            assertTrue(worker.awaitAdmission(Duration.ofSeconds(5)));
            target.get().offer(WORKER, TASK, spec("unit-tests"), Duration.ofMinutes(5));
            // The runner holds the lease and is parked mid-attempt.
            assertTrue(parked.await(5, TimeUnit.SECONDS));

            // The coordinator "restarts": the old instance closes (its streams
            // complete) and a restored instance takes over the same service.
            target.get().close();
            awaitStreamDown(worker);
            InProcessDelegationCoordinator restored = coordinator(repository);
            target.set(restored);

            // The replacement stream re-sends the hello; this instance's counters
            // carry over, so the admission is a continuation, not a rejection.
            worker.start();
            assertTrue(worker.awaitAdmission(Duration.ofSeconds(5)));
            assertTrue(worker.streamFailure().isEmpty());

            // The parked runner finishes on the replacement stream; its candidate
            // continues the attempt scope and lands in the restored coordinator.
            finish.countDown();
            awaitPhase(restored, DelegationReducer.Phase.CANDIDATE);

            assertTrue(restored.state().clean(), restored.state().findings().toString());
            List<Long> hellos = restored.transcript().getEntriesList().stream()
                    .filter(entry -> entry.getLane() == Lane.LANE_WORKER)
                    .map(TranscriptEntry::getWorkerFrame)
                    .filter(DelegateRequest::hasHello)
                    .map(DelegateRequest::getSeq)
                    .toList();
            assertEquals(List.of(1L, 2L), hellos);
            assertEquals(DelegationReducer.Phase.CANDIDATE,
                    restored.state().tasks().get(TASK).phase());
        } finally {
            worker.close();
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    @Test
    void aFrameLostWithTheDeadStreamSurfacesAsALoudGapAfterReconnect() throws Exception {
        FailingRepository repository = new FailingRepository();
        AtomicReference<InProcessDelegationCoordinator> target =
                new AtomicReference<>(coordinator(repository));
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new ForwardingService(target)).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        CountDownLatch finish = new CountDownLatch(1);
        DelegationWorker worker = new DelegationWorker(
                AgentDelegationServiceGrpc.newStub(channel),
                new ScriptedWorkerRunner(hello(), List.of((task, events) -> {
                    finish.await();
                    return candidate(task);
                })));
        try {
            worker.start();
            assertTrue(worker.awaitAdmission(Duration.ofSeconds(5)));
            target.get().offer(WORKER, TASK, spec("unit-tests"), Duration.ofMinutes(5));
            awaitPhase(target.get(), DelegationReducer.Phase.LEASED);

            // The repository outage kills the stream mid-session; the message's
            // sequence was consumed by the dead stream but never recorded.
            repository.failWrites = true;
            worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_QUESTION,
                    "is the lease long enough?", "", List.of());
            awaitStreamDown(worker);
            assertTrue(worker.streamFailure().isPresent());
            int entriesBefore = repository.current.getEntriesCount();
            int writesAtFailure = repository.writes;
            InProcessDelegationCoordinator failedCoordinator = target.get();
            assertThrows(IllegalStateException.class, failedCoordinator::transcript);
            assertThrows(IllegalStateException.class, failedCoordinator::state);
            assertThrows(IllegalStateException.class, () -> failedCoordinator.eventsAfter(TASK, 0));

            // The replacement stream re-admits (the session scope is intact), but the
            // client had already consumed sequence one for the lost attempt-zero message.
            // Reconstruct the coordinator from its last durable snapshot; sequence two
            // now exposes the gap instead of being accepted or hidden by stale state.
            repository.failWrites = false;
            failedCoordinator.close();
            target.set(coordinator(repository));
            worker.start();
            assertTrue(worker.awaitAdmission(Duration.ofSeconds(5)));
            worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_QUESTION,
                    "asking again", "", List.of());
            awaitStreamDown(worker);
            assertTrue(worker.streamFailure().isPresent());
            InProcessDelegationCoordinator restored = target.get();
            // The hello and its admission are two entries of one save.
            assertEquals(entriesBefore + 2, restored.transcript().getEntriesCount());
            assertEquals(writesAtFailure + 1, repository.writes);
            assertTrue(restored.transcript().getEntriesList().stream()
                    .noneMatch(entry -> entry.hasWorkerFrame()
                            && entry.getWorkerFrame().hasTaskMessage()));
            assertTrue(restored.state().clean(), restored.state().findings().toString());
        } finally {
            finish.countDown();
            worker.close();
            channel.shutdownNow();
            server.shutdownNow();
            target.get().close();
        }
    }

    @Test
    void startWhileTheStreamIsLiveStillFailsFast() throws Exception {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        InProcessDelegationCoordinator coordinator = coordinator(repository);
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(coordinator).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        DelegationWorker worker = new DelegationWorker(
                AgentDelegationServiceGrpc.newStub(channel),
                new ScriptedWorkerRunner(hello(), List.of()));
        try {
            worker.start();
            assertTrue(worker.awaitAdmission(Duration.ofSeconds(5)));
            assertThrows(IllegalStateException.class, worker::start);
        } finally {
            worker.close();
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    private static InProcessDelegationCoordinator coordinator(TranscriptRepository repository) {
        return new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), CLOCK, repository);
    }

    private static WorkerHello hello() {
        return WorkerHello.newBuilder()
                .setWorkerId(WORKER)
                .setProtocolVersion(1)
                .setProvider("scripted")
                .setModel("deterministic")
                .addCapabilities(WorkerCapability.newBuilder().setName("java-build"))
                .build();
    }

    private static CompletionCandidate candidate(WorkerRunner.WorkerTask task) {
        return CompletionCandidate.newBuilder()
                .setAttempt(task.offer().getAttempt())
                .setRevision(task.expectedRevision())
                .setSummary("implemented and proven")
                .addEvidence(evidence("unit-tests"))
                .addCommits(commit("reconnect-output"))
                .build();
    }

    private static void awaitPhase(InProcessDelegationCoordinator coordinator,
                                   DelegationReducer.Phase phase) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            DelegationReducer.TaskState state = coordinator.state().tasks().get(TASK);
            if (state != null && state.phase() == phase) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("task did not reach phase " + phase);
    }

    private static void awaitStreamDown(DelegationWorker worker) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (!worker.streamOpen()) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("the worker stream did not terminate");
    }

    /** Routes every incoming stream to the coordinator instance currently mounted. */
    private static final class ForwardingService
            extends AgentDelegationServiceGrpc.AgentDelegationServiceImplBase {
        private final AtomicReference<InProcessDelegationCoordinator> target;

        private ForwardingService(AtomicReference<InProcessDelegationCoordinator> target) {
            this.target = target;
        }

        @Override
        public StreamObserver<DelegateRequest> delegate(
                StreamObserver<DelegateResponse> responseObserver) {
            return target.get().delegate(responseObserver);
        }
    }

    private static final class FailingRepository implements TranscriptRepository {
        private Transcript current = Transcript.getDefaultInstance();
        private boolean failWrites;
        private int writes;

        @Override
        public Optional<Transcript> load() {
            return current.getEntriesCount() == 0 ? Optional.empty() : Optional.of(current);
        }

        @Override
        public void save(Transcript transcript) {
            writes++;
            if (failWrites) {
                throw new IllegalStateException("repository unavailable");
            }
            current = transcript;
        }
    }

}
