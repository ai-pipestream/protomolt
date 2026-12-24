package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** A hello ends the leases whose time has passed, and does not fence a coordinator over them. */
class CoordinatorHelloLeaseTest extends CoordinatorLeaseFixture {

    private static final String ALLOWED = "allowed";
    private static final String NOT_ALLOWED = "not-allowed";

    private enum Hello { ADMITTED, REFUSED, REFUSED_AGAIN, REFUSED_BESIDE_ITS_CONNECTION }

    static Stream<Arguments> hellosAfterTheClockJumped() {
        return Stream.of(WORKER, HEALTHY_WORKER).flatMap(sender -> Stream.of(Hello.values()).flatMap(hello ->
                Stream.of(Phase.LEASED, Phase.OFFERED).map(phase -> arguments(sender, hello, phase))));
    }

    /**
     * The machine was suspended or its clock was set forward, so the timer still waits for an hour
     * although the time has passed. All connections are gone then, and a hello is the first thing
     * that arrives, maybe from another worker.
     */
    @ParameterizedTest
    @MethodSource("hellosAfterTheClockJumped")
    void aHelloWakesTheTimersWhoseTimeHasPassed(String sender, Hello hello, Phase phase) throws Exception {
        try (var coordinator = coordinatorWithPolicy("only", true)) {
            Worker holder = new Worker(coordinator, WORKER, 1);
            Worker comesBack = sender.equals(WORKER) ? holder : new Worker(coordinator, sender, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            if (phase == Phase.LEASED) {
                holder.accept(TASK, 1);
            }
            if (hello != Hello.REFUSED_BESIDE_ITS_CONNECTION) {
                comesBack.disconnect();
            }
            long number = 2;
            if (hello == Hello.REFUSED_AGAIN) {
                assertThat(sayHello(coordinator, sender, number++, NOT_ALLOWED).received).hasSize(1);
            }
            theWaitingTimers(1);
            clock.advance(LONG_LEASE);

            sayHello(coordinator, sender, number, hello == Hello.ADMITTED ? ALLOWED : NOT_ALLOWED);

            theWaitingTimers(0);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(phase == Phase.LEASED ? Phase.EXPIRED : Phase.OFFERED);
        }
    }

    /** Another worker may still be busy with its lease, so that one stays without a timer. */
    @ParameterizedTest
    @EnumSource(value = Hello.class, names = {"ADMITTED", "REFUSED", "REFUSED_AGAIN"})
    void afterARestartAHelloArmsTheLeasesAndOpenOffersOfItsWorkerOnly(Hello hello) throws Exception {
        try (var stopped = coordinatorWithPolicy("stopped", false)) {
            String othersTask = uuid("task of the other worker");
            Worker other = new Worker(stopped, HEALTHY_WORKER, 1);
            stopped.offer(HEALTHY_WORKER, othersTask, DelegationFixtures.spec("tests"), LEASE);
            other.accept(othersTask, 1);
            Worker worker = new Worker(stopped, WORKER, 1);
            stopped.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            stopped.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.disconnect();
            if (hello == Hello.REFUSED_AGAIN) {
                assertThat(sayHello(stopped, WORKER, 2, NOT_ALLOWED).received).hasSize(1);
            }
        }
        try (var restarted = coordinatorWithPolicy("restarted", true)) {
            theWaitingTimers(0);

            sayHello(restarted, WORKER, hello == Hello.REFUSED_AGAIN ? 3 : 2,
                    hello == Hello.ADMITTED ? ALLOWED : NOT_ALLOWED);

            theWaitingTimers(2);
        }
    }

    /** The lease ended while this coordinator was down, and another one has written since. */
    @Test
    void aRepeatedRefusalEndsALeaseWithoutFencingACoordinatorThatIsBehind() throws Exception {
        try (var busy = coordinatorWithPolicy("busy", false)) {
            leaseOfARefusedWorker(busy);
            try (var behind = coordinatorWithPolicy("behind", true)) {
                clock.advance(LEASE);
                new Worker(busy, HEALTHY_WORKER, 1);

                assertThat(sayHello(behind, WORKER, 3, NOT_ALLOWED).code()).isEqualTo(Status.Code.PERMISSION_DENIED);

                awaitExpiry(behind, 1);
                assertThat(behind.isPublicationFenced()).isFalse();
                assertThat(behind.transcript()).isEqualTo(store.stored());
            }
        }
    }

    /** The worker got in at the other coordinator again, which this one does not know yet. */
    @Test
    void aRefusalLeavesALeaseAloneThatAnotherCoordinatorHasRenewed() throws Exception {
        try (var busy = coordinatorWithPolicy("busy", false)) {
            leaseOfARefusedWorker(busy);
            try (var behind = coordinatorWithPolicy("behind", true)) {
                Worker back = new Worker(busy, WORKER, 3);
                back.sequences.put(TASK + " 1", 1L);
                back.send(TASK, 1, DelegateRequest.newBuilder().setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
                clock.advance(LEASE);
                var stored = store.stored();
                int known = behind.transcript().getEntriesCount();

                assertThat(sayHello(behind, WORKER, 4, NOT_ALLOWED).code())
                        .isEqualTo(Status.Code.FAILED_PRECONDITION);
                assertThat(behind.isPublicationFenced()).isFalse();
                assertThat(behind.transcript().getEntriesCount()).isEqualTo(known);

                assertThat(sayHello(behind, WORKER, 3, NOT_ALLOWED).code()).isEqualTo(Status.Code.PERMISSION_DENIED);
                assertThat(behind.waitForEvent(TASK, known, PATIENCE)).as("the renewal").isPresent();
                assertThat(behind.isPublicationFenced()).isFalse();
                assertThat(behind.state().tasks().get(TASK).phase()).isEqualTo(Phase.LEASED);
                assertThat(store.stored()).isEqualTo(stored);
            }
        }
    }

    /** The refusal is stored, and another coordinator is faster than the end of the lease. */
    @Test
    void aFirstRefusalDoesNotFenceWhenAnotherCoordinatorWritesRightAfterIt() throws Exception {
        try (var busy = coordinatorWithPolicy("busy", false)) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            worker.disconnect();
            try (var restarted = coordinatorWithPolicy("restarted", true)) {
                clock.advance(LEASE);
                store.afterSave = last -> {
                    store.afterSave = any -> { };
                    busy.reloadFromTranscript();
                    new Worker(busy, HEALTHY_WORKER, 1);
                };

                assertThat(sayHello(restarted, WORKER, 2, NOT_ALLOWED).received).singleElement()
                        .matches(DelegateResponse::hasAdmission);

                awaitExpiry(restarted, 1);
                assertThat(restarted.isPublicationFenced()).isFalse();
            }
        }
    }

    private void leaseOfARefusedWorker(InProcessDelegationCoordinator coordinator) {
        Worker worker = new Worker(coordinator, WORKER, 1);
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        worker.accept(TASK, 1);
        worker.disconnect();
        assertThat(sayHello(coordinator, WORKER, 2, NOT_ALLOWED).received).hasSize(1);
    }

    private InProcessDelegationCoordinator coordinatorWithPolicy(String name, boolean timers) {
        return new InProcessDelegationCoordinator(hello -> hello.getProvider().equals(NOT_ALLOWED)
                ? AdmissionPolicy.Decision.reject("the provider is not allowed") : AdmissionPolicy.Decision.admit(),
                CandidateReviewer.manual(), clock, store.view(name), timers);
    }

    private Answers sayHello(InProcessDelegationCoordinator coordinator, String workerId, long number,
                             String provider) {
        Answers stream = new Answers();
        coordinator.delegate(stream).onNext(DelegateRequest.newBuilder()
                .setFrameId(UUID.randomUUID().toString()).setSeq(number)
                .setSentAt(Timestamp.newBuilder().setSeconds(clock.instant().getEpochSecond()))
                .setHello(hello(workerId).toBuilder().setProvider(provider)).build());
        return stream;
    }

    /** What a worker receives on one stream. */
    private static final class Answers implements StreamObserver<DelegateResponse> {
        private final List<DelegateResponse> received = new CopyOnWriteArrayList<>();
        private volatile Throwable error;

        private Status.Code code() {
            return Status.fromThrowable(error).getCode();
        }

        @Override
        public void onNext(DelegateResponse frame) {
            received.add(frame);
        }

        @Override
        public void onError(Throwable failure) {
            error = failure;
        }

        @Override
        public void onCompleted() {
        }
    }
}
