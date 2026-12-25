package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;

/** The answer to every kind of hello, and what it changes. */
class DelegationHelloTableTest {

    /**
     * The first column is what the coordinator knows of the worker: "away" was admitted and has no
     * connection, "no answer" has a stored hello without an answer from an earlier version, and
     * "refused, open" is a refused worker whose stream is still open.
     *
     * <p>"behind" is a coordinator that has not read what another one wrote. The effect of a hello
     * is that it is saved with its answer, or that publication is fenced. Nothing else is written.
     *
     * <p>The last column is a lease of the worker that ended while the coordinator was down, and
     * that has no timer since. A lease whose timer is asleep, because the clock was set forward,
     * ends with every hello. After a fence both end with the next reload.
     */
    private static final String TABLE = """
            worker                          | hello                              | policy        | coordinator | answer              | effect | lease
            *                               | used number,used frame id,recorded | *             | *           | INVALID_ARGUMENT    |        | stays
            *                               | number ahead                       | *             | *           | FAILED_PRECONDITION |        | stays
            *                               | next number                        | fails         | *           | INTERNAL            |        | ends
            *                               | next number                        | reason too long | *         | PERMISSION_DENIED   |        | ends
            connected,refused,refused open  | next number                        | refuses       | *           | PERMISSION_DENIED   |        | ends
            new,away,no answer              | next number                        | refuses       | current     | refused             | saved  | ends
            new,away,no answer              | next number                        | refuses       | behind      | INTERNAL            | fenced | ends
            *                               | next number                        | admits        | current     | admitted            | saved  | ends
            *                               | next number                        | admits        | behind      | INTERNAL            | fenced | ends
            """;

    private static final List<String> WORKERS =
            List.of("new", "away", "no answer", "refused", "refused open", "connected");
    private static final List<String> HELLOS =
            List.of("next number", "used number", "number ahead", "used frame id", "recorded");
    private static final List<String> POLICIES = List.of("admits", "refuses", "reason too long", "fails");
    private static final List<String> COORDINATORS = List.of("current", "behind");
    private static final List<String> LEASES = List.of("none", "timer asleep", "no timer");

    /** {@code alone} is a hello that asks to be the only connection of its worker. */
    private record Case(String worker, String hello, String policy, String coordinator, String lease, boolean alone) {

        private boolean possible() {
            return switch (worker) {
                // Its first hello has nothing before it, and it has no task.
                case "new" -> lease.equals("none") && !hello.equals("used number") && !hello.equals("recorded");
                // The hello that made this stream has given the lease its timer.
                case "connected", "refused open" -> !lease.equals("no timer");
                default -> true;
            };
        }
    }

    private record Row(List<String> workers, List<String> hellos, String policy, String coordinator,
                       String answer, String effect, String lease) {
        private static Row of(String text) {
            String[] cells = Arrays.stream(text.split("\\|", -1)).map(String::strip).toArray(String[]::new);
            return new Row(List.of(cells[0].split(",")), List.of(cells[1].split(",")), cells[2], cells[3],
                    cells[4], cells[5], cells[6]);
        }

        private boolean covers(Case one) {
            return (workers.contains("*") || workers.contains(one.worker)) && hellos.contains(one.hello)
                    && (policy.equals("*") || policy.equals(one.policy))
                    && (coordinator.equals("*") || coordinator.equals(one.coordinator));
        }

        private String expected(Case one) {
            boolean taken = one.alone && one.worker.equals("connected");
            return describe(taken ? "ALREADY_EXISTS" : answer, taken ? "" : effect, switch (one.lease) {
                case "none" -> "none";
                case "no timer" -> lease;
                default -> "ends";
            });
        }
    }

    private static String describe(String answer, String effect, String lease) {
        return "answer " + answer + ", effect " + effect + ", lease " + lease;
    }

    @Test
    void everyHelloIsAnsweredAsTheTableSays() throws Exception {
        List<Row> rows = TABLE.lines().skip(1).map(Row::of).toList();
        List<Case> cases = combinations();
        assertThat(cases).hasSize(1088);
        List<String> wrong = new ArrayList<>();
        List<Future<String>> results = new ArrayList<>();
        try (var threads = Executors.newFixedThreadPool(32)) {
            for (Case one : cases) {
                List<Row> covering = rows.stream().filter(row -> row.covers(one)).toList();
                assertThat(covering).as("the rows for " + one).hasSize(1);
                String expected = covering.getFirst().expected(one);
                Callable<String> run = () -> {
                    String actual;
                    try {
                        actual = new Run(one).result(expected.endsWith("ends"));
                    } catch (Exception | AssertionError failure) {
                        actual = failure.toString();
                    }
                    return actual.equals(expected) ? "" : one + ": expected <" + expected + "> but was <" + actual + ">";
                };
                results.add(threads.submit(run));
            }
            for (Future<String> result : results) {
                if (!result.get().isEmpty()) {
                    wrong.add(result.get());
                }
            }
        }
        assertThat(wrong).isEmpty();
    }

    private static List<Case> combinations() {
        List<Case> all = new ArrayList<>();
        for (String worker : WORKERS) {
            for (String hello : HELLOS) {
                for (String policy : POLICIES) {
                    for (String coordinator : COORDINATORS) {
                        for (String lease : LEASES) {
                            all.add(new Case(worker, hello, policy, coordinator, lease, false));
                            all.add(new Case(worker, hello, policy, coordinator, lease, true));
                        }
                    }
                }
            }
        }
        return all.stream().filter(Case::possible).toList();
    }

    /** One combination, with its own store, clock and task. */
    private static final class Run extends CoordinatorLeaseFixture {
        private final Case one;
        private String policy = "admits";
        private DelegateRequest first;

        private Run(Case one) {
            this.one = one;
        }

        private String result(boolean leaseEnds) throws Exception {
            try (var other = coordinator("other", false)) {
                for (int number = 1; number <= 5; number++) {
                    new Worker(other, HEALTHY_WORKER, number).disconnect();
                }
                boolean here = one.worker.equals("connected");
                if (!here && !one.worker.equals("new")) {
                    historyAt(other).requests.onCompleted();
                }
                if (one.worker.equals("refused")) {
                    policy = "refuses";
                    new Answers(other, false).say(hello(2)).requests.onCompleted();
                } else if (one.worker.equals("no answer")) {
                    store.replace(store.stored().toBuilder().addEntries(TranscriptEntry.newBuilder()
                            .setWorkerId(WORKER).setLane(Lane.LANE_WORKER).setWorkerFrame(hello(2))).build());
                }
                try (var coordinator = coordinator("only", true)) {
                    Answers connected = here ? historyAt(coordinator) : null;
                    if (one.worker.equals("refused open")) {
                        policy = "refuses";
                        assertThat(new Answers(coordinator, false).say(hello(2)).received).hasSize(1);
                    }
                    return result(coordinator, other, connected, leaseEnds);
                }
            }
        }

        private String result(InProcessDelegationCoordinator coordinator, InProcessDelegationCoordinator other,
                Answers connected, boolean leaseEnds) throws Exception {
            if (one.lease.equals("timer asleep")) {
                coordinator.reloadFromTranscript();
                Thread timer = theWaitingTimers(1).iterator().next();
                assertThat(timer.getState()).isEqualTo(Thread.State.TIMED_WAITING);
            }
            if (one.coordinator.equals("behind")) {
                other.reloadFromTranscript();
                policy = "admits";
                new Worker(other, HEALTHY_WORKER, 6);
            }
            if (!one.lease.equals("none")) {
                clock.advance(LONG_LEASE);
            }
            long hellos = storedHellos();
            int others = store.stored().getEntriesCount();
            long next = switch (one.worker) {
                case "new" -> 1;
                case "away", "connected" -> 2;
                default -> 3;
            };

            policy = one.policy;
            Answers answers = new Answers(coordinator, one.alone).say(switch (one.hello) {
                case "next number" -> hello(next);
                case "used number" -> hello(next - 1);
                case "number ahead" -> hello(next + 1);
                case "used frame id" -> hello(next).toBuilder().setFrameId(usedFrameId()).build();
                default -> first;
            });
            String answer = answers.answer();
            policy = "admits";
            if (answers.error != null) {
                answers.say(hello(next)); // The stream has ended, so this one goes nowhere.
                assertThat(answers.received).isEmpty();
            }
            boolean fenced = coordinator.isPublicationFenced();
            long saved = storedHellos() - hellos;
            if (one.lease.equals("none")) {
                assertThat(store.stored().getEntriesCount()).as("entries").isEqualTo(others + 2 * saved);
            }

            if (fenced) {
                coordinator.reloadFromTranscript();
            }
            String lease = one.lease.equals("none") ? "none" : leaseHasEnded(leaseEnds) ? "ends" : "stays";
            if (connected != null && !(saved == 1 && answer.equals("admitted"))) {
                assertThat(connected.error).isNull();
                assertThat(coordinator.workers()).filteredOn(view -> view.workerId().equals(WORKER)).singleElement()
                        .matches(view -> view.admitted() && view.connected() && view.hello().equals(first.getHello()));
            }
            // Whatever went wrong, the right number gets the worker in.
            coordinator.reloadFromTranscript();
            assertThat(new Answers(coordinator, false).say(hello(next + saved)).answer()).isEqualTo("admitted");
            return describe(answer, fenced ? "fenced" : saved == 1 ? "saved" : "", lease);
        }

        /** The first hello of the worker, and its lease. */
        private Answers historyAt(InProcessDelegationCoordinator coordinator) {
            first = hello(1);
            Answers worker = new Answers(coordinator, false).say(first);
            if (!one.lease.equals("none")) {
                coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
                worker.say(DelegateRequest.newBuilder().setFrameId(UUID.randomUUID().toString()).setTaskId(TASK)
                        .setSeq(1).setSentAt(first.getSentAt())
                        .setAccept(ai.protomolt.proto.delegation.v1.TaskAccept.newBuilder().setAttempt(1)).build());
            }
            return worker;
        }

        private String usedFrameId() {
            return store.stored().getEntriesList().getFirst().getWorkerFrame().getFrameId();
        }

        private long storedHellos() {
            return store.entries().filter(entry -> entry.getWorkerId().equals(WORKER))
                    .filter(entry -> entry.getWorkerFrame().hasHello()).count();
        }

        private boolean leaseHasEnded(boolean expected) throws InterruptedException {
            long deadline = System.nanoTime() + (expected ? PATIENCE : Duration.ofMillis(100)).toNanos();
            boolean ended;
            while (!(ended = store.entries().anyMatch(entry -> entry.getCoordinatorFrame().hasExpired()))
                    && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            return ended;
        }

        private InProcessDelegationCoordinator coordinator(String name, boolean timers) {
            return new InProcessDelegationCoordinator(hello -> switch (policy) {
                case "refuses" -> AdmissionPolicy.Decision.reject("not allowed");
                case "reason too long" -> AdmissionPolicy.Decision.reject("x".repeat(3_000));
                case "fails" -> throw new NumberFormatException("the limit of the policy is empty");
                default -> AdmissionPolicy.Decision.admit();
            }, CandidateReviewer.manual(), clock, store.view(name), timers);
        }

        private DelegateRequest hello(long number) {
            return DelegateRequest.newBuilder().setFrameId(UUID.randomUUID().toString()).setSeq(number)
                    .setSentAt(Timestamp.newBuilder().setSeconds(clock.instant().getEpochSecond()))
                    .setHello(hello(WORKER).toBuilder().setModelVersion("hello " + number)).build();
        }
    }

    /** One stream of the worker, with what it received. */
    private static final class Answers implements StreamObserver<DelegateResponse> {
        private final List<DelegateResponse> received = new CopyOnWriteArrayList<>();
        private final StreamObserver<DelegateRequest> requests;
        private volatile Throwable error;

        private Answers(InProcessDelegationCoordinator coordinator, boolean alone) {
            requests = alone ? coordinator.delegateIfNoConnectedSession(this) : coordinator.delegate(this);
        }

        private Answers say(DelegateRequest frame) {
            requests.onNext(frame);
            return this;
        }

        private String answer() {
            return error != null ? Status.fromThrowable(error).getCode().name()
                    : received.getFirst().getAdmission().getAdmitted() ? "admitted" : "refused";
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
