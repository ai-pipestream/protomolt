package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.BlockedReport;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.FailureReport;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest;
import ai.protomolt.proto.delegation.v1.ReviewFailureCode;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskReject;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the deadline timer of a review does for every state of its task that it can find in the
 * stored transcript. Two coordinators share the transcript: one runs the review ("own"), the other
 * has taken over the transcript while the review ran ("adopted"). The one without the timer brings
 * the task into its state.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CoordinatorReviewTimerTableTest {

    /**
     * The first column is what makes the timer look at its task: "deadline" is only the clock,
     * "takeover" is that this coordinator takes over what the other one wrote, "reload" is a
     * reload by the operator, "save" is its second refused save, and "pause" a reload while it
     * pauses after its sixth refused save.
     *
     * <p>The task is what the transcript shows then. "running" is the review of the timer. "failed
     * review", "deferred", "retried" and "next revision" also belong to a candidate, the last two with
     * a new review that has its own timer. The others are phases, and "changed" is any but "running".
     *
     * <p>The time is the clock of the timer: before the deadline, after it ("over"), or also after the
     * time that a save can take ("late").
     *
     * <p>"fails it" is a failure by the deadline. "interrupted" is one that the reload itself saves.
     * "-" cannot happen. The first row that fits counts, and each row has to fit somewhere.
     */
    private static final String TABLE = """
            when     | timer   | task     | time   | result      | line
            # The coordinator without the reviewer cannot defer its review.
            *        | own     | deferred | *      | -           |
            # Without a write of the other coordinator nothing but the clock has changed.
            deadline | *       | changed  | *      | -           |
            # A timer saves nothing before it is due.
            save     | *       | *        | before | -           |
            pause    | *       | *        | before | -           |
            save     | adopted | *        | over   | -           |
            pause    | adopted | *        | over   | -           |

            deadline | *       | running  | before | waits       |
            deadline | own     | running  | *      | fails it    |
            deadline | adopted | running  | over   | waits       |
            deadline | adopted | running  | late   | fails it    |

            takeover | *       | running  | before | waits       |
            takeover | own     | running  | *      | fails it    |
            takeover | adopted | running  | over   | waits       |
            takeover | adopted | running  | late   | fails it    |
            takeover | *       | changed  | *      | ends        |

            reload   | *       | running  | *      | interrupted |
            reload   | *       | changed  | *      | ends        |

            save     | *       | running  | *      | fails it    | refused
            save     | *       | changed  | *      | ends        |

            pause    | *       | running  | *      | interrupted |
            pause    | *       | changed  | *      | ends        |
            """;

    private static final List<String> EVENTS = List.of("deadline", "takeover", "reload", "save", "pause");
    private static final List<String> TIMERS = List.of("own", "adopted");
    private static final List<String> TASKS = Stream.concat(
            Stream.of("running", "failed review", "deferred", "retried", "next revision"),
            Arrays.stream(DelegationReducer.Phase.values()).map(Enum::name)
                    .filter(phase -> !phase.equals("CANDIDATE"))).toList();
    private static final List<String> TIMES = List.of("before", "over", "late");

    private record Case(String event, String timer, String task, String time) {
    }

    private record Row(String event, String timer, String task, String time, String result, String line) {
        private static Row of(String text) {
            String[] cells = Arrays.stream(text.split("\\|", -1)).map(String::strip).toArray(String[]::new);
            return new Row(cells[0], cells[1], cells[2], cells[3], cells[4], cells[5]);
        }

        private boolean covers(Case one) {
            return (event.equals("*") || event.equals(one.event))
                    && (timer.equals("*") || timer.equals(one.timer))
                    && (task.equals("*") || task.equals(one.task)
                            || task.equals("changed") && !one.task.equals("running"))
                    && (time.equals("*") || time.equals(one.time));
        }
    }

    /** Runs all combinations that can happen, many at a time, because they mostly wait. */
    @Test
    void theTimerDoesWhatTheTableSays() throws Exception {
        List<Row> rows = TABLE.lines().skip(1).filter(line -> !line.isBlank() && !line.startsWith("#"))
                .map(Row::of).toList();
        List<Row> unused = new ArrayList<>(rows);
        List<Case> cases = new ArrayList<>();
        List<Row> expected = new ArrayList<>();
        List<Future<String>> results = new ArrayList<>();
        List<String> wrong = new ArrayList<>();
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings();
             var threads = Executors.newFixedThreadPool(24)) {
            for (Case one : combinations()) {
                Row row = rows.stream().filter(each -> each.covers(one)).findFirst().orElseThrow(
                        () -> new AssertionError("no row for " + one));
                unused.remove(row);
                if (!row.result.equals("-")) {
                    cases.add(one);
                    expected.add(row);
                    Callable<String> run = () -> new Run(one, log).result();
                    results.add(threads.submit(run));
                }
            }
            for (int i = 0; i < cases.size(); i++) {
                Row row = expected.get(i);
                String wanted = row.result + (row.line.isEmpty() ? "" : " | " + row.line);
                String actual = get(results.get(i));
                if (!actual.equals(wanted)) {
                    wrong.add(cases.get(i) + ": expected <" + wanted + "> but was <" + actual + ">");
                }
            }
        }
        assertThat(unused).as("rows that fit nowhere").isEmpty();
        assertThat(wrong).isEmpty();
        assertThat(cases.size()).as("combinations that can happen").isEqualTo(230);
    }

    private static String get(Future<String> result) throws InterruptedException {
        try {
            return result.get();
        } catch (ExecutionException failure) {
            return failure.getCause().toString();
        }
    }

    private static List<Case> combinations() {
        List<Case> all = new ArrayList<>();
        for (String event : EVENTS) {
            for (String timer : TIMERS) {
                for (String task : TASKS) {
                    TIMES.forEach(time -> all.add(new Case(event, timer, task, time)));
                }
            }
        }
        return all;
    }

    /** One combination, with its own store, clocks and tasks. */
    private static final class Run extends CoordinatorReviewFixture {
        private static final Duration OTHER_LEASE = LEASE.multipliedBy(2);

        private final Case one;
        private final CoordinatorWarnings log;
        private final String task;
        private final String otherTask;
        private final AtomicInteger refusals = new AtomicInteger();
        private long known;

        private Run(Case one, CoordinatorWarnings log) {
            this.one = one;
            this.log = log;
            this.task = uuid("review " + one);
            this.otherTask = uuid("other task " + one);
            store.saveTimeout = SAVE_TIMEOUT;
        }

        private String result() throws Exception {
            try (var runner = new Coordinator("runner"); var adopter = new Coordinator("adopter")) {
                runner.worker = new Worker(runner.api, WORKER, 1);
                runner.offerAndAccept(task, LEASE);
                boolean takeover = one.event.equals("takeover");
                if (takeover) {
                    // Its expiry is refused after the other coordinator wrote, and that is a takeover.
                    runner.offerAndAccept(otherTask, OTHER_LEASE);
                }
                adopter.api.reloadFromTranscript();
                Thread ownTimer = runner.newTimer(takeover ? 2 : 1, () -> runner.complete(task, 1));
                Thread adoptedTimer = adopter.newTimer(takeover ? 2 : 1, () -> adopter.clock.advance(LEASE));

                boolean own = one.timer.equals("own");
                Coordinator subject = own ? runner : adopter;
                Coordinator actor = own ? adopter : runner;
                Thread timer = own ? ownTimer : adoptedTimer;
                switch (one.event) {
                    case "deadline" -> subject.clock.instant = time();
                    case "takeover" -> {
                        change(actor);
                        subject.clock.instant = time();
                        awaitEntry(entry -> entry.getCoordinatorFrame().getTaskId().equals(otherTask)
                                && entry.getCoordinatorFrame().hasExpired());
                    }
                    case "reload" -> {
                        change(actor);
                        subject.clock.instant = time();
                        subject.api.reloadFromTranscript();
                    }
                    case "save" -> {
                        refuseSaves(subject, actor, 2);
                        subject.clock.instant = time();
                        awaitCount(refusals, 2);
                    }
                    default -> {
                        refuseSaves(subject, actor, 7);
                        subject.clock.instant = time();
                        awaitCount(refusals, 6);
                        // Waits for the lock, which the timer holds until its pause begins.
                        assertThat(subject.api.isPublicationFenced()).isFalse();
                        store.beforeSave = (view, last) -> { };
                        change(actor);
                        subject.api.reloadFromTranscript();
                    }
                }
                // The pause after the sixth refusal is 3.2 seconds.
                boolean mayTakeLong = one.event.equals("save")
                        || one.event.equals("deadline") && !one.time.equals("before");
                boolean ended = timer.join(mayTakeLong && !(one.timer.equals("adopted") && one.time.equals("over"))
                        ? Duration.ofSeconds(15) : Duration.ofMillis(1500));
                return (ended ? work() : "waits") + lines();
            }
        }

        private java.time.Instant time() {
            return switch (one.time) {
                case "before" -> START.plus(OTHER_LEASE).plusMillis(500);
                case "over" -> START.plus(REVIEW_WINDOW).plusSeconds(1);
                default -> START.plus(REVIEW_WINDOW).plus(SAVE_TIMEOUT).plusSeconds(1);
            };
        }

        /** The other coordinator writes before each save of the timer, and last changes the task. */
        private void refuseSaves(Coordinator subject, Coordinator actor, int count) {
            store.beforeSave = (view, last) -> {
                if (!view.equals(subject.name) || !last.getCoordinatorFrame().hasReviewFailed()) return;
                if (refusals.get() + 1 == count) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                    change(actor);
                } else {
                    message(actor);
                }
                refusals.incrementAndGet();
            };
        }

        private void message(Coordinator actor) {
            actor.api.sendMessage(WORKER, task, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE, "in between", "",
                    List.of());
        }

        /** Brings the task into the state of this combination. */
        private void change(Coordinator actor) {
            switch (one.task) {
                case "running" -> message(actor);
                case "failed review" -> failReview(actor);
                case "deferred" -> {
                    actor.decisions.add(ReviewDecision::pending);
                    awaitEntry(entry -> entry.getCoordinatorFrame().hasReviewDeferred());
                }
                case "retried" -> {
                    failReview(actor);
                    var failed = awaitEntry(entry -> entry.getCoordinatorFrame().hasReviewFailed())
                            .getCoordinatorFrame().getReviewFailed().getIdentity();
                    actor.api.retryCandidateReview(RetryCandidateReviewRequest.newBuilder().setTaskId(task)
                            .setAttempt(1).setRevision(1).setExpectedInvocationId(failed.getInvocationId())
                            .setRetryId(UUID.randomUUID().toString()).build());
                }
                case "ACCEPTED" -> actor.api.review(task, 1, 1, ReviewDecision.accept("good"));
                case "LEASED" -> revise(actor);
                case "next revision" -> {
                    revise(actor);
                    connected(actor).complete(task, 2);
                }
                case "BLOCKED" -> {
                    revise(actor);
                    connected(actor).worker.send(task, 1, DelegateRequest.newBuilder()
                            .setBlocked(BlockedReport.newBuilder().setAttempt(1).setReason("no input")));
                }
                case "EXPIRED" -> {
                    revise(actor);
                    assertThat(actor.api.expireLeases(START.plus(LONG_LEASE))).isPositive();
                }
                case "FAILED" -> connected(actor).worker.send(task, 1, DelegateRequest.newBuilder()
                        .setFailed(FailureReport.newBuilder().setAttempt(1).setError("broken")));
                case "CANCELLED" -> actor.api.cancel(task, "not needed");
                case "OFFERED" -> offerAgain(actor);
                case "REJECTED" -> {
                    offerAgain(actor);
                    actor.worker.send(task, 2, DelegateRequest.newBuilder()
                            .setReject(TaskReject.newBuilder().setAttempt(2).setReason("busy")));
                }
                default -> throw new IllegalStateException(one.task);
            }
            known = store.entries().count();
        }

        /** The reviewer fails, or the coordinator without one reloads and interrupts the review. */
        private void failReview(Coordinator actor) {
            if (one.timer.equals("own")) {
                actor.api.reloadFromTranscript();
            } else {
                actor.decisions.add(() -> {
                    throw new IllegalStateException("the reviewer is broken");
                });
            }
            awaitEntry(entry -> entry.getCoordinatorFrame().hasReviewFailed());
        }

        private void revise(Coordinator actor) {
            actor.api.review(task, 1, 1, ReviewDecision.revise("once more", List.of()));
        }

        private void offerAgain(Coordinator actor) {
            actor.api.cancel(task, "once more");
            connected(actor).api.offer(WORKER, task, DelegationFixtures.spec("tests"), LONG_LEASE);
        }

        /** Connects the worker to the coordinator that adopted the review, if it is that one. */
        private Coordinator connected(Coordinator actor) {
            if (actor.worker == null) {
                actor.worker = new Worker(actor.api, WORKER, 2);
                actor.worker.sequences.put(task + " 1", 2L); // Accepted and completed.
            }
            return actor;
        }

        /** How the review of the timer has ended since the change. */
        private String work() {
            String invocation = awaitEntry(entry -> entry.getCoordinatorFrame().hasReviewStarted())
                    .getCoordinatorFrame().getReviewStarted().getIdentity().getInvocationId();
            List<String> work = store.entries().skip(known).map(TranscriptEntry::getCoordinatorFrame)
                    .filter(frame -> frame.hasReviewFailed()
                            && frame.getReviewFailed().getIdentity().getInvocationId().equals(invocation))
                    .map(frame -> frame.getReviewFailed().getCode())
                    .map(code -> code == ReviewFailureCode.REVIEW_FAILURE_CODE_DEADLINE ? "fails it"
                            : code == ReviewFailureCode.REVIEW_FAILURE_CODE_INTERRUPTED ? "interrupted"
                            : code.name())
                    .toList();
            return work.isEmpty() ? "ends" : String.join(", ", work);
        }

        /** What was logged about the second refusal. The first ones of six are not of interest. */
        private String lines() {
            List<String> lines = log.messages.stream().filter(message -> message.contains(task))
                    .filter(message -> !one.event.equals("pause") || !message.contains("looking at it again"))
                    .map(message -> message.contains("before the failed review of task")
                            && message.contains("refused 2 time(s), looking at it again") ? "refused" : message)
                    .toList();
            return lines.isEmpty() ? "" : " | " + String.join(", ", lines);
        }
    }
}
