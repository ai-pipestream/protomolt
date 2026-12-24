package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.BlockedReport;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.FailureReport;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskReject;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the timer of a lease does for every state of its task that it can find in the stored
 * transcript. Another coordinator has the worker, and brings the task into that state.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CoordinatorLeaseTimerTableTest {

    /**
     * The first column is what makes the timer look at its task again: a reload while it waits for
     * the expiry, a reload while it pauses after its sixth refused save, or its second refused
     * save. The save is the one of the expiry or of the re-offer.
     *
     * <p>The task is what the transcript shows then. "renewed" is a lease with a later expiry, and
     * "next" a lease of the next attempt. The other names are phases, which belong to the lease of
     * the timer. "moved on" and "not after expiry" are lists of them, see {@link Row}.
     *
     * <p>"none" in the re-offer column stands for "no policy", "no checkpoint" and "last attempt".
     * The time is the clock of the timer: before the expiry, after it ("over"), or also after the
     * resume window ("closed"). "-" is a combination that is not run, because it
     * cannot happen, or not without a clock that is set back. A re-offer is refused before the expiry
     * when the clock of the other coordinator is ahead, so that it expired the lease early.
     */
    private static final String TABLE = """
            when           | task                                | re-offer | time   | timer                 | line
            reload         | OFFERED,LEASED                      | *        | before | waits                 |
            reload         | OFFERED                             | *        | over   | ends                  |
            reload         | OFFERED                             | *        | closed | ends                  |
            reload         | LEASED                              | possible | over   | expires, offers again |
            reload         | LEASED                              | none     | over   | expires               |
            reload         | LEASED                              | *        | closed | expires               |
            reload         | EXPIRED                             | possible | before | offers again          |
            reload         | EXPIRED                             | possible | over   | offers again          |
            reload         | EXPIRED                             | none     | before | ends                  |
            reload         | EXPIRED                             | none     | over   | ends                  |
            reload         | EXPIRED                             | *        | closed | ends                  |
            reload         | REJECTED,moved on                   | *        | *      | ends                  |

            expiry pause   | LEASED                              | *        | over   | waits                 |
            expiry pause   | LEASED                              | *        | closed | waits                 |
            expiry pause   | EXPIRED                             | possible | over   | waits                 |
            expiry pause   | EXPIRED                             | none     | over   | ends                  |
            expiry pause   | EXPIRED                             | *        | closed | ends                  |
            expiry pause   | moved on                            | *        | over   | ends                  |
            expiry pause   | moved on                            | *        | closed | ends                  |

            expiry save    | LEASED                              | possible | over   | expires, offers again | refused
            expiry save    | LEASED                              | none     | over   | expires               | refused
            expiry save    | LEASED                              | *        | closed | expires               | refused
            expiry save    | EXPIRED                             | possible | over   | offers again          | refused
            expiry save    | EXPIRED                             | none     | over   | ends                  |
            expiry save    | EXPIRED                             | *        | closed | ends                  |
            expiry save    | moved on                            | *        | over   | ends                  |
            expiry save    | moved on                            | *        | closed | ends                  |

            re-offer pause | EXPIRED                             | possible | before | waits                 |
            re-offer pause | EXPIRED                             | possible | over   | waits                 |
            re-offer pause | EXPIRED                             | possible | closed | ends                  | not possible
            re-offer pause | CANCELLED,next,next expired         | possible | before | ends                  |
            re-offer pause | CANCELLED,next,next expired         | possible | over   | ends                  |
            re-offer pause | CANCELLED,next,next expired         | possible | closed | ends                  |

            re-offer save  | EXPIRED                             | possible | before | offers again          | refused
            re-offer save  | EXPIRED                             | possible | over   | offers again          | refused
            re-offer save  | EXPIRED                             | possible | closed | ends                  | not possible
            re-offer save  | CANCELLED,next,next expired         | possible | before | ends                  |
            re-offer save  | CANCELLED,next,next expired         | possible | over   | ends                  |
            re-offer save  | CANCELLED,next,next expired         | possible | closed | ends                  |

            # The timer saves an expiry only after it, so this takes a clock that is set back in between.
            expiry pause   | *                                   | *        | before | -                     |
            expiry save    | *                                   | *        | before | -                     |
            # The timer of an open offer saves nothing, and an accepted offer is never open or rejected again.
            expiry pause   | OFFERED,REJECTED                    | *        | over   | -                     |
            expiry pause   | OFFERED,REJECTED                    | *        | closed | -                     |
            expiry save    | OFFERED,REJECTED                    | *        | over   | -                     |
            expiry save    | OFFERED,REJECTED                    | *        | closed | -                     |
            # An expired attempt can only be cancelled or followed by the next one.
            re-offer pause | not after expiry                    | *        | before | -                     |
            re-offer pause | not after expiry                    | *        | over   | -                     |
            re-offer pause | not after expiry                    | *        | closed | -                     |
            re-offer save  | not after expiry                    | *        | before | -                     |
            re-offer save  | not after expiry                    | *        | over   | -                     |
            re-offer save  | not after expiry                    | *        | closed | -                     |
            # Without a possible re-offer there is no save of one.
            re-offer pause | EXPIRED,CANCELLED,next,next expired | none     | before | -                     |
            re-offer pause | EXPIRED,CANCELLED,next,next expired | none     | over   | -                     |
            re-offer pause | EXPIRED,CANCELLED,next,next expired | none     | closed | -                     |
            re-offer save  | EXPIRED,CANCELLED,next,next expired | none     | before | -                     |
            re-offer save  | EXPIRED,CANCELLED,next,next expired | none     | over   | -                     |
            re-offer save  | EXPIRED,CANCELLED,next,next expired | none     | closed | -                     |
            """;

    private static final List<String> EVENTS =
            List.of("reload", "expiry pause", "expiry save", "re-offer pause", "re-offer save");
    private static final List<String> TASKS = Stream.concat(
            Arrays.stream(DelegationReducer.Phase.values()).map(Enum::name),
            Stream.of("renewed", "next", "next expired")).toList();
    private static final List<String> REOFFERS = List.of("possible", "no policy", "no checkpoint", "last attempt");
    private static final List<String> TIMES = List.of("before", "over", "closed");

    private record Case(String event, String task, String reoffer, String time) {
    }

    private record Row(String event, List<String> tasks, String reoffer, String time, String timer, String line) {
        private static Row of(String text) {
            String[] cells = Arrays.stream(text.split("\\|", -1)).map(String::strip).toArray(String[]::new);
            return new Row(cells[0], tasks(cells[1]), cells[2], cells[3], cells[4], cells[5]);
        }

        private static List<String> tasks(String cell) {
            return Arrays.stream(cell.split(",")).flatMap(name -> switch (name) {
                case "moved on" -> Stream.of("CANDIDATE", "BLOCKED", "FAILED", "CANCELLED", "ACCEPTED",
                        "renewed", "next", "next expired");
                case "not after expiry" -> Stream.of("OFFERED", "LEASED", "CANDIDATE", "REJECTED", "BLOCKED",
                        "FAILED", "ACCEPTED", "renewed");
                default -> Stream.of(name);
            }).toList();
        }

        private boolean covers(Case one) {
            return event.equals(one.event)
                    && (tasks.contains("*") || tasks.contains(one.task))
                    && (reoffer.equals("*") || reoffer.equals("none") != one.reoffer.equals("possible"))
                    && (time.equals("*") || time.equals(one.time));
        }

        private String expected() {
            return timer + (line.isEmpty() ? "" : " | " + line);
        }
    }

    /** Runs all combinations that can happen, several at a time, because they mostly wait. */
    @Test
    void theTimerDoesWhatTheTableSays() throws Exception {
        List<Row> rows = TABLE.lines().skip(1).filter(line -> !line.isBlank() && !line.startsWith("#"))
                .map(Row::of).toList();
        List<String> wrong = new ArrayList<>();
        List<Case> cases = new ArrayList<>();
        List<Future<String>> results = new ArrayList<>();
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings();
             var threads = Executors.newFixedThreadPool(12)) {
            for (Case one : combinations()) {
                List<Row> covering = rows.stream().filter(row -> row.covers(one)).toList();
                assertThat(covering).as("the rows for " + one).hasSize(1);
                if (!covering.getFirst().timer.equals("-")) {
                    cases.add(one);
                    Callable<String> run = () -> {
                        try {
                            return new Run(one, log).result();
                        } catch (Exception | AssertionError failure) {
                            return failure.toString();
                        }
                    };
                    results.add(threads.submit(run));
                }
            }
            for (int i = 0; i < cases.size(); i++) {
                Case one = cases.get(i);
                String expected = rows.stream().filter(row -> row.covers(one)).findFirst().orElseThrow().expected();
                String actual = results.get(i).get();
                if (!actual.equals(expected)) {
                    wrong.add(one + ": expected <" + expected + "> but was <" + actual + ">");
                }
            }
        }
        assertThat(cases).hasSize(328);
        assertThat(wrong).isEmpty();
    }

    private static List<Case> combinations() {
        List<Case> all = new ArrayList<>();
        for (String event : EVENTS) {
            for (String task : TASKS) {
                for (String reoffer : REOFFERS) {
                    TIMES.forEach(time -> all.add(new Case(event, task, reoffer, time)));
                }
            }
        }
        return all;
    }

    /** One combination, with its own store, clock and task. */
    private static final class Run extends CoordinatorLeaseFixture {
        private final Case one;
        private final CoordinatorWarnings log;
        private final String task;
        private final int attempt;
        private final AtomicInteger refusals = new AtomicInteger();
        private InProcessDelegationCoordinator other;
        private Worker worker;
        private long known;

        private Run(Case one, CoordinatorWarnings log) {
            this.one = one;
            this.log = log;
            this.task = uuid(one.toString());
            this.attempt = one.reoffer.equals("last attempt") ? 2 : 1;
        }

        private String result() throws Exception {
            // The clock of the other coordinator stands still, so its worker can always go on.
            try (var survivor = coordinator("survivor", CandidateReviewer.manual());
                 var writer = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                         CandidateReviewer.manual(), Clock.fixed(START, ZoneOffset.UTC),
                         store.view("other"), false)) {
                other = writer;
                new Worker(survivor, HEALTHY_WORKER, 1);
                other.reloadFromTranscript();
                worker = new Worker(other, WORKER, 1);
                startLease();
                survivor.reloadFromTranscript();
                Thread timer = theTimer();

                if (one.event.equals("reload")) {
                    changeTask();
                    survivor.reloadFromTranscript();
                } else {
                    refuseSaves(one.event.endsWith("save") ? 2 : 6);
                    if (one.time.equals("before")) {
                        expireElsewhere();
                    } else {
                        clock.advance(LONG_LEASE);
                    }
                    survivor.reloadFromTranscript(); // Wakes the timer.
                    if (one.event.endsWith("save")) {
                        awaitCount(refusals, 2);
                    } else {
                        awaitCount(refusals, 6);
                        // Waits for the lock, which the timer holds until its pause begins.
                        assertThat(survivor.isPublicationFenced()).isFalse();
                        store.beforeSave = (view, last) -> { };
                        changeTask();
                        survivor.reloadFromTranscript();
                    }
                }
                // The pause after the sixth refusal is 3.2 seconds, and the one after the second 0.2.
                boolean ended = timer.join(Duration.ofMillis(one.event.endsWith("save") ? 10_000 : 1500));
                return (ended ? work() : "waits") + lines();
            }
        }

        private void startLease() {
            TaskSpec spec = one.reoffer.equals("no policy") ? DelegationFixtures.spec("tests")
                    : reofferingToOthers();
            other.offer(WORKER, task, spec, LONG_LEASE);
            if (attempt == 2) {
                other.cancel(task, "the second attempt is the last one");
                other.offer(WORKER, task, spec, LONG_LEASE);
            }
            if (one.task.equals("OFFERED") || one.task.equals("REJECTED")) return;
            worker.accept(task, attempt);
            if (!one.reoffer.equals("no checkpoint")) {
                worker.send(task, attempt, DelegateRequest.newBuilder().setCheckpoint(Checkpoint.newBuilder()
                        .setAttempt(attempt).setCheckpointSeq(1).setResumeToken("resume-here")));
            }
        }

        /** The other coordinator writes before the first saves of the timer, and last changes the task. */
        private void refuseSaves(int count) {
            boolean reoffer = one.event.startsWith("re-offer");
            store.beforeSave = (view, last) -> {
                DelegateResponse saved = last.getCoordinatorFrame();
                if (!view.equals("survivor") || !(reoffer ? saved.hasOffer() : saved.hasExpired())) return;
                if (reoffer) {
                    other.reloadFromTranscript();
                }
                if (refusals.get() + 1 == count && one.event.endsWith("save")) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                    changeTask();
                } else {
                    message();
                }
                refusals.incrementAndGet();
            };
        }

        private void message() {
            other.sendMessage(WORKER, task, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE, "in between", "",
                    List.of());
        }

        /** Brings the task into the state of this combination, and the clock to its time. */
        private void changeTask() {
            switch (one.task) {
                case "OFFERED", "LEASED" -> message();
                case "REJECTED" -> send(DelegateRequest.newBuilder()
                        .setReject(TaskReject.newBuilder().setAttempt(attempt).setReason("busy")));
                case "BLOCKED" -> send(DelegateRequest.newBuilder()
                        .setBlocked(BlockedReport.newBuilder().setAttempt(attempt).setReason("no input")));
                case "FAILED" -> send(DelegateRequest.newBuilder()
                        .setFailed(FailureReport.newBuilder().setAttempt(attempt).setError("broken")));
                case "renewed" -> send(DelegateRequest.newBuilder()
                        .setHeartbeat(Heartbeat.newBuilder().setAttempt(attempt)));
                case "CANDIDATE" -> complete();
                case "ACCEPTED" -> {
                    complete();
                    other.review(task, attempt, 1, CandidateReviewer.ReviewDecision.accept("good"));
                }
                case "CANCELLED" -> other.cancel(task, "not needed");
                case "next", "next expired" -> {
                    if (!one.event.startsWith("re-offer")) {
                        other.cancel(task, "once more");
                    }
                    if (one.event.startsWith("re-offer") && one.time.equals("before")) {
                        worker = new Worker(other, WORKER, 2); // Its hello leads to the re-offer.
                    } else {
                        other.offer(WORKER, task, DelegationFixtures.spec("tests"), LONG_LEASE.multipliedBy(10));
                    }
                    worker.accept(task, attempt + 1);
                    if (one.task.equals("next expired")) {
                        worker.disconnect();
                        assertThat(other.expireLeases(START.plus(LONG_LEASE.multipliedBy(20)))).isEqualTo(1);
                    }
                }
                case "EXPIRED" -> {
                    if (one.event.startsWith("re-offer")) {
                        message();
                    } else {
                        expireElsewhere();
                    }
                }
                default -> throw new IllegalStateException(one.task);
            }
            known = store.entries().count();
            if (one.time.equals("over") && one.event.equals("reload")) {
                clock.advance(LONG_LEASE);
            } else if (one.time.equals("closed")) {
                // The resume window is one minute, and the saves are refused only after the expiry.
                clock.advance((one.event.equals("reload") ? LONG_LEASE : Duration.ZERO).plusMinutes(2));
            }
        }

        private void expireElsewhere() {
            worker.disconnect();
            assertThat(other.expireLeases(START.plus(LONG_LEASE.multipliedBy(2)))).isEqualTo(1);
        }

        private void send(DelegateRequest.Builder payload) {
            worker.send(task, attempt, payload);
        }

        private void complete() {
            send(DelegateRequest.newBuilder().setCompletion(CompletionCandidate.newBuilder()
                    .setAttempt(attempt).setRevision(1).setSummary("done")
                    .addCommits(DelegationFixtures.commit("done"))
                    .addArtifacts(DelegationFixtures.artifact("done"))
                    .addEvidence(DelegationFixtures.evidence("tests"))));
            // The manual reviewer leaves the verdict open, and that is saved on another thread.
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (store.entries().noneMatch(entry -> entry.getCoordinatorFrame().hasReviewDeferred())) {
                assertThat(System.nanoTime()).as("the review").isLessThan(deadline);
                LockSupport.parkNanos(1_000_000);
            }
        }

        /** What the survivor wrote after the change. */
        private String work() {
            List<String> work = store.entries().skip(known).filter(TranscriptEntry::hasCoordinatorFrame)
                    .map(TranscriptEntry::getCoordinatorFrame)
                    .flatMap(frame -> frame.hasExpired() ? Stream.of("expires")
                            : frame.hasOffer() ? Stream.of("offers again") : Stream.empty())
                    .toList();
            return work.isEmpty() ? "ends" : String.join(", ", work);
        }

        /** What was logged about the second refusal or the end of the timer. */
        private String lines() {
            List<String> lines = log.messages.stream().filter(message -> message.contains(task))
                    .filter(message -> one.event.endsWith("save") || !message.contains("looking at it again"))
                    .map(message -> message.contains("refused 2 time(s), looking at it again") ? "refused"
                            : message.contains("not possible now; the task stays expired until someone")
                            ? "not possible"
                            : message)
                    .toList();
            return lines.isEmpty() ? "" : " | " + String.join(", ", lines);
        }

        private Thread theTimer() throws InterruptedException {
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            Set<Thread> timers;
            while ((timers = clock.timers.stream().filter(Thread::isAlive).collect(Collectors.toSet())).isEmpty()) {
                assertThat(System.nanoTime()).as("the timer").isLessThan(deadline);
                Thread.sleep(5);
            }
            assertThat(timers).hasSize(1);
            return timers.iterator().next();
        }
    }
}
