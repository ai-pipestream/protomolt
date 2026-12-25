package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationWorkerStateTest.Event;
import ai.protomolt.proto.delegation.DelegationWorkerStateTest.Script;
import ai.protomolt.proto.delegation.DelegationWorkerStateTest.State;
import ai.protomolt.proto.delegation.WorkerNetwork.Transport;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.ref.WeakReference;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static ai.protomolt.proto.delegation.DelegationWorkerStateTest.awaitTrue;
import static org.assertj.core.api.Assertions.assertThat;

/** Which frames the worker client keeps, and what it does when it cannot send one or has too many. */
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
class DelegationWorkerKeptFramesTest {

    /** Somebody has to be able to see why a task never got its result, and the next offer has to get in. */
    @ParameterizedTest
    @EnumSource
    void aResultThatIsDroppedIsInTheLog(Transport transport) throws Exception {
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class);
             Script script = new Script(transport)) {
            script.reach(State.ADMITTED);
            script.happens(Event.RESULT);
            script.step("fails");
            script.step("fails");

            assertThat(log.messages).singleElement().asString()
                    .startsWith("2 frame(s) about task " + TASK + " are not sent again")
                    .endsWith(": ACCEPT, COMPLETION");
        }
    }

    /**
     * The connection ends after the result was recorded, before the client hears of its review. A
     * revision request says that it was recorded, but nothing about the frames of another task that went
     * out before it on this stream: the coordinator may not have read those.
     */
    @ParameterizedTest
    @EnumSource
    void aResultThatHasToBeRevisedIsNotSentAgain(Transport transport) throws Exception {
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class);
             Script script = new Script(transport)) {
            script.acceptsAAndB();
            script.step("A", "reports");
            script.step("B", "ends");
            script.step("is", "lost");
            assertThat(script.lastSent()).isEqualTo("A1 A2 B1 B2");

            script.say(script.response(uuid("B")).setRevisionRequested(
                    RevisionRequested.newBuilder().setAttempt(1).setRevision(1).setFeedback("once more")));
            script.step("is", "lost");
            assertThat(script.lastSent()).isEqualTo("A1 A2");

            script.step("is", "lost", "for", "an", "hour");
            assertThat(log.messages).as("the revision is lost, and the first result does not hide that").hasSize(2)
                    .anyMatch(line -> line.startsWith("attempt 1 of task " + uuid("B") + " is given up"))
                    .anyMatch(line -> line.startsWith("attempt 1 of task " + uuid("A") + " is given up"));
        }
    }

    /**
     * The client knows which frame it could not send, and what else went over the stream may never
     * have been read. So only that frame is to blame: it comes last, and then not at all.
     */
    @ParameterizedTest
    @EnumSource
    void aFrameThatCannotBeSentCostsNoOtherOne(Transport transport) throws Exception {
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class);
             Script script = new Script(transport)) {
            script.acceptsAAndB();
            script.step("B", "reports");
            script.network.unsendable = DelegateRequest::hasCompletion;
            script.tasks.finish(uuid("A"), 1, null);
            awaitTrue(() -> !script.worker.streamOpen());

            script.start();
            script.say(script.admission(true));
            assertThat(script.worker.streamOpen()).isFalse();
            assertThat(script.lastSent()).as("the task of the bad frame is the last one").isEqualTo("B1 B2 A1");
            script.start();
            script.say(script.admission(true));

            assertThat(script.worker.streamOpen()).isTrue();
            assertThat(script.lastSent()).isEqualTo("B1 B2 A1");
            assertThat(log.messages).filteredOn(line -> line.startsWith("the COMPLETION frame about task "
                    + uuid("A") + " is not sent again")).hasSize(1);
            script.step("is", "lost", "for", "an", "hour");
            assertThat(script.isOver("A")).as("the attempt ends with its lease").isTrue();
        }
    }

    /**
     * The coordinator wants every number of a task's messages. So the later ones move up when one is
     * dropped that was never sent, and the earlier one, which may not have arrived, keeps its number.
     * If the dropped one was sent before, it may be recorded, and then its number is taken. The frames
     * of another task keep their numbers in any case, also the higher ones.
     */
    @ParameterizedTest
    @CsvSource({"DIRECT, false", "ASYNCHRONOUS, false", "DIRECT, true", "ASYNCHRONOUS, true"})
    void aMessageThatCannotBeSentLeavesNoGap(Transport transport, boolean sentBefore) throws Exception {
        try (Script script = new Script(transport)) {
            script.acceptsAAndB();
            script.step("B", "reports");
            script.step("B", "reports");
            script.step("A", "says");
            List<String> bad = new CopyOnWriteArrayList<>();
            Runnable others = () -> {
                for (int i = 0; i < 2; i++) {
                    script.worker.sendMessage(uuid("A"), TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "note", "", List.of());
                }
            };
            if (sentBefore) {
                script.step("A", "says");
                bad.add(script.handedOver().toList().getLast().getFrameId());
                script.step("A", "says");
                script.step("A", "says");
            }
            script.network.unsendable = frame -> {
                if (bad.isEmpty() && frame.hasTaskMessage()) {
                    bad.add(frame.getFrameId());
                    others.run(); // Two more, before the client knows that this one fails.
                }
                return bad.contains(frame.getFrameId());
            };
            if (sentBefore) {
                script.step("is", "lost"); // It fails for the first time when it is sent again.
            } else {
                script.worker.sendMessage(uuid("A"), TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "bad", "", List.of());
                awaitTrue(() -> !script.worker.streamOpen());
            }
            for (int failures = 1; failures <= 2; failures++) {
                assertThat(script.worker.streamOpen()).isFalse();
                script.start();
                script.say(script.admission(true));
            }

            assertThat(script.worker.streamOpen()).isTrue();
            assertThat(script.lastSent()).isEqualTo("A1 B1 B2 B3 " + (sentBefore ? "a1 a3 a4" : "a1 a2 a3"));
            assertThat(script.network.connections.getLast().handedOver).noneMatch(
                    frame -> bad.contains(frame.getFrameId()));
            script.step("A", "says");
            assertThat(script.lastSent()).endsWith(sentBefore ? "a3 a4 a5" : "a2 a3 a4");
        }
    }

    /** The oldest frame has most likely arrived. If it was a result, the log has to say it. */
    @ParameterizedTest
    @CsvSource({"DIRECT, reports", "ASYNCHRONOUS, reports", "DIRECT, says", "ASYNCHRONOUS, says"})
    void aResultBeforeTooManyFramesIsInTheLog(Transport transport, String others) throws Exception {
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class);
             Script script = new Script(transport)) {
            script.acceptsAAndB();
            script.step("A", "ends");
            for (int i = 0; i < 1_010; i++) {
                script.step("B", others);
            }
            assertThat(log.messages).as("one line for each stream, and one for each result").hasSize(2)
                    .last().asString().contains("the COMPLETION frame about task " + uuid("A"));

            script.step("is", "lost");
            assertThat(script.lastSent()).doesNotContain("A");
            script.step("is", "lost", "for", "an", "hour");
            assertThat(script.isOver("A")).as("the attempt ends with its lease").isTrue();
        }
    }

    /** The coordinator refuses everything of an attempt behind a frame that is missing. */
    @ParameterizedTest
    @EnumSource
    void aReportBehindManyFramesIsSentAgainWithItsResult(Transport transport) throws Exception {
        try (Script script = new Script(transport)) {
            script.acceptsAAndB();
            for (int i = 0; i < 1_010; i++) {
                script.step("B", "says");
            }
            script.step("A", "reports");
            script.step("A", "ends");
            script.step("is", "lost");
            assertThat(script.lastSent()).endsWith(" A2 A3");
        }
    }

    /** Something between the two sides can refuse a stream on which nothing was sent yet. */
    @ParameterizedTest
    @EnumSource
    void anErrorBeforeTheFirstFrameIsAboutNobody(Transport transport) throws Exception {
        try (Script script = new Script(transport)) {
            script.start();
            script.say(script.admission(true));
            script.step("refuses");
            assertThat(script.state()).isEqualTo("admitted");
        }
    }

    /** A connection can last for months, and the text of a task can be long. */
    @Test
    void aStreamForgetsTheTasksThatAreOver() throws Exception {
        List<WeakReference<TaskOffer>> offers = new CopyOnWriteArrayList<>();
        WorkerRunner runner = new WorkerRunner() {
            @Override
            public WorkerHello hello() {
                return new ControlledTasks().hello();
            }

            @Override
            public CompletionCandidate run(WorkerTask task, WorkerEvents events) {
                offers.add(new WeakReference<>(task.offer()));
                return ControlledTasks.candidate(1);
            }
        };
        try (Script script = new Script(Transport.DIRECT, runner)) {
            script.start();
            script.say(script.admission(true));
            for (int i = 1; i <= 5; i++) {
                String task = "task" + i;
                int before = script.network.trace.size();
                script.say(script.offer(1).setTaskId(uuid(task)));
                awaitTrue(() -> script.network.trace.size() == before + 2); // The acceptance and the result.
                script.step("reviews", task);
                script.step("expires", task);
                script.step("reviews", task); // The connection has to survive that too.
            }
            awaitTrue(() -> {
                System.gc();
                return offers.subList(1, 4).stream().allMatch(offer -> offer.get() == null);
            });
        }
    }

    /** What has been sent long ago has arrived. The client would need more and more memory for it. */
    @ParameterizedTest
    @CsvSource({"DIRECT, false", "ASYNCHRONOUS, false", "DIRECT, true", "ASYNCHRONOUS, true"})
    void onlyTheLastThousandFramesAreSentAgain(Transport transport, boolean refusesAnEarlierOne) throws Exception {
        try (Script script = new Script(transport)) {
            script.reach(State.ADMITTED);
            for (int i = 0; i < 1_200; i++) {
                script.happens(Event.PROGRESS);
            }
            script.step(refusesAnEarlierOne ? new String[] {"refuses", "B5"} : new String[] {"is", "lost"});
            List<DelegateRequest> again = script.network.connections.getLast().handedOver;
            assertThat(again).hasSize(1_001);
            assertThat(again.get(1).getSeq()).isEqualTo(202);
            assertThat(again.getLast().getSeq()).isEqualTo(1_201);
        }
    }
}
