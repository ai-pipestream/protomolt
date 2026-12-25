package ai.protomolt.proto.agenthost;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static ai.protomolt.proto.agenthost.DelegationDesk.cancel;
import static ai.protomolt.proto.agenthost.DelegationDesk.candidate;
import static ai.protomolt.proto.agenthost.DelegationDesk.message;
import static ai.protomolt.proto.agenthost.DelegationDesk.offer;
import static ai.protomolt.proto.agenthost.DelegationDesk.progress;
import static ai.protomolt.proto.agenthost.DelegationDesk.review;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A coordinator host whose last command was given up has nothing left that could wake it, because
 * no worker has anything to say. Its model is told in a turn without events.
 */
@Timeout(120)
class AgentHostNoticeTurnTest {

    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String NEXT = "22222222-2222-4222-8222-222222222222";
    private static final Duration MINUTE = Duration.ofMinutes(1);
    private static final Duration A_MOMENT = Duration.ofMillis(1);

    @TempDir
    private Path temporary;
    private DelegationDesk desk;
    private LossyLink link;
    private SavedHost lead;

    @BeforeEach
    void start() throws Exception {
        desk = new DelegationDesk();
        link = new LossyLink(desk.endpoint());
        desk.register(FIRST);
        lead = new SavedHost(temporary.resolve("lead"), AgentRole.COORDINATOR);
    }

    @AfterEach
    void stop() throws Exception {
        lead.close();
        link.close();
        desk.close();
    }

    @ParameterizedTest
    @EnumSource(RefusedOffer.class)
    void theModelCorrectsAFollowUpOfferThatWasRefused(RefusedOffer refused) {
        desk.lease(TASK, FIRST);
        desk.run(candidate(TASK, FIRST, 1, 1));
        lead.with(desk, review(TASK, 1, 1, "good"), refused.of(NEXT, FIRST)).start(desk.endpoint());

        lead.model.answer = List.of(offer(NEXT, FIRST));
        lead.pollUntilIdle();
        assertThat(lead.model.told()).singleElement().satisfies(told -> {
            assertThat(told.path("arguments")).isEqualTo(refused.of(NEXT, FIRST).arguments());
            assertThat(told.path("code").asText()).isEqualTo("invalid-input");
        });
        assertThat(desk.frames(TASK, "accepted")).hasSize(1);
        assertThat(desk.frames(NEXT, "offer")).hasSize(1);
        assertThat(lead.state().undelivered()).isEmpty();
        assertThat(lead.model.prompts).hasSize(1);
    }

    /** Without the notice the model goes on in the belief that the work was accepted. */
    @Test
    void theModelLearnsThatTheOnlyTaskWasCancelledWhileItJudgedTheWork() {
        lead.start(desk.endpoint());
        desk.lease(TASK, FIRST);
        lead.model.answer = List.of(guidance());
        lead.pollUntilIdle();
        desk.run(candidate(TASK, FIRST, 1, 1));
        lead.model.answer = List.of(review(TASK, 1, 1, "good"));
        lead.model.meanwhile = () -> desk.cancel(TASK);

        lead.pollUntilIdle();
        assertThat(lead.model.told()).singleElement().satisfies(told -> {
            assertThat(told.path("tool").asText()).isEqualTo("delegation-review");
            assertThat(told.path("code").asText()).isEqualTo("task-moved-on");
        });
        assertThat(lead.model.packets).last().satisfies(packet ->
                assertThat(packet.path("events").isEmpty()).isTrue());
    }

    @Test
    void theNoticeWaitsForTheNextStartAndIsNotGivenTwice() {
        lead.with(desk, RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST)).start(link.endpoint());
        assertThat(lead.poll()).isTrue();
        assertThat(lead.model.prompts).isEmpty();

        // The host stops after the model has answered and before the answer has gone through.
        lead.start(link.endpoint());
        lead.model.answer = List.of(offer(NEXT, FIRST));
        link.lose("delegation-offer", 503, 1);
        assertThatThrownBy(lead::pollUntilIdle).isInstanceOf(AgentHostException.class);
        assertThat(lead.model.told()).hasSize(1);
        lead.start(link.endpoint());
        lead.pollUntilIdle();
        assertThat(desk.frames(NEXT, "offer")).hasSize(1);
        assertThat(lead.model.prompts).hasSize(1);
        assertThat(lead.state().undelivered()).isEmpty();
    }

    /** The turn that could not be finished is not an answer. */
    @Test
    void theNoticeIsGivenAgainWhenTheHostStopsBeforeTheAnswer() {
        lead.with(desk, cancel(NEXT, "stop")).start(desk.endpoint());
        assertThat(lead.poll()).isTrue();
        lead.model.meanwhile = () -> {
            throw new IllegalStateException("the host is stopped");
        };
        assertThatThrownBy(lead::pollUntilIdle).hasMessage("the host is stopped");
        lead.start(desk.endpoint());
        lead.pollUntilIdle();
        assertThat(lead.model.told()).hasSize(2);
        assertThat(lead.model.prompts).hasSize(2);
    }

    /** The answer rests on what the model had read before, as one to an event does. */
    @Test
    void aCoordinatorWithoutTheTranscriptCannotEndTheAnswer() throws Exception {
        desk.lease(TASK, FIRST);
        lead.with(desk, RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST)).start(link.endpoint());
        lead.poll();
        lead.model.answer = List.of(cancel(TASK, "stop"));
        link.lose("delegation-cancel", 503, 1);
        assertThatThrownBy(lead::poll).isInstanceOf(AgentHostException.class);
        try (DelegationDesk second = new DelegationDesk()) {
            second.register(FIRST);
            second.lease(NEXT, FIRST);
            while (second.end() <= desk.end()) {
                second.run(progress(NEXT, FIRST, 1, "at work"));
            }
            lead.start(second.endpoint());
            assertThatThrownBy(lead::poll).hasMessageContaining("--reset-on-transcript-loss");
        }
        lead.start(desk.endpoint());
        lead.pollUntilIdle();
        assertThat(desk.frames(TASK, "cancellation")).hasSize(1);
        assertThat(lead.model.prompts).hasSize(1);
    }

    /** Otherwise the host would take the other transcript for its own from there on. */
    @Test
    void eventsOfAnotherTranscriptAreNotReadPastTheNotice() throws Exception {
        lead.read(desk).withNotice(cancel(TASK, "stop"), "task-moved-on", "no open attempt");
        try (DelegationDesk second = new DelegationDesk()) {
            second.register(FIRST);
            second.lease(NEXT, FIRST);
            assertThat(second.end()).isGreaterThan(desk.end());
            lead.start(second.endpoint());
            for (int time = 1; time <= 3; time++) {
                assertThatThrownBy(lead::poll).hasMessageContaining("--reset-on-transcript-loss")
                        .hasMessageContaining("delegation-cancel for task " + TASK);
                assertThat(lead.state().cursor()).isEqualTo(desk.end());
            }
        }
        assertThat(lead.model.prompts).isEmpty();
    }

    /** Otherwise the host could not tell the transcripts apart after a quiet time. */
    @Test
    void theFrameOfAnEventForOthersIsKept() {
        desk.lease(TASK, FIRST);
        lead.read(desk).start(desk.endpoint());
        desk.run(message(TASK, "coordinator", FIRST, "from another host"));
        assertThat(lead.poll()).isTrue();
        assertThat(lead.model.prompts).isEmpty();
        assertThat(lead.saved().cursor()).isEqualTo(desk.end());
        assertThat(lead.saved().cursorFrameId()).isEqualTo(desk.frameId(desk.end()));
    }

    /** The coordinator sends every worker an event when its attempt ends. */
    @Test
    void aWorkerIsToldWithItsNextEvent() throws Exception {
        try (SavedHost worker = new SavedHost(temporary.resolve("worker"), AgentRole.WORKER)) {
            desk.lease(TASK, FIRST);
            worker.with(desk, progress(TASK, FIRST, 1, "  ")).start(desk.endpoint());
            worker.once(null);
            assertThat(worker.state().undelivered()).hasSize(1);
            assertThat(worker.model.prompts).isEmpty();
            desk.cancel(TASK);
            worker.pollUntilIdle();
            assertThat(worker.model.told()).hasSize(1);
        }
    }

    @Test
    void aModelThatRepeatsTheMistakeIsToldLessAndLessOften() {
        refusedEachTime();
        assertThat(lead.poll()).isTrue();
        assertThat(lead.poll()).isTrue();
        assertThat(lead.model.prompts).hasSize(1);

        int turns = 1;
        for (int minutes : new int[] {1, 2, 4, 8}) {
            lead.time.pass(MINUTE.multipliedBy(minutes).minus(A_MOMENT));
            assertThat(lead.poll()).as("a turn before " + minutes + " minutes").isFalse();
            assertThat(lead.model.prompts).hasSize(turns);
            lead.time.pass(A_MOMENT);
            assertThat(lead.poll()).as("a turn after " + minutes + " minutes").isTrue();
            assertThat(lead.model.prompts).hasSize(++turns);
        }
        assertThat(lead.gaveUp()).isFalse();
        assertThat(lead.model.told()).hasSize(turns);
    }

    /** Only the notice waits for the pause. The work of the others does not. */
    @Test
    void aWorkerIsAnsweredDuringThePause() {
        desk.lease(TASK, FIRST);
        refusedEachTime();
        lead.poll();
        lead.poll();
        assertThat(lead.poll()).isFalse();

        desk.run(message(TASK, FIRST, "coordinator", "news"));
        lead.model.answer = List.of(offer(NEXT, FIRST));
        assertThat(lead.poll()).isTrue();
        assertThat(lead.model.packets).last().satisfies(packet -> {
            assertThat(packet.path("events")).hasSize(1);
            assertThat(packet.path("undeliveredCommands")).hasSize(1);
        });
        assertThat(desk.frames(NEXT, "offer")).hasSize(1);
        assertThat(lead.state().undelivered()).isEmpty();
        assertThat(lead.time.slept).isEmpty();
    }

    /**
     * What the coordinator does take comes back as an event, which must not look like progress. The
     * same holds for a turn whose answer cannot be read.
     */
    @ParameterizedTest
    @EnumSource(Repeated.class)
    void theHostStopsWithTheReasonWhenTheMistakeStays(Repeated mistake) {
        desk.lease(TASK, FIRST);
        lead.maxBatchFailures = 4;
        lead.time.each = Duration.ofMinutes(20);
        lead.with(desk, RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST)).start(desk.endpoint());
        if (mistake == Repeated.UNREADABLE) {
            lead.model.unreadable = Integer.MAX_VALUE;
        } else {
            lead.model.otherwise = List.of(message(TASK, "coordinator", FIRST, "go"),
                    RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST));
        }

        HostReports.during(reported -> {
            lead.run();
            assertThat(reported.get().lines()).last().asString()
                    .contains("giving up", "4", mistake.reason, "operator action needed");
        });
        assertThat(lead.gaveUp()).isTrue();
        // An answer that cannot be read is asked for once more in the same turn.
        assertThat(lead.model.prompts).hasSize(mistake == Repeated.UNREADABLE ? 8 : 4);
        assertThat(lead.state().undelivered()).hasSize(1);
    }

    private enum Repeated {
        REFUSED("delegation-offer for task " + NEXT),
        UNREADABLE("agent response");

        private final String reason;

        Repeated(String reason) {
            this.reason = reason;
        }
    }

    /** Otherwise the frames of other hosts would keep the count at one, and the turns would not end. */
    @Test
    void eventsForOthersDoNotStartTheCountAgain() {
        desk.lease(TASK, FIRST);
        lead.maxBatchFailures = 3;
        lead.time.each = Duration.ofMinutes(20);
        lead.with(desk, cancel(NEXT, "stop")).start(desk.endpoint());
        lead.model.unreadable = Integer.MAX_VALUE;
        lead.poll();
        for (int turn = 1; turn <= 3; turn++) {
            desk.run(message(TASK, "coordinator", FIRST, "from another host"));
            assertThat(lead.gaveUp()).isFalse();
            assertThat(lead.poll()).as("the event and the turn").isTrue();
            // An answer that cannot be read is asked for once more in the same turn.
            assertThat(lead.model.prompts).hasSize(2 * turn);
        }
        assertThat(lead.gaveUp()).isTrue();
    }

    /** A busy feed need not have a quiet moment, and each poll reads events that no turn is for. */
    @Test
    void theNoticeDoesNotWaitForAPollWithoutEvents() {
        desk.lease(TASK, FIRST);
        lead.read(desk).withNotice(cancel(NEXT, "stop"), "delegation-not-recorded", "unknown task");
        lead.start(desk.endpoint());
        desk.run(message(TASK, "coordinator", FIRST, "from another host"));
        assertThat(lead.poll()).isTrue();
        assertThat(lead.model.told()).hasSize(1);
        assertThat(lead.state().cursor()).isEqualTo(desk.end());
        assertThat(lead.state().undelivered()).isEmpty();
    }

    /** Tasks change while the model decides, and a busy host must not stop because that happens often. */
    @Test
    void aTurnForAnEventDoesNotCount() {
        desk.lease(TASK, FIRST);
        lead.maxBatchFailures = 2;
        refusedEachTime();
        lead.poll();
        for (int turn = 1; turn <= 4; turn++) {
            desk.run(message(TASK, FIRST, "coordinator", "news"));
            assertThat(lead.poll()).isTrue();
            assertThat(lead.model.told()).hasSize(turn);
        }
        assertThat(lead.gaveUp()).isFalse();
        assertThat(lead.poll()).as("the turn without an event, at once").isTrue();
        assertThat(lead.model.told()).hasSize(5);
        assertThat(lead.gaveUp()).isFalse();
    }

    @Test
    void anAnswerThatGoesThroughStartsTheCountAgain() {
        desk.lease(TASK, FIRST);
        lead.maxBatchFailures = 2;
        lead.time.each = Duration.ofMinutes(20);
        AgentTurn.Command refused = RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST);
        lead.with(desk, refused).start(desk.endpoint());
        lead.poll();
        for (int time = 1; time <= 3; time++) {
            pollUntilAnswered(refused);
            assertThat(lead.state().undelivered()).hasSize(1);
            pollUntilAnswered(guidance());
            assertThat(lead.state().undelivered()).isEmpty();
            desk.run(message(TASK, FIRST, "coordinator", "news"));
            pollUntilAnswered(refused);
            assertThat(lead.gaveUp()).isFalse();
        }
    }

    private void pollUntilAnswered(AgentTurn.Command answer) {
        lead.model.answer = List.of(answer);
        for (int polls = 1; !lead.model.answer.isEmpty(); polls++) {
            assertThat(polls).as("polls without a turn").isLessThan(10);
            lead.poll();
        }
    }

    private void refusedEachTime() {
        lead.with(desk, RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST)).start(desk.endpoint());
        lead.model.otherwise = List.of(RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST));
    }

    private static AgentTurn.Command guidance() {
        AgentTurn.Command guidance = message(TASK, "coordinator", FIRST, "go on");
        guidance.arguments().put("kind", "TASK_MESSAGE_KIND_GUIDANCE");
        return guidance;
    }
}
