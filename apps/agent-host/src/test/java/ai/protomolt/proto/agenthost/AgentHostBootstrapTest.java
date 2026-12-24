package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static ai.protomolt.proto.agenthost.DelegationDesk.cancel;
import static ai.protomolt.proto.agenthost.DelegationDesk.offer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The objective of a coordinator host has been worked on once the coordinator has one of its offers. */
@Timeout(120)
class AgentHostBootstrapTest {

    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String OTHER = "22222222-2222-4222-8222-222222222222";
    private static final String OBJECTIVE = "Delegate the work and review it";
    private static final AgentTurn.Command REFUSED = RefusedOffer.CHECK_NAMED_TWICE.of(TASK, FIRST);

    @TempDir
    private Path temporary;
    private DelegationDesk desk;
    private SavedHost lead;

    @BeforeEach
    void start() throws Exception {
        desk = new DelegationDesk();
        desk.register(FIRST);
        lead = new SavedHost(temporary, AgentRole.COORDINATOR);
    }

    @AfterEach
    void stop() throws Exception {
        lead.close();
        desk.close();
    }

    @ParameterizedTest
    @EnumSource(RefusedOffer.class)
    void theModelCorrectsARefusedOfferAtOnce(RefusedOffer refused) {
        lead.start(desk.endpoint());
        lead.model.answer = List.of(refused.of(TASK, FIRST));
        lead.model.otherwise = List.of(offer(TASK, FIRST));

        lead.bootstrap(OBJECTIVE);
        assertThat(desk.frames(TASK, "offer")).hasSize(1);
        assertThat(lead.model.packets).hasSize(2).allSatisfy(packet ->
                assertThat(packet.path("objective").asText()).isEqualTo(OBJECTIVE));
        assertThat(codes()).containsExactly("invalid-input");
        assertThat(lead.time.slept).isEmpty();
        assertDoneFor(2);
    }

    /** The program ends with status 3 then, as after a batch without a usable answer. */
    @Test
    void aMistakeThatStaysEndsTheHostWithTheReasonOnEveryStart() {
        lead.maxBatchFailures = 3;
        lead.model.otherwise = List.of(REFUSED);
        int before = 0;
        for (int start = 1; start <= 2; start++) {
            lead.start(desk.endpoint());
            HostReports.during(reported -> {
                lead.bootstrap(OBJECTIVE);
                assertThat(reported.get().lines()).last().asString().contains("giving up", "3",
                        "delegation-offer for task " + TASK, "invalid-input", "operator action needed");
            });
            assertThat(lead.gaveUp()).isTrue();
            // The first answer of all is the only one before which the model knew of no mistake.
            assertThat(lead.model.prompts).hasSize(before + (start == 1 ? 4 : 3));
            assertThat(lead.model.told()).hasSize(3 * start);
            before = lead.model.prompts.size();
        }
        assertThat(lead.time.slept).containsExactly(Duration.ofMinutes(1), Duration.ofMinutes(2),
                Duration.ofMinutes(1), Duration.ofMinutes(2));
        assertThat(desk.frames(TASK, "offer")).isEmpty();
    }

    /** The prompt says that the objective needs an offer, so this is a mistake like any other. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anAnswerWithoutAnOfferEndsTheHostTheSameWay(boolean readable) {
        lead.maxBatchFailures = 3;
        lead.start(desk.endpoint());
        lead.model.answer = List.of(REFUSED);
        lead.model.meanwhile = () -> lead.model.meanwhile = () ->
                lead.model.unreadable = readable ? 0 : Integer.MAX_VALUE;
        HostReports.during(reported -> {
            lead.bootstrap(OBJECTIVE);
            assertThat(reported.get().lines()).last().asString().contains("giving up", "3 failed turns",
                    readable ? "must offer at least one task" : "agent response",
                    "delegation-offer for task " + TASK, "invalid-input", "operator action needed");
        });
        assertThat(lead.gaveUp()).isTrue();
        // Every such answer is asked for once more in the same turn.
        assertThat(lead.model.prompts).hasSize(1 + 3 * 2).allSatisfy(prompt -> assertThat(prompt)
                .contains("needs at least one delegation-offer").doesNotContain("host-ack is enough"));
        assertThat(lead.time.slept).containsExactly(Duration.ofMinutes(1), Duration.ofMinutes(2));
        assertThat(lead.state().undelivered()).hasSize(1);
    }

    /** The coordinator has a task then, whose worker would wait for a host that has stopped. */
    @Test
    void anOfferThatGoesThroughAtTheLimitKeepsTheHostRunning() {
        lead.maxBatchFailures = 2;
        lead.start(desk.endpoint());
        lead.model.answer = List.of(REFUSED);
        lead.model.otherwise = List.of(REFUSED);
        lead.time.meanwhile = () -> lead.model.otherwise = List.of(REFUSED, offer(OTHER, FIRST));
        lead.bootstrap(OBJECTIVE);
        assertThat(lead.model.prompts).hasSize(3);
        assertThat(lead.gaveUp()).isFalse();
        assertThat(lead.state().bootstrapped()).isTrue();
        assertThat(desk.frames(OTHER, "offer")).hasSize(1);

        lead.model.otherwise = List.of(offer(TASK, FIRST));
        lead.pollUntilIdle();
        assertThat(desk.frames(TASK, "offer")).hasSize(1);
        assertThat(lead.gaveUp()).isFalse();
    }

    /** The answer rests on the events that the host had read before it got an objective. */
    @Test
    void aCoordinatorWithoutTheTranscriptCannotEndTheAnswer() throws Exception {
        desk.lease(OTHER, FIRST);
        try (LossyLink link = new LossyLink(desk.endpoint()); DelegationDesk second = new DelegationDesk()) {
            lead.read(desk).start(link.endpoint());
            lead.model.answer = List.of(cancel(OTHER, "stop"), offer(TASK, FIRST));
            link.lose("delegation-cancel", 503, 1);
            assertThatThrownBy(() -> lead.bootstrap(OBJECTIVE)).isInstanceOf(AgentHostException.class);

            second.register(FIRST);
            second.lease(TASK, FIRST);
            assertThat(second.end()).isEqualTo(desk.end());
            lead.start(second.endpoint());
            assertThatThrownBy(() -> lead.bootstrap(OBJECTIVE))
                    .hasMessageContaining("--reset-on-transcript-loss");
            assertThat(lead.state().undelivered()).isEmpty();
        }
        lead.start(desk.endpoint());
        lead.bootstrap(OBJECTIVE);
        assertThat(desk.frames(OTHER, "cancellation")).hasSize(1);
        assertThat(desk.frames(TASK, "offer")).hasSize(1);
        assertDoneFor(1);
    }

    /** The coordinator would make a new id, and so a second task, each time that it gets the offer. */
    @Test
    void anOfferWithoutATaskIsNotMadeAgainEither() throws Exception {
        AgentTurn.Command offer = offer(TASK, FIRST);
        offer.arguments().remove("taskId");
        try (LossyLink link = new LossyLink(desk.endpoint())) {
            lead.start(link.endpoint());
            lead.model.answer = List.of(offer);
            link.loseAnswer("delegation-offer");
            assertThatThrownBy(() -> lead.bootstrap(OBJECTIVE)).isInstanceOf(AgentHostException.class);
            assertThat(desk.offered()).isEqualTo(1);
        }
        lead.start(desk.endpoint());
        lead.bootstrap(OBJECTIVE);
        lead.pollUntilIdle();
        assertThat(codes()).containsExactly("task-moved-on");
        assertThat(desk.offered()).isEqualTo(1);
        assertDoneFor(2);
    }

    @Test
    void aStopDuringThePauseKeepsTheObjectiveAndTheNotice() {
        lead.start(desk.endpoint());
        lead.model.otherwise = List.of(REFUSED);
        lead.time.meanwhile = () -> {
            throw new IllegalStateException("the program is stopped");
        };
        assertThatThrownBy(() -> lead.bootstrap(OBJECTIVE)).hasMessage("the program is stopped");

        lead.start(desk.endpoint());
        lead.model.otherwise = List.of(offer(TASK, FIRST));
        lead.bootstrap(OBJECTIVE);
        assertThat(lead.model.packets).last().satisfies(packet -> {
            assertThat(packet.path("objective").asText()).isEqualTo(OBJECTIVE);
            assertThat(packet.path("undeliveredCommands")).hasSize(1);
        });
        assertThat(desk.frames(TASK, "offer")).hasSize(1);
        assertDoneFor(3);
    }

    /** A host of an earlier version stands still with such a state file. */
    @Test
    void anAnswerThatWasSavedBeforeIsCorrectedToo() {
        lead.withBootstrap(REFUSED).start(desk.endpoint());
        lead.model.otherwise = List.of(offer(TASK, FIRST));
        lead.bootstrap(OBJECTIVE);
        assertThat(desk.frames(TASK, "offer")).hasSize(1);
        assertThat(codes()).containsExactly("invalid-input");
        assertDoneFor(1);
    }

    /** The host stopped before it noted that its offer had gone through. */
    @Test
    void anOfferWhoseAnswerWasLostIsNotMadeAgain() {
        desk.run(offer(TASK, FIRST));
        lead.withBootstrap(offer(TASK, FIRST)).start(desk.endpoint());
        lead.bootstrap(OBJECTIVE);
        assertThat(lead.state().bootstrapped()).isTrue();
        assertThat(lead.model.prompts).isEmpty();

        lead.pollUntilIdle();
        assertThat(codes()).containsExactly("task-moved-on");
        assertThat(desk.frames(TASK, "offer")).hasSize(1);
        assertDoneFor(1);
    }

    /** The objective would offer the other task a second time. */
    @Test
    void oneOfferIsEnoughAndTheModelIsToldOfTheOtherAlone() {
        lead.start(desk.endpoint());
        lead.model.answer = List.of(REFUSED, offer(OTHER, FIRST));
        lead.bootstrap(OBJECTIVE);
        assertThat(lead.state().bootstrapped()).isTrue();
        assertThat(lead.model.prompts).hasSize(1);

        lead.model.answer = List.of(offer(TASK, FIRST));
        lead.pollUntilIdle();
        assertThat(lead.model.packets).last().satisfies(packet ->
                assertThat(packet.has("objective")).isFalse());
        assertThat(codes()).containsExactly("invalid-input");
        assertThat(desk.frames(TASK, "offer")).hasSize(1);
        assertThat(desk.frames(OTHER, "offer")).hasSize(1);
        assertDoneFor(2);
    }

    private List<String> codes() {
        return lead.model.told().stream().map((JsonNode told) -> told.path("code").asText()).toList();
    }

    /** The objective is not worked on again, neither now nor after a start. */
    private void assertDoneFor(int prompts) {
        lead.pollUntilIdle();
        lead.start(desk.endpoint());
        lead.bootstrap(OBJECTIVE);
        lead.pollUntilIdle();
        assertThat(lead.state().bootstrapped()).isTrue();
        assertThat(lead.state().undelivered()).isEmpty();
        assertThat(lead.model.prompts).hasSize(prompts);
    }
}
