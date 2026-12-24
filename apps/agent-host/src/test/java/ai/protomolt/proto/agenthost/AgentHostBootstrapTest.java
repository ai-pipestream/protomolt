package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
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
