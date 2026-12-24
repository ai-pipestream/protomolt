package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static ai.protomolt.proto.agenthost.DelegationDesk.accept;
import static ai.protomolt.proto.agenthost.DelegationDesk.cancel;
import static ai.protomolt.proto.agenthost.DelegationDesk.message;
import static ai.protomolt.proto.agenthost.DelegationDesk.offer;
import static ai.protomolt.proto.agenthost.DelegationDesk.progress;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Every kind of turn that a coordinator's model gets, with every kind of answer, and what the host does
 * then. The same table is in the documentation of the agent host.
 */
@Timeout(60)
class AgentHostTurnTableTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String NEXT = "22222222-2222-4222-8222-222222222222";
    private static final String OTHER = "33333333-3333-4333-8333-333333333333";
    private static final String OBJECTIVE = "Delegate the work and review it";
    private static final Duration A_MOMENT = Duration.ofMillis(1);
    private static final AgentTurn.Command MISTAKE = RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST);

    /** What the model gets a turn for. */
    private enum Turn { EVENT, NOTICE, OBJECTIVE }

    /** What happened before: nothing, a command was given up, or a turn to correct it has failed too. */
    private enum Before { NOTHING, REFUSAL, FAILED_TURN }

    private enum Answer {
        GOOD(offer(NEXT, FIRST)),
        /** The mistake that the model may have been told of already. */
        REFUSED(MISTAKE),
        /** A command that is refused for another reason and another task. */
        REFUSED_ANEW(cancel(OTHER, "stop")),
        PARTLY_REFUSED(offer(OTHER, FIRST), MISTAKE),
        ACK,
        UNREADABLE,
        NO_MODEL;

        private final List<AgentTurn.Command> commands;

        Answer(AgentTurn.Command... commands) {
            this.commands = List.of(commands);
        }
    }

    /** What the coordinator has at the cursor of the host. */
    private enum Transcript {
        /** No event: it is behind, or it has lost the transcript and is shorter. */
        SHORTER,
        /** The event of another transcript. */
        ANOTHER
    }

    @TempDir
    private Path temporary;
    private DelegationDesk desk;
    private SavedHost lead;

    @BeforeEach
    void start() throws Exception {
        desk = new DelegationDesk();
        desk.register(FIRST);
        desk.lease(TASK, FIRST);
        lead = new SavedHost(temporary, AgentRole.COORDINATOR);
        lead.read(desk);
    }

    @AfterEach
    void stop() throws Exception {
        lead.close();
        desk.close();
    }

    /**
     * One turn of the program that goes on until it is stopped.
     *
     * <p>{@code asked} is how often the model is asked in the turn: a second time when the host cannot use
     * the first answer. {@code waiting} is the number of commands that the model is still to be told of.
     */
    @ParameterizedTest(name = "{0} after {1}, {2}: {5}")
    @CsvSource(delimiter = '|', textBlock = """
            # turn    | before      | answer         | asked | waiting | then
            EVENT     | NOTHING     | GOOD           | 1     | 0       | goes on
            EVENT     | NOTHING     | REFUSED        | 1     | 1       | tells the model at once
            EVENT     | NOTHING     | PARTLY_REFUSED | 1     | 1       | tells the model at once
            EVENT     | NOTHING     | ACK            | 1     | 0       | goes on
            EVENT     | NOTHING     | UNREADABLE     | 2     | 0       | repeats the turn after minutes
            EVENT     | NOTHING     | NO_MODEL       | 2     | 0       | repeats the turn after seconds
            EVENT     | REFUSAL     | GOOD           | 1     | 0       | goes on
            EVENT     | REFUSAL     | REFUSED        | 1     | 1       | tells the model at once
            EVENT     | REFUSAL     | PARTLY_REFUSED | 1     | 1       | tells the model at once
            EVENT     | REFUSAL     | ACK            | 1     | 0       | goes on
            EVENT     | REFUSAL     | UNREADABLE     | 2     | 1       | repeats the turn after minutes
            EVENT     | REFUSAL     | NO_MODEL       | 2     | 1       | repeats the turn after seconds
            EVENT     | FAILED_TURN | GOOD           | 1     | 0       | goes on
            EVENT     | FAILED_TURN | REFUSED        | 1     | 1       | tells the model after 1 min
            EVENT     | FAILED_TURN | REFUSED_ANEW   | 1     | 1       | tells the model at once
            EVENT     | FAILED_TURN | ACK            | 1     | 0       | goes on
            EVENT     | FAILED_TURN | UNREADABLE     | 2     | 1       | repeats the turn after minutes
            EVENT     | FAILED_TURN | NO_MODEL       | 2     | 1       | repeats the turn after seconds
            NOTICE    | REFUSAL     | GOOD           | 1     | 0       | goes on
            NOTICE    | REFUSAL     | REFUSED        | 1     | 1       | tells the model after 1 min
            NOTICE    | REFUSAL     | REFUSED_ANEW   | 1     | 1       | tells the model after 1 min
            NOTICE    | REFUSAL     | PARTLY_REFUSED | 1     | 1       | tells the model after 1 min
            NOTICE    | REFUSAL     | ACK            | 1     | 0       | goes on
            NOTICE    | REFUSAL     | UNREADABLE     | 2     | 1       | tells the model after 1 min
            NOTICE    | REFUSAL     | NO_MODEL       | 2     | 1       | repeats the turn after seconds
            NOTICE    | FAILED_TURN | GOOD           | 1     | 0       | goes on
            NOTICE    | FAILED_TURN | REFUSED        | 1     | 1       | tells the model after 2 min
            NOTICE    | FAILED_TURN | ACK            | 1     | 0       | goes on
            NOTICE    | FAILED_TURN | UNREADABLE     | 2     | 1       | tells the model after 2 min
            NOTICE    | FAILED_TURN | NO_MODEL       | 2     | 1       | repeats the turn after seconds
            OBJECTIVE | NOTHING     | GOOD           | 1     | 0       | goes on
            OBJECTIVE | NOTHING     | REFUSED        | 1     | 1       | repeats the objective at once
            OBJECTIVE | NOTHING     | PARTLY_REFUSED | 1     | 1       | tells the model at once
            OBJECTIVE | NOTHING     | ACK            | 2     | 0       | repeats the objective after 1 min
            OBJECTIVE | NOTHING     | UNREADABLE     | 2     | 0       | repeats the objective after 1 min
            OBJECTIVE | NOTHING     | NO_MODEL       | 2     | 0       | ends with status 2
            OBJECTIVE | REFUSAL     | GOOD           | 1     | 0       | goes on
            OBJECTIVE | REFUSAL     | REFUSED        | 1     | 1       | repeats the objective after 1 min
            OBJECTIVE | REFUSAL     | PARTLY_REFUSED | 1     | 1       | tells the model at once
            OBJECTIVE | REFUSAL     | ACK            | 2     | 1       | repeats the objective after 1 min
            OBJECTIVE | REFUSAL     | UNREADABLE     | 2     | 1       | repeats the objective after 1 min
            OBJECTIVE | REFUSAL     | NO_MODEL       | 2     | 1       | ends with status 2
            OBJECTIVE | FAILED_TURN | GOOD           | 1     | 0       | goes on
            OBJECTIVE | FAILED_TURN | REFUSED        | 1     | 1       | repeats the objective after 2 min
            OBJECTIVE | FAILED_TURN | PARTLY_REFUSED | 1     | 1       | tells the model at once
            OBJECTIVE | FAILED_TURN | ACK            | 2     | 1       | repeats the objective after 2 min
            OBJECTIVE | FAILED_TURN | UNREADABLE     | 2     | 1       | repeats the objective after 2 min
            OBJECTIVE | FAILED_TURN | NO_MODEL       | 2     | 1       | ends with status 2
            """)
    void theHostThatGoesOn(Turn turn, Before before, Answer answer, int asked, int waiting, String then) {
        if (before != Before.NOTHING) {
            lead.withNotice(MISTAKE, "invalid-input", "spec.objective must not be blank");
        }
        lead.start(desk.endpoint());
        if (before == Before.FAILED_TURN && turn != Turn.OBJECTIVE) {
            lead.model.answer = List.of(MISTAKE);
            assertThat(lead.poll()).isTrue();
            assertThat(lead.model.prompts).hasSize(1);
        }
        if (turn == Turn.EVENT) {
            desk.run(message(TASK, FIRST, "coordinator", "news"));
        } else if (before == Before.FAILED_TURN && turn == Turn.NOTICE) {
            lead.time.pass(Duration.ofMinutes(1));
        }
        if (turn == Turn.OBJECTIVE && before == Before.FAILED_TURN) {
            lead.model.answer = List.of(MISTAKE);
            lead.time.meanwhile = () -> prepare(answer, asked);
        } else {
            prepare(answer, asked);
        }

        int earlier = before == Before.FAILED_TURN ? 1 : 0;
        String next = turn == Turn.OBJECTIVE ? workOnTheObjective(earlier) : pollOnce();
        assertThat(lead.model.prompts).as("how often the model was asked").hasSize(earlier + asked);
        assertThat(lead.model.packets).last().satisfies(packet -> {
            assertThat(packet.has("objective")).isEqualTo(turn == Turn.OBJECTIVE);
            assertThat(packet.path("events").isEmpty()).isEqualTo(turn != Turn.EVENT);
            assertThat(packet.path("undeliveredCommands")).hasSize(before == Before.NOTHING ? 0 : 1);
        });
        assertThat(lead.state().undelivered()).hasSize(waiting);
        assertThat(lead.saved()).isEqualTo(lead.state());
        assertThat(next).isEqualTo(then);
        assertThat(lead.gaveUp()).isFalse();
    }

    /** The program with {@code --once}, which does not try anything again. */
    @ParameterizedTest(name = "{0} after {1}, {2}: status {5}")
    @CsvSource(delimiter = '|', textBlock = """
            # turn    | before  | answer         | asked | waiting | status
            EVENT     | NOTHING | GOOD           | 1     | 0       | 0
            EVENT     | NOTHING | REFUSED        | 1     | 1       | 2
            EVENT     | NOTHING | PARTLY_REFUSED | 1     | 1       | 2
            EVENT     | NOTHING | ACK            | 1     | 0       | 0
            EVENT     | NOTHING | UNREADABLE     | 2     | 0       | 2
            EVENT     | NOTHING | NO_MODEL       | 2     | 0       | 2
            EVENT     | REFUSAL | GOOD           | 1     | 0       | 0
            EVENT     | REFUSAL | REFUSED        | 1     | 1       | 2
            EVENT     | REFUSAL | ACK            | 1     | 0       | 0
            EVENT     | REFUSAL | UNREADABLE     | 2     | 1       | 2
            EVENT     | REFUSAL | NO_MODEL       | 2     | 1       | 2
            NOTICE    | REFUSAL | GOOD           | 1     | 0       | 0
            NOTICE    | REFUSAL | REFUSED        | 1     | 1       | 2
            NOTICE    | REFUSAL | PARTLY_REFUSED | 1     | 1       | 2
            NOTICE    | REFUSAL | ACK            | 1     | 0       | 0
            NOTICE    | REFUSAL | UNREADABLE     | 2     | 1       | 2
            NOTICE    | REFUSAL | NO_MODEL       | 2     | 1       | 2
            OBJECTIVE | NOTHING | GOOD           | 1     | 0       | 0
            OBJECTIVE | NOTHING | REFUSED        | 1     | 1       | 2
            OBJECTIVE | NOTHING | ACK            | 2     | 0       | 2
            OBJECTIVE | NOTHING | UNREADABLE     | 2     | 0       | 2
            OBJECTIVE | NOTHING | NO_MODEL       | 2     | 0       | 2
            OBJECTIVE | REFUSAL | GOOD           | 1     | 0       | 0
            OBJECTIVE | REFUSAL | REFUSED        | 1     | 1       | 2
            OBJECTIVE | REFUSAL | ACK            | 2     | 1       | 2
            OBJECTIVE | REFUSAL | UNREADABLE     | 2     | 1       | 2
            OBJECTIVE | REFUSAL | NO_MODEL       | 2     | 1       | 2
            """)
    void theHostThatMakesOneAttempt(Turn turn, Before before, Answer answer, int asked, int waiting, int status) {
        // The limit does not matter here, and neither do the pauses.
        lead.maxBatchFailures = 1;
        if (before == Before.REFUSAL) {
            lead.withNotice(MISTAKE, "invalid-input", "spec.objective must not be blank");
        }
        lead.start(desk.endpoint());
        if (turn == Turn.EVENT) {
            desk.run(message(TASK, FIRST, "coordinator", "news"));
        }
        prepare(answer, asked);

        String objective = turn == Turn.OBJECTIVE ? OBJECTIVE : null;
        if (status == 0) {
            lead.once(objective);
        } else {
            assertThatThrownBy(() -> lead.once(objective)).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining(waiting > 0 && turn != Turn.EVENT && answer != Answer.NO_MODEL
                            ? "delegation-offer for task " + NEXT + " (invalid-input)" : "");
        }
        assertThat(lead.model.prompts).hasSize(asked);
        assertThat(lead.state().undelivered()).hasSize(waiting);
        assertThat(lead.saved()).isEqualTo(lead.state());
        assertThat(lead.time.slept).isEmpty();
        assertThat(lead.gaveUp()).isFalse();
    }

    /** It must not get an answer that rests on events which it does not have, and nothing is given up. */
    @ParameterizedTest(name = "{0} after {1}, once: {2}, {3}")
    @CsvSource(delimiter = '|', textBlock = """
            # turn    | before  | once  | transcript | waits
            EVENT     | NOTHING | false | SHORTER    | false
            EVENT     | NOTHING | true  | SHORTER    | false
            EVENT     | NOTHING | false | ANOTHER    | true
            EVENT     | NOTHING | true  | ANOTHER    | true
            EVENT     | REFUSAL | false | SHORTER    | true
            EVENT     | REFUSAL | true  | SHORTER    | true
            EVENT     | REFUSAL | false | ANOTHER    | true
            EVENT     | REFUSAL | true  | ANOTHER    | true
            NOTICE    | REFUSAL | false | SHORTER    | true
            NOTICE    | REFUSAL | true  | SHORTER    | true
            NOTICE    | REFUSAL | false | ANOTHER    | true
            NOTICE    | REFUSAL | true  | ANOTHER    | true
            OBJECTIVE | NOTHING | false | SHORTER    | true
            OBJECTIVE | NOTHING | true  | SHORTER    | true
            OBJECTIVE | NOTHING | false | ANOTHER    | true
            OBJECTIVE | NOTHING | true  | ANOTHER    | true
            OBJECTIVE | REFUSAL | false | SHORTER    | true
            OBJECTIVE | REFUSAL | true  | SHORTER    | true
            OBJECTIVE | REFUSAL | false | ANOTHER    | true
            OBJECTIVE | REFUSAL | true  | ANOTHER    | true
            """)
    void aCoordinatorWithoutTheTranscript(Turn turn, Before before, boolean once, Transcript transcript,
                                          boolean waits) throws Exception {
        if (before == Before.REFUSAL) {
            lead.withNotice(MISTAKE, "invalid-input", "spec.objective must not be blank");
        }
        AgentHostState saved = lead.saved();
        lead.model.otherwise = List.of(offer(NEXT, FIRST));
        try (DelegationDesk second = new DelegationDesk()) {
            second.register(FIRST);
            if (transcript == Transcript.ANOTHER) {
                second.lease(OTHER, FIRST);
                while (second.end() < saved.cursor()) {
                    second.run(progress(OTHER, FIRST, 1, "at work"));
                }
                if (turn == Turn.EVENT) {
                    second.run(message(OTHER, FIRST, "coordinator", "news of another life"));
                }
            }
            for (int start = 1; start <= 2; start++) {
                lead.start(second.endpoint());
                if (waits) {
                    assertThatThrownBy(() -> run(turn, once)).isExactlyInstanceOf(AgentHostException.class)
                            .hasMessageContaining("--reset-on-transcript-loss");
                } else {
                    run(turn, once);
                }
                assertThat(lead.saved().withProviderSession("")).isEqualTo(saved);
            }
            assertThat(lead.model.prompts).isEmpty();
            assertThat(second.frames(NEXT, "offer")).isEmpty();

            // The operator says that the loss is real.
            if (turn != Turn.EVENT || transcript == Transcript.ANOTHER) {
                lead.start(second.endpoint(), true);
                run(turn, once);
                assertThat(second.frames(NEXT, "offer")).hasSize(1);
                // That has to be said only once.
                second.run(accept(NEXT, FIRST, 1));
                do {
                    second.run(progress(NEXT, FIRST, 1, "at work"));
                } while (second.end() <= saved.cursor());
                lead.model.otherwise = List.of(guidance(NEXT));
                lead.start(second.endpoint());
                lead.pollUntilIdle();
                assertThat(lead.model.packets).last().satisfies(packet ->
                        assertThat(packet.path("events").isEmpty()).isFalse());
            }
        }
    }

    /** Such a file has the cursor, but not the frame there, and the model is still to be told. */
    @ParameterizedTest
    @EnumSource(Turn.class)
    void aFileOfAnOlderHost(Turn turn) throws Exception {
        lead.withNotice(MISTAKE, "invalid-input", "spec.objective must not be blank");
        ObjectNode file = (ObjectNode) MAPPER.readTree(lead.file.toFile());
        assertThat(file.remove("cursorFrameId").asText()).isEqualTo(desk.frameId(desk.end()));
        MAPPER.writeValue(lead.file.toFile(), file);
        if (turn == Turn.EVENT) {
            desk.run(message(TASK, FIRST, "coordinator", "news"));
        }
        lead.model.otherwise = List.of(offer(NEXT, FIRST));
        lead.start(desk.endpoint());
        run(turn, false);
        assertThat(lead.model.told()).hasSize(1);
        assertThat(desk.frames(NEXT, "offer")).hasSize(1);
        assertThat(lead.state().cursorFrameId()).isEqualTo(desk.frameId(lead.state().cursor()));
    }

    /** The first coordinator is back, and the work goes on where it stood. */
    @ParameterizedTest
    @EnumSource(Turn.class)
    void theTranscriptComesBack(Turn turn) throws Exception {
        lead.withNotice(MISTAKE, "invalid-input", "spec.objective must not be blank");
        lead.model.otherwise = List.of(offer(NEXT, FIRST));
        try (DelegationDesk second = new DelegationDesk()) {
            lead.start(second.endpoint());
            assertThatThrownBy(() -> run(turn, false)).hasMessageContaining("--reset-on-transcript-loss");
        }
        if (turn == Turn.EVENT) {
            desk.run(message(TASK, FIRST, "coordinator", "news"));
        }
        lead.start(desk.endpoint());
        run(turn, false);
        assertThat(lead.model.told()).hasSize(1);
        assertThat(lead.state().undelivered()).isEmpty();
        assertThat(desk.frames(NEXT, "offer")).hasSize(1);
    }

    private static AgentTurn.Command guidance(String task) {
        AgentTurn.Command guidance = message(task, "coordinator", FIRST, "go on");
        guidance.arguments().put("kind", "TASK_MESSAGE_KIND_GUIDANCE");
        return guidance;
    }

    private void run(Turn turn, boolean once) {
        String objective = turn == Turn.OBJECTIVE ? OBJECTIVE : null;
        if (once) {
            lead.once(objective);
        } else if (objective != null) {
            lead.bootstrap(objective);
        } else {
            lead.poll();
        }
    }

    /** The next answers of the model. It answers nothing after the turn that is looked at. */
    private void prepare(Answer answer, int asked) {
        lead.model.otherwise = answer.commands;
        lead.model.unreadable = answer == Answer.UNREADABLE ? asked : 0;
        lead.model.broken = answer == Answer.NO_MODEL ? asked : 0;
        lead.model.patience = lead.model.prompts.size() + asked;
        lead.time.meanwhile = () -> {
            throw new AskedModel.Stopped();
        };
    }

    private String workOnTheObjective(int pauses) {
        try {
            lead.bootstrap(OBJECTIVE);
        } catch (AskedModel.Stopped stopped) {
            assertThat(lead.state().bootstrapped()).isFalse();
            return "repeats the objective " + (lead.time.slept.size() == pauses ? "at once"
                    : "after " + lead.time.slept.getLast().toMinutes() + " min");
        } catch (AgentHostException failed) {
            assertThat(lead.state().bootstrapped()).isFalse();
            return "ends with status 2";
        }
        assertThat(lead.state().bootstrapped()).isTrue();
        assertThat(lead.time.slept).hasSize(pauses);
        return whatPollsLeadTo();
    }

    private String pollOnce() {
        try {
            assertThat(lead.poll()).isTrue();
        } catch (ModelReplyException rejected) {
            return "repeats the turn after minutes";
        } catch (AgentHostException failed) {
            return "repeats the turn after seconds";
        }
        return whatPollsLeadTo();
    }

    private String whatPollsLeadTo() {
        if (isAskedInAPoll()) {
            return "tells the model at once";
        }
        Duration turn = lead.time.passed();
        for (int minutes : new int[] {1, 1, 2}) {
            lead.time.pass(Duration.ofMinutes(minutes).minus(A_MOMENT));
            assertThat(isAskedInAPoll()).as("a turn between two full minutes").isFalse();
            lead.time.pass(A_MOMENT);
            if (isAskedInAPoll()) {
                return "tells the model after " + lead.time.passed().minus(turn).toMinutes() + " min";
            }
        }
        return "goes on";
    }

    private boolean isAskedInAPoll() {
        try {
            while (lead.poll()) {
                assertThat(lead.state().pending()).isNull();
            }
            return false;
        } catch (AskedModel.Stopped stopped) {
            return true;
        }
    }
}
