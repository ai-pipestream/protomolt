package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.List;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static ai.protomolt.proto.agenthost.DelegationDesk.message;
import static ai.protomolt.proto.agenthost.DelegationDesk.offer;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The program can end at any time, for example when its machine does. This test ends it before and after
 * every write of the state file, starts it again, and looks for a refused command that nobody learns of.
 */
@Timeout(120)
class AgentHostStopTest {

    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String NEXT = "22222222-2222-4222-8222-222222222222";
    private static final String OBJECTIVE = "Delegate the work and review it";
    private static final AgentTurn.Command MISTAKE = RefusedOffer.OBJECTIVE_OF_SPACES.of(NEXT, FIRST);

    @TempDir
    private Path temporary;

    /** What the host has to do when it starts. */
    private enum Work {
        /** An answer is saved, and the coordinator refuses a part of it. */
        SAVED_ANSWER {
            @Override
            void prepare(DelegationDesk desk, SavedHost lead) {
                lead.with(desk, MISTAKE, message(TASK, "coordinator", FIRST, "go on"));
            }
        },
        /** The model does not know yet that its command was given up. */
        NOTICE {
            @Override
            void prepare(DelegationDesk desk, SavedHost lead) {
                lead.read(desk).withNotice(MISTAKE, "invalid-input", "spec.objective must not be blank");
            }
        },
        NOTICE_AND_EVENT {
            @Override
            void prepare(DelegationDesk desk, SavedHost lead) {
                NOTICE.prepare(desk, lead);
                desk.run(message(TASK, FIRST, "coordinator", "news"));
            }
        },
        NOTICE_AND_OBJECTIVE {
            @Override
            void prepare(DelegationDesk desk, SavedHost lead) {
                NOTICE.prepare(desk, lead);
            }
        };

        abstract void prepare(DelegationDesk desk, SavedHost lead);
    }

    private enum Moment { BEFORE_THE_WRITE, AFTER_THE_WRITE }

    @ParameterizedTest
    @EnumSource(Work.class)
    void theModelLearnsOfTheRefusalAndCorrectsItOnce(Work work) throws Exception {
        for (Moment moment : Moment.values()) {
            int write = 1;
            while (stopsAt(work, moment, write)) {
                write++;
            }
            assertThat(write).as("writes of the state file").isGreaterThan(3);
        }
    }

    /** @return whether the host has written its state so often that it was stopped */
    private boolean stopsAt(Work work, Moment moment, int write) throws Exception {
        String when = moment + " " + write;
        try (DelegationDesk desk = new DelegationDesk();
             SavedHost lead = new SavedHost(temporary.resolve(when), AgentRole.COORDINATOR)) {
            desk.register(FIRST);
            desk.lease(TASK, FIRST);
            work.prepare(desk, lead);
            lead.model.decision = AgentHostStopTest::decide;
            int[] left = {write};
            Runnable count = () -> {
                if (--left[0] == 0) {
                    throw new AskedModel.Stopped();
                }
            };
            if (moment == Moment.BEFORE_THE_WRITE) {
                lead.beforeWrite = count;
            } else {
                lead.afterWrite = count;
            }

            boolean stopped = false;
            try {
                finish(work, desk, lead);
            } catch (AskedModel.Stopped end) {
                stopped = true;
                boolean waits = lead.saved().undelivered().stream().anyMatch(AgentHostStopTest::isTheMistake);
                boolean isToCome = lead.saved().pending() != null
                        && lead.saved().pending().commands().contains(MISTAKE);
                long told = told(lead);
                finish(work, desk, lead);
                assertThat(told(lead) - told).as("how often the model was told after the start, " + when)
                        .isEqualTo(waits || isToCome ? 1 : 0);
            }
            assertThat(told(lead)).as("how often the model was told, " + when).isBetween(1L, 2L);
            assertThat(desk.frames(NEXT, "offer")).as("offers, " + when).hasSize(1);
            assertThat(lead.state().undelivered()).as(when).isEmpty();
            if (work == Work.SAVED_ANSWER) {
                assertThat(desk.frames(TASK, "taskMessage")).as("messages, " + when).isNotEmpty();
            }
            return stopped;
        }
    }

    private static void finish(Work work, DelegationDesk desk, SavedHost lead) {
        lead.start(desk.endpoint());
        if (work == Work.NOTICE_AND_OBJECTIVE) {
            lead.bootstrap(OBJECTIVE);
        }
        lead.pollUntilIdle();
    }

    private static List<AgentTurn.Command> decide(JsonNode packet) {
        for (JsonNode told : packet.path("undeliveredCommands")) {
            if ("invalid-input".equals(told.path("code").asText())) {
                return List.of(offer(NEXT, FIRST));
            }
        }
        return packet.has("objective") ? List.of(offer(NEXT, FIRST)) : List.of();
    }

    private static boolean isTheMistake(UndeliveredCommand command) {
        return "invalid-input".equals(command.code());
    }

    private static long told(SavedHost lead) {
        return lead.model.told().stream()
                .filter(told -> "invalid-input".equals(told.path("code").asText())).count();
    }
}
