package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static ai.protomolt.proto.agenthost.DelegationDesk.accept;
import static ai.protomolt.proto.agenthost.DelegationDesk.candidate;
import static ai.protomolt.proto.agenthost.DelegationDesk.message;
import static ai.protomolt.proto.agenthost.DelegationDesk.offer;
import static ai.protomolt.proto.agenthost.DelegationDesk.review;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A turn can run for an attempt that is over, for example on the news that its candidate was
 * accepted. What it streams can then never be recorded, so the host must not wait for that.
 */
class AgentHostFinishedAttemptTest {

    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String NEXT = "22222222-2222-4222-8222-222222222222";

    @TempDir
    private Path temporary;
    private DelegationDesk desk;
    private SavedHost worker;

    @BeforeEach
    void start() throws Exception {
        desk = new DelegationDesk();
        desk.register(FIRST);
        desk.run(offer(TASK, FIRST));
        worker = new SavedHost(temporary, AgentRole.WORKER);
        worker.model.taskScoped = true;
        worker.model.answer = List.of(accept(TASK, FIRST, 1));
        worker.start(desk.endpoint()).pollUntilIdle();
        worker.model.streams = context -> {
            context.progressListener().accept(
                    WorkspaceTaskProgress.newBuilder().setProgressSeq(1).setMessage("halfway").build());
            context.checkpointListener().accept(
                    WorkspaceTaskCheckpoint.newBuilder().setCheckpointSeq(1).setResumeToken("token").build());
        };
    }

    @AfterEach
    void stop() throws Exception {
        worker.close();
        desk.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"accepted", "cancelled"})
    void aTurnOnNewsOfAnAttemptThatIsOverEnds(String end) throws Exception {
        if ("accepted".equals(end)) {
            desk.run(candidate(TASK, FIRST, 1, 1));
            desk.run(review(TASK, 1, 1, "good"));
        } else {
            desk.cancel(TASK);
            worker.pollUntilIdle();
            desk.run(message(TASK, "coordinator", FIRST, "here is why"));
        }
        long streams = desk.registrations(FIRST);
        HostReports.during(reported -> {
            worker.pollUntilIdle();
            assertThat(reported.get()).containsOnlyOnce("attempt 1 is over, so 2 progress or checkpoint"
                    + " frame(s) that its turn streamed are not recorded");
        });
        assertThat(worker.model.packets).isNotEmpty();
        assertThat(desk.registrations(FIRST)).isEqualTo(streams);
        assertNothingRecorded();
        assertTheNextTaskIsWorkedOn();
    }

    /** The coordinator refuses the frames of the first turn. The next one finds out why. */
    @Test
    void anAttemptThatIsAcceptedWhileItsTurnRunsCostsOneMoreTurn() {
        desk.run(candidate(TASK, FIRST, 1, 1));
        desk.run(message(TASK, "coordinator", FIRST, "one question"));
        worker.model.meanwhile = () -> desk.run(review(TASK, 1, 1, "good"));

        assertThatThrownBy(worker::poll).hasMessageContaining("task is ACCEPTED on attempt 1");
        worker.pollUntilIdle();
        assertNothingRecorded();
        assertTheNextTaskIsWorkedOn();
    }

    /** The message was sent before the worker accepted, and its turn runs after that. */
    @Test
    void aTurnOnAMessageFromBeforeTheAcceptRecordsItsFrames() {
        desk.run(offer(NEXT, FIRST));
        worker.model.streams = context -> { };
        worker.model.meanwhile = () -> desk.run(message(NEXT, "coordinator", FIRST, "one more thing"));
        worker.model.answer = List.of(accept(NEXT, FIRST, 1));
        assertThat(worker.poll()).isTrue();

        worker.model.streams = context -> context.checkpointListener().accept(
                WorkspaceTaskCheckpoint.newBuilder().setCheckpointSeq(1).setResumeToken("token").build());
        worker.pollUntilIdle();
        assertThat(desk.frames(NEXT, "checkpoint")).hasSize(1);
    }

    private void assertNothingRecorded() {
        assertThat(desk.frames(TASK, "progress")).isEmpty();
        assertThat(desk.frames(TASK, "checkpoint")).isEmpty();
    }

    private void assertTheNextTaskIsWorkedOn() {
        desk.run(offer(NEXT, FIRST));
        worker.model.answer = List.of(accept(NEXT, FIRST, 1));
        worker.pollUntilIdle();
        assertThat(desk.frames(NEXT, "accept")).hasSize(1);
        assertThat(desk.frames(NEXT, "checkpoint")).extracting(frame -> frame.path("resumeToken").asText())
                .containsExactly("token");
    }
}
