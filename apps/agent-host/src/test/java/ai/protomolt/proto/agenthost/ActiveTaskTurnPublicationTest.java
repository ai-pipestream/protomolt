package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.serve.ProtoMoltServe;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A refused progress or checkpoint publication must fail the turn instead of
 * being written to stderr and ignored.
 */
class ActiveTaskTurnPublicationTest {

    @Test
    void aRefusedCheckpointPublicationFailsTheTurnOnClose() {
        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null)) {
            TaskTurns.TaskAttempt attempt = new TaskTurns.TaskAttempt(
                    "missing-task", 1, List.of("."), null, true);
            ActiveTaskTurn turn = ActiveTaskTurn.start(
                    "worker-1", attempt, mcp, new IdleProvider(), 0L, Duration.ofSeconds(2));
            turn.context(1L, false).checkpointListener().accept(
                    WorkspaceTaskCheckpoint.newBuilder()
                            .setCheckpointSeq(1)
                            .setResumeToken("unpublished")
                            .build());
            assertThatThrownBy(turn::close)
                    .isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint")
                    .hasMessageContaining("was not recorded");
        }
    }

    private static final class IdleProvider implements AgentProvider {
        @Override
        public String name() {
            return "idle";
        }

        @Override
        public String sessionId() {
            return "idle-session";
        }

        @Override
        public String prompt(String prompt) {
            return "";
        }

        @Override
        public void close() {
        }
    }
}
