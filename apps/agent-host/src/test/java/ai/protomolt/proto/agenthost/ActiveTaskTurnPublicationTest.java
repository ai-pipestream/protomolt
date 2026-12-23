package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A refused progress or checkpoint publication fails the turn on close.
 */
@Timeout(120)
class ActiveTaskTurnPublicationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void aRefusedCheckpointPublicationFailsTheTurnOnClose() {
        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null)) {
            TaskTurns.TaskAttempt attempt = new TaskTurns.TaskAttempt(
                    "missing-task", 1, List.of("."), null, true);
            ActiveTaskTurn turn = ActiveTaskTurn.start(
                    "worker-1", attempt, mcp, new IdleProvider(), 0L, Duration.ofSeconds(2), () -> false);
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

    /**
     * A refused frame closes the worker's stream, and so does a failure of the coordinator. The
     * frame is refused for good once a stream that was opened for it refuses it again.
     */
    @Test
    void aFrameRefusedOnAStreamOpenedForItIsRefusedForGood() {
        withTurnForAMissingTask((turn, rejoins, register) -> {
            turn.context(1L, false).checkpointListener().accept(checkpoint(1));
            turn.context(1L, false).checkpointListener().accept(checkpoint(2));
            assertThatThrownBy(turn::close).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("2 checkpoint(s)")
                    .hasCauseInstanceOf(ToolRefusedException.class);
            // The second checkpoint would have opened another stream.
            assertThat(rejoins).hasValue(1);
        });
    }

    @Test
    void aRefusedRegistrationIsNotARefusalOfTheFrame() {
        withTurnForAMissingTask((turn, rejoins, register) -> {
            Runnable accepted = register.get();
            register.set(() -> {
                register.set(accepted);
                throw new ToolRefusedException("delegation-rejected", "not now");
            });
            turn.context(1L, false).checkpointListener().accept(checkpoint(1));
            assertThatThrownBy(turn::close).hasCauseInstanceOf(ToolRefusedException.class);
            assertThat(rejoins).hasValue(2);
        });
    }

    /** The refused frame closes the stream, and nothing of a closed attempt can be recorded any more. */
    @Test
    void aFrameOfAnAttemptTheCoordinatorClosedOpensNoStream() {
        withTurn((turn, coordinator, taskId, rejoins) -> {
            coordinator.callTool("delegation-cancel", MAPPER.createObjectNode()
                    .put("taskId", taskId).put("reason", "no longer needed"));
            while (!turn.closedByCoordinator()) {
                Thread.onSpinWait();
            }
            turn.context(1L, false).checkpointListener().accept(checkpoint(1));
            assertThatThrownBy(turn::close).hasMessageContaining("1 checkpoint(s)");
            assertThat(rejoins).hasValue(0);
        });
    }

    private interface LeasedScenario {
        void run(ActiveTaskTurn turn, McpHttpClient coordinator, String taskId, AtomicInteger rejoins);
    }

    /** A turn of a connected worker for a task it has accepted. */
    private static void withTurn(LeasedScenario scenario) {
        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null)) {
            String taskId = UUID.randomUUID().toString();
            mcp.callTool("delegation-worker-register", MAPPER.createObjectNode()
                    .put("workerId", "worker-1").put("provider", "idle"));
            ObjectNode spec = MAPPER.createObjectNode().put("objective", "bounded work");
            spec.putArray("allowedScope").add("src/main");
            spec.putArray("requiredChecks").addObject().put("name", "tests").put("description", "pass");
            mcp.callTool("delegation-offer", MAPPER.createObjectNode().put("workerId", "worker-1")
                    .put("taskId", taskId).put("leaseSeconds", 60).set("spec", spec));
            mcp.callTool("delegation-accept", MAPPER.createObjectNode().put("workerId", "worker-1")
                    .put("taskId", taskId).put("attempt", 1));
            AtomicInteger rejoins = new AtomicInteger();
            scenario.run(ActiveTaskTurn.start("worker-1",
                    new TaskTurns.TaskAttempt(taskId, 1, List.of("."), null, true), mcp,
                    new IdleProvider(), 0L, Duration.ofSeconds(2), () -> {
                        rejoins.incrementAndGet();
                        return false;
                    }), mcp, taskId, rejoins);
        }
    }

    private interface MissingTaskScenario {
        void run(ActiveTaskTurn turn, AtomicInteger rejoins, AtomicReference<Runnable> register);
    }

    /** A turn of a worker without a stream, for a task the coordinator does not have. */
    private static void withTurnForAMissingTask(MissingTaskScenario scenario) {
        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null)) {
            AtomicInteger rejoins = new AtomicInteger();
            AtomicReference<Runnable> register = new AtomicReference<>(() ->
                    mcp.callTool("delegation-worker-register", MAPPER.createObjectNode()
                            .put("workerId", "worker-1").put("provider", "idle")));
            TaskTurns.TaskAttempt attempt = new TaskTurns.TaskAttempt(
                    UUID.randomUUID().toString(), 1, List.of("."), null, true);
            scenario.run(ActiveTaskTurn.start("worker-1", attempt, mcp, new IdleProvider(), 0L,
                    Duration.ofSeconds(2), () -> {
                        rejoins.incrementAndGet();
                        register.get().run();
                        return true;
                    }), rejoins, register);
        }
    }

    private static WorkspaceTaskCheckpoint checkpoint(int seq) {
        return WorkspaceTaskCheckpoint.newBuilder()
                .setCheckpointSeq(seq).setResumeToken("token-" + seq).build();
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
