package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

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
     * The coordinator closes the stream of a worker that sends for an attempt it does not have. It
     * writes every stream it opens into its transcript, so the turn does not go on opening them.
     */
    @Test
    void anAttemptThatClosesFiveStreamsInARowOpensNoSixth() {
        withTurnForAMissingTask((turn, rejoins, register) -> {
            AgentProvider.TurnContext context = turn.context(1L, false);
            // Said while the turn runs: the checkpoints do not go on waiting for its end.
            whileReporting(reported -> {
                for (int seq = 1; seq <= 6; seq++) {
                    context.checkpointListener().accept(checkpoint(seq));
                    context.progressListener().accept(progress(seq));
                }
                await(() -> reported.get().contains("no later checkpoint of the turn is sent"));
            });
            context.progressListener().accept(progress(7));
            context.checkpointListener().accept(checkpoint(7));
            assertThatThrownBy(turn::close).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("7 checkpoint(s) and 7 progress note(s)")
                    .hasCauseInstanceOf(ToolRefusedException.class);
            assertThat(rejoins).hasValue(5);
        });
    }

    /** A failed save closes the stream as well, so a few in a row say nothing about the attempt. */
    @Test
    void fourClosedStreamsInARowCostNoCheckpointHoweverOftenItHappens() {
        AtomicInteger failures = new AtomicInteger();
        withTurn((coordinator, taskId) -> {
            register(coordinator);
            if (failures.getAndDecrement() > 0) {
                closeStream(coordinator, taskId);
            }
            return true;
        }, (turn, coordinator, taskId, rejoins) -> {
            for (int seq = 1; seq <= 2; seq++) {
                failures.set(4);
                closeStream(coordinator, taskId);
                turn.context(seq, false).checkpointListener().accept(checkpoint(seq));
                String token = "token-" + seq;
                await(() -> coordinator.callTool("delegation-transcript", MAPPER.createObjectNode()
                        .put("taskId", taskId)).toString().contains(token));
            }
            turn.close();
            assertThat(rejoins).hasValue(10);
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
            // The one that was refused, and at most five that the frame closed again.
            assertThat(rejoins.get()).isBetween(2, 6);
        });
    }

    @Test
    void aBudgetThatIsUsedUpByTheRegistrationIsWaitedForLikeAnyOther() {
        withTurnForAMissingTask((turn, rejoins, register) -> {
            register.set(() -> {
                throw new ThrottledException("no budget");
            });
            whileReporting(reported -> {
                turn.context(1L, false).checkpointListener().accept(checkpoint(1));
                await(() -> reported.get().contains("trying again"));
                assertThat(reported.get()).contains("did not get through: no budget; trying"
                        + " again in " + FramePublisher.Pauses.DEFAULT.longest().toMillis() + " ms");
            });
            assertThatThrownBy(turn::close).hasCauseInstanceOf(ThrottledException.class);
        });
    }

    /** The refused frame closes the stream, and nothing of a closed attempt can be recorded any more. */
    @Test
    void aFrameOfAnAttemptTheCoordinatorClosedOpensNoStream() {
        withTurn((turn, coordinator, taskId, rejoins) -> {
            coordinator.callTool("delegation-cancel", MAPPER.createObjectNode()
                    .put("taskId", taskId).put("reason", "no longer needed"));
            await(turn::closedByCoordinator);
            turn.context(1L, false).checkpointListener().accept(checkpoint(1));
            assertThatThrownBy(turn::close).hasMessageContaining("1 checkpoint(s)");
            assertThat(rejoins).hasValue(0);
        });
    }

    /** What the coordinator says about the contents of one checkpoint; the next one is recorded. */
    @ParameterizedTest
    @CsvSource(quoteCharacter = '`', value = {
            "`{\"resumeToken\":\"\"}`, invalid-input",
            "`{\"noSuchField\":1}`, invalid-input",
            "`{\"resumeToken\":\"  \"}`, delegation-rejected",
            "`{\"state\":{\"sha256\":\"0000000000000000000000000000000000000000000000000000000000000000\","
                    + "\"mediaType\":\"text/plain\",\"sizeBytes\":\"16777217\"}}`, delegation-rejected",
            "`{\"idempotencyKey\":\"key-1\"}`, idempotency-conflict"})
    void aCheckpointWithWrongContentsIsRefusedForThem(String contents, String code) {
        withTurn((turn, coordinator, taskId, rejoins) -> {
            coordinator.callTool("delegation-checkpoint", checkpointOf(taskId, 1)
                    .put("resumeToken", "earlier").put("idempotencyKey", "key-1"));
            ObjectNode wrong = checkpointOf(taskId, 1);
            wrong.setAll(object(contents));
            assertRefused(coordinator, wrong, code, true);
            assertThat(coordinator.callTool("delegation-checkpoint", checkpointOf(taskId, 1))
                    .path("checkpointSeq").asInt()).isEqualTo(2);
            turn.close();
        });
    }

    /** The coordinator closes the worker's stream, and a new stream does not help. */
    @ParameterizedTest
    @ValueSource(strings = {"cancelled", "another attempt", "another task"})
    void aCheckpointOfAnAttemptThatIsNotLeasedIsNotRefusedForItsContents(String reason) {
        withTurn((turn, coordinator, taskId, rejoins) -> {
            if ("cancelled".equals(reason)) {
                coordinator.callTool("delegation-cancel", MAPPER.createObjectNode()
                        .put("taskId", taskId).put("reason", "no longer needed"));
            }
            ObjectNode late = checkpointOf("another task".equals(reason) ? UUID.randomUUID().toString() : taskId,
                    "another attempt".equals(reason) ? 2 : 1);
            for (int stream = 0; stream < 2; stream++) {
                assertRefused(coordinator, late, "worker-stream-failed", false);
                register(coordinator);
            }
            turn.close();
        });
    }

    private static void assertRefused(
            McpHttpClient coordinator, ObjectNode checkpoint, String code, boolean contents) {
        assertThatThrownBy(() -> coordinator.callTool("delegation-checkpoint", checkpoint))
                .isInstanceOfSatisfying(ToolRefusedException.class, refused -> {
                    assertThat(refused.code()).as(refused.getMessage()).isEqualTo(code);
                    assertThat(refused.refusesContents()).isEqualTo(contents);
                });
    }

    private static ObjectNode checkpointOf(String taskId, int attempt) {
        return MAPPER.createObjectNode().put("workerId", "worker-1").put("taskId", taskId)
                .put("attempt", attempt).put("resumeToken", "token");
    }

    private static ObjectNode object(String json) {
        try {
            return (ObjectNode) MAPPER.readTree(json);
        } catch (JsonProcessingException e) {
            throw new AssertionError(e);
        }
    }

    private static void register(McpHttpClient coordinator) {
        coordinator.callTool("delegation-worker-register", MAPPER.createObjectNode()
                .put("workerId", "worker-1").put("provider", "idle"));
    }

    /** The coordinator closes the stream of a worker that sends for an attempt it does not have. */
    private static void closeStream(McpHttpClient coordinator, String taskId) {
        assertRefused(coordinator, checkpointOf(taskId, 7), "worker-stream-failed", false);
    }

    /** Runs {@code body} with a view of what the host reports meanwhile. */
    private static void whileReporting(Consumer<Supplier<String>> body) {
        ByteArrayOutputStream reported = new ByteArrayOutputStream();
        PrintStream original = System.err;
        System.setErr(new PrintStream(reported, true, StandardCharsets.UTF_8));
        try {
            body.accept(() -> reported.toString(StandardCharsets.UTF_8));
        } finally {
            System.setErr(original);
        }
    }

    /** Ends with the test's time limit, which interrupts it. */
    private static void await(BooleanSupplier reached) {
        while (!reached.getAsBoolean()) {
            try {
                TimeUnit.MILLISECONDS.sleep(5);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    private interface LeasedScenario {
        void run(ActiveTaskTurn turn, McpHttpClient coordinator, String taskId, AtomicInteger rejoins);
    }

    private interface LeasedRejoin {
        boolean open(McpHttpClient coordinator, String taskId);
    }

    /** A turn of a connected worker for a task it has accepted. */
    private static void withTurn(LeasedScenario scenario) {
        withTurn((coordinator, taskId) -> false, scenario);
    }

    private static void withTurn(LeasedRejoin rejoin, LeasedScenario scenario) {
        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null)) {
            String taskId = UUID.randomUUID().toString();
            register(mcp);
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
                        return rejoin.open(mcp, taskId);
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
            AtomicReference<Runnable> register = new AtomicReference<>(() -> register(mcp));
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

    private static WorkspaceTaskProgress progress(int seq) {
        return WorkspaceTaskProgress.newBuilder().setProgressSeq(seq).setMessage("note-" + seq).build();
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
