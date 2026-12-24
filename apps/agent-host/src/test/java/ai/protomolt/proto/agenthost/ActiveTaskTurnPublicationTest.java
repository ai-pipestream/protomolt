package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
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

    /** Between a turn and the coordinator, while {@link #withTurn} runs. */
    private LossyLink link;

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
     * writes every stream it opens into its transcript, so the turn does not go on opening them:
     * there are five for its checkpoints and five for its notes.
     */
    @ParameterizedTest
    @CsvSource({"0, 5", "7, 10"})
    void anAttemptThatClosesFiveStreamsOfOneKindInARowOpensNoMore(int notes, int streams) {
        withTurnForAMissingTask((turn, rejoins, register) -> {
            AgentProvider.TurnContext context = turn.context(1L, false);
            // Said while the turn runs: the checkpoints do not go on waiting for its end.
            HostReports.during(reported -> {
                for (int seq = 1; seq <= 6; seq++) {
                    if (seq < notes) {
                        context.progressListener().accept(progress(seq));
                    }
                    context.checkpointListener().accept(checkpoint(seq));
                }
                await(() -> reported.get().contains("no later checkpoint of the turn is sent"));
            });
            if (notes > 0) {
                context.progressListener().accept(progress(notes));
            }
            context.checkpointListener().accept(checkpoint(7));
            assertThatThrownBy(turn::close).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("7 checkpoint(s) and " + notes + " progress note(s)")
                    .hasCauseInstanceOf(ToolRefusedException.class);
            assertThat(rejoins).hasValue(streams);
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
                await(() -> transcript(coordinator, taskId).contains(token));
            }
            turn.close();
            assertThat(rejoins).hasValue(10);
            // Each try goes out twice, on the closed stream and on its new one, and none without one.
            assertThat(link.calls("delegation-checkpoint")).isEqualTo(20);
        });
    }

    /** Notes and checkpoints that come quickly must not use up the new streams while it cannot save. */
    @Test
    void aCoordinatorThatCannotSaveForTwoSecondsCostsNoFrame() {
        AtomicLong healthyAt = new AtomicLong();
        withTurn((coordinator, taskId) -> {
            register(coordinator);
            if (System.nanoTime() - healthyAt.get() < 0) {
                closeStream(coordinator, taskId);
            }
            return true;
        }, (turn, coordinator, taskId, rejoins) -> {
            closeStream(coordinator, taskId);
            healthyAt.set(System.nanoTime() + Duration.ofSeconds(2).toNanos());
            AgentProvider.TurnContext context = turn.context(1L, false);
            for (int seq = 1; seq <= 60; seq++) {
                context.progressListener().accept(progress(seq));
                context.checkpointListener().accept(checkpoint(seq));
                pause(50);
            }
            turn.close();
            assertThat(transcript(coordinator, taskId))
                    .containsSubsequence("\"token-1\"", "\"token-2\"", "\"token-60\"")
                    .containsSubsequence("\"note-1\"", "\"note-2\"", "\"note-60\"");
        });
    }

    /** Only a stream that was opened for the frame counts, and not one that could not be opened. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void otherFailuresDoNotCountAsClosedStreams(boolean ofTheRegistration) {
        AtomicInteger failures = new AtomicInteger(6);
        withTurn((coordinator, taskId) -> {
            if (failures.getAndDecrement() > 0) {
                if (ofTheRegistration) {
                    throw new ToolRefusedException("worker-stream-failed", "not saved");
                }
                // This answer comes from the link, so the worker still has no stream afterwards.
                link.failTool("\"token-1\"", "internal-error", 1);
            } else {
                register(coordinator);
            }
            return true;
        }, (turn, coordinator, taskId, rejoins) -> {
            closeStream(coordinator, taskId);
            AgentProvider.TurnContext context = turn.context(1L, false);
            int seq = 0;
            while (rejoins.get() < 7) {
                // Each new checkpoint shortens the pause.
                context.checkpointListener().accept(checkpoint(++seq));
                pause(20);
            }
            turn.close();
            assertThat(transcript(coordinator, taskId))
                    .containsSubsequence("\"token-1\"", "\"token-" + seq + "\"");
            assertThat(rejoins).hasValue(7);
        });
    }

    /** No stream is opened for the frame, so each try sends it once and none counts as a closed stream. */
    @Test
    void aWorkerThatIsConnectedAgainCountsNoClosedStream() {
        withTurn((coordinator, taskId) -> false, (turn, coordinator, taskId, rejoins) -> {
            link.failTool("\"token-1\"", "worker-stream-failed", 7);
            AgentProvider.TurnContext context = turn.context(1L, false);
            long limit = System.nanoTime() + Duration.ofSeconds(6).toNanos();
            for (int seq = 1; link.lost() < 7 && System.nanoTime() - limit < 0; seq++) {
                // Each new checkpoint shortens the pause, also after such a failure.
                context.checkpointListener().accept(checkpoint(seq));
                pause(20);
            }
            assertThat(link.lost()).isEqualTo(7);
            turn.close();
            assertThat(rejoins).hasValue(7);
            assertThat(transcript(coordinator, taskId)).containsSubsequence("\"token-1\"", "\"token-2\"");
        });
    }

    /** The checkpoint comes when the note has only one try left, and the coordinator saves again after it. */
    @Test
    void anOutageThatEndsTheNotesOfATurnLeavesTheCheckpointsTheirOwnTries() {
        withTurn((coordinator, taskId) -> {
            register(coordinator);
            // Each try sends the note twice, and this runs in between. So the fifth try fails as well.
            if (link.calls("delegation-progress") < 10) {
                closeStream(coordinator, taskId);
            }
            return true;
        }, (turn, coordinator, taskId, rejoins) -> {
            closeStream(coordinator, taskId);
            AgentProvider.TurnContext context = turn.context(1L, false);
            context.progressListener().accept(progress(1));
            await(() -> link.calls("delegation-progress") >= 8);
            context.checkpointListener().accept(checkpoint(1));
            await(() -> link.calls("delegation-progress") >= 10);
            context.checkpointListener().accept(checkpoint(2));
            await(() -> transcript(coordinator, taskId).contains("\"token-2\""));
            assertThatThrownBy(turn::close).hasMessageContaining("0 checkpoint(s) and 1 progress note(s)");
            assertThat(transcript(coordinator, taskId)).containsSubsequence("\"token-1\"", "\"token-2\"");
        });
    }

    /**
     * Each of its five tries costs up to two streams, one for itself and one for the next
     * checkpoint. The tries are over after three seconds, so with four in between the first
     * checkpoint comes after the last of them.
     */
    @ParameterizedTest
    @CsvSource({"80, 50", "3, 4000"})
    void aNoteThatIsNeverSavedCostsTenStreamsAndNoCheckpoint(int checkpoints, int apart) {
        String note = "\"message\":\"note-1\"";
        withTurn((coordinator, taskId) -> {
            register(coordinator);
            return true;
        }, (turn, coordinator, taskId, rejoins) -> {
            link.before(note, () -> closeStream(coordinator, taskId));
            link.failTool(note, "worker-stream-failed", Integer.MAX_VALUE);
            AgentProvider.TurnContext context = turn.context(1L, false);
            context.progressListener().accept(progress(1));
            for (int seq = 1; seq <= checkpoints; seq++) {
                pause(apart);
                context.checkpointListener().accept(checkpoint(seq));
            }
            assertThatThrownBy(turn::close).hasMessageContaining("0 checkpoint(s) and 1 progress note(s)");
            assertThat(transcript(coordinator, taskId))
                    .containsSubsequence("\"token-1\"", "\"token-2\"", "\"token-" + checkpoints + "\"");
            // Each try sends the note twice, on the old stream and on a new one.
            assertThat(link.sent(note)).isEqualTo(10);
            assertThat(rejoins.get()).isBetween(6, 10);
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
            HostReports.during(reported -> {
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

    private static String transcript(McpHttpClient coordinator, String taskId) {
        return coordinator.callTool("delegation-transcript", MAPPER.createObjectNode()
                .put("taskId", taskId).put("maxEntries", 500)).toString();
    }

    /** Ends with the test's time limit, which interrupts it. */
    private static void await(BooleanSupplier reached) {
        while (!reached.getAsBoolean()) {
            pause(5);
        }
    }

    private static void pause(long millis) {
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private interface LeasedScenario {
        void run(ActiveTaskTurn turn, McpHttpClient coordinator, String taskId, AtomicInteger rejoins);
    }

    private interface LeasedRejoin {
        boolean open(McpHttpClient coordinator, String taskId);
    }

    /** A turn of a connected worker for a task it has accepted. */
    private void withTurn(LeasedScenario scenario) {
        withTurn((coordinator, taskId) -> false, scenario);
    }

    private void withTurn(LeasedRejoin rejoin, LeasedScenario scenario) {
        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null);
             LossyLink lossy = new LossyLink(URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"));
             McpHttpClient linked = new McpHttpClient(lossy.endpoint(), () -> null)) {
            link = lossy;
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
                    new TaskTurns.TaskAttempt(taskId, 1, List.of("."), null, true), linked,
                    new IdleProvider(), 0L, Duration.ofSeconds(2), () -> {
                        rejoins.incrementAndGet();
                        return rejoin.open(mcp, taskId);
                    }), mcp, taskId, rejoins);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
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
