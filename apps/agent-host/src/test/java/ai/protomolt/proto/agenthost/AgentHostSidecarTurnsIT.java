package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test of a worker host on the {@code --provider sidecar} path: a real
 * {@link ProtoMoltServe} coordinator over MCP, a real mTLS {@link WorkerSidecarServer}, and the
 * {@link SidecarAgentProvider} built the way {@code BuiltInProviderFactories.Sidecar} builds it
 * (no listeners of its own). Everything the coordinator learns arrives through MCP: the host
 * publishes the sidecar's progress and checkpoints, and delivers a coordinator cancellation to
 * a running sidecar turn without any test hook.
 */
class AgentHostSidecarTurnsIT {

    private static final String WORKER = "sidecar-w1";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void sidecarTurnsRunPerAttemptPublishTheirFramesAndStopWhenTheCoordinatorCancels(
            @TempDir Path dir) throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace"));
        Files.createDirectories(workspace.resolve("src/main"));
        SidecarTestPki pki = SidecarTestPki.issue(dir.resolve("pki"));

        String resumedTaskId = UUID.randomUUID().toString();
        String cancelledTaskId = UUID.randomUUID().toString();
        AtomicReference<String> phase = new AtomicReference<>("resume");
        List<ExecuteWorkspaceTaskRequest> requests = new CopyOnWriteArrayList<>();
        AtomicLong expectedCursor = new AtomicLong();
        CountDownLatch liveProgressSeen = new CountDownLatch(1);
        CountDownLatch blockedStarted = new CountDownLatch(1);
        AtomicBoolean blockedSawCancelled = new AtomicBoolean();
        AtomicInteger cancelledTaskCalls = new AtomicInteger();

        WorkerSidecarServer.WorkspaceTaskExecutor executor = (req, emitter, cancelled) -> {
            requests.add(req);
            switch (phase.get()) {
                case "resume" -> {
                    if (requests.size() == 1) {
                        // The first reply is malformed, so the host repairs it on the same attempt.
                        emitter.checkpoint(WorkspaceTaskCheckpoint.newBuilder()
                                .setCheckpointSeq(1).setResumeToken("before-repair").build());
                        return WorkspaceTaskResult.newBuilder().setResponseText("invalid reply").build();
                    }
                    emitter.progress(1, "resuming attempt " + req.getAttempt());
                    emitter.checkpoint(WorkspaceTaskCheckpoint.newBuilder()
                            .setCheckpointSeq(1)
                            .setResumeToken("sidecar-attempt2-cp")
                            .setNote("resumed ok")
                            .build());
                    return reply(expectedCursor.get(), "{\"tool\":\"delegation-accept\","
                            + "\"arguments\":{\"workerId\":\"" + WORKER + "\",\"taskId\":\""
                            + resumedTaskId + "\",\"attempt\":2}}");
                }
                case "live" -> {
                    emitter.progress(1, "live progress");
                    emitter.checkpoint(WorkspaceTaskCheckpoint.newBuilder()
                            .setCheckpointSeq(1).setResumeToken("live-checkpoint").build());
                    // Return only once the coordinator has recorded the progress, which proves
                    // it was published while the turn was still running.
                    if (!liveProgressSeen.await(60, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("live progress never reached the coordinator");
                    }
                    return reply(expectedCursor.get(),
                            "{\"tool\":\"host-ack\",\"arguments\":{\"reason\":\"noted\"}}");
                }
                case "block" -> {
                    cancelledTaskCalls.incrementAndGet();
                    blockedStarted.countDown();
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        blockedSawCancelled.set(cancelled.get());
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                    throw new IllegalStateException("expected the coordinator's cancellation");
                }
                default -> throw new IllegalStateException("unexpected sidecar turn in " + phase.get());
            }
        };

        try (ProtoMoltServe serve = ProtoMoltServe.start(
                     new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             WorkerSidecarServer server = WorkerSidecarServer.startLoopback(
                     0, "sidecar-worker-1", workspace, pki.serverTls(), pki.allowClient(), executor);
             WorkerSidecarClient sidecarClient = WorkerSidecarClient.connect(
                     server.endpoint(), pki.clientTls(), pki.allowServer(), Duration.ofSeconds(60));
             SidecarAgentProvider provider = new SidecarAgentProvider(
                     sidecarClient, workspace, "", Duration.ofSeconds(60), List.of("."),
                     List.of(), false, progress -> { }, checkpoint -> { });
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null);
             McpHttpClient coord = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null);
             ExecutorService bg = Executors.newSingleThreadExecutor()) {
            AgentHostStateStore states = new AgentHostStateStore(dir.resolve("host-state.json"));
            AgentHostState initial = states.loadOrCreate(WORKER, AgentRole.WORKER, "sidecar", workspace);
            new AgentHost(config(workspace), mcp, provider, states, initial).connect();

            // Attempt 1 is offered, accepted, checkpointed and cancelled before this host
            // sees anything; attempt 2 then resumes from that checkpoint.
            ObjectNode spec = MAPPER.createObjectNode().put("objective", "resume bounded work");
            spec.putArray("allowedScope").add("src/main");
            spec.putArray("requiredChecks").addObject().put("name", "tests").put("description", "pass");
            coord.callTool("delegation-offer", MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", resumedTaskId).put("leaseSeconds", 60).set("spec", spec));
            coord.callTool("delegation-accept", MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", resumedTaskId).put("attempt", 1));
            coord.callTool("delegation-checkpoint", MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", resumedTaskId).put("attempt", 1)
                    .put("resumeToken", "cp-attempt-1").put("note", "prior checkpoint"));
            coord.callTool("delegation-cancel", MAPPER.createObjectNode()
                    .put("taskId", resumedTaskId).put("reason", "re-offering attempt 2"));
            long beforeAttempt2 = feedCursor(coord);
            states.save(initial.withCursor(beforeAttempt2, ""));
            ObjectNode offer2 = MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", resumedTaskId).put("leaseSeconds", 60);
            offer2.set("spec", spec);
            offer2.putObject("resumeFrom").put("attempt", 1).put("checkpointSeq", 1)
                    .put("resumeToken", "cp-attempt-1");
            coord.callTool("delegation-offer", offer2);
            expectedCursor.set(beforeAttempt2 + 1);

            try (AgentHost host = new AgentHost(config(workspace), mcp, provider, states,
                    states.loadOrCreate(WORKER, AgentRole.WORKER, "sidecar", workspace))) {
                // 1. The offer's turn runs for attempt 2 with its scope and resume point. The
                //    attempt is not leased yet, so its progress and checkpoint are published
                //    right after the turn's own accept.
                assertThat(host.pollOnce()).isTrue();
                assertThat(requests).hasSize(2);
                ExecuteWorkspaceTaskRequest resumed = requests.get(1);
                assertThat(resumed.getTaskId()).isEqualTo(resumedTaskId);
                assertThat(resumed.getAttempt()).isEqualTo(2);
                assertThat(resumed.getPrompt()).isNotEqualTo(requests.get(0).getPrompt());
                assertThat(resumed.getPathPolicy()).isEqualTo(requests.get(0).getPathPolicy());
                assertThat(resumed.getPathPolicy().getAllowedPathsList()).containsExactly("src/main");
                assertThat(resumed.getResumeFrom().getAttempt()).isEqualTo(1);
                assertThat(resumed.getResumeFrom().getResumeToken()).isEqualTo("cp-attempt-1");
                assertThat(workerFrames(coord, resumedTaskId, 2)).containsExactly(
                        "accept", "checkpoint:before-repair", "progress:resuming attempt 2",
                        "checkpoint:sidecar-attempt2-cp");

                // 2. A message for the running task carries no offer and no attempt. The turn
                //    still runs for attempt 2, read from the transcript, and its progress is
                //    published while the turn runs.
                phase.set("live");
                long beforeMessage = feedCursor(coord);
                coord.callTool("delegation-message", MAPPER.createObjectNode()
                        .put("taskId", resumedTaskId).put("sender", "coordinator")
                        .put("recipient", WORKER).put("kind", "TASK_MESSAGE_KIND_NOTE")
                        .put("text", "keep going"));
                expectedCursor.set(beforeMessage + 1);
                Future<Boolean> livePoll = bg.submit(host::pollOnce);
                awaitWorkerProgress(coord, beforeMessage, resumedTaskId, "live progress");
                liveProgressSeen.countDown();
                assertThat(livePoll.get(60, TimeUnit.SECONDS)).isTrue();
                assertThat(workerFrames(coord, resumedTaskId, 2)).containsExactly(
                        "accept", "checkpoint:before-repair", "progress:resuming attempt 2",
                        "checkpoint:sidecar-attempt2-cp", "progress:live progress", "checkpoint:live-checkpoint");
                ExecuteWorkspaceTaskRequest live = requests.get(2);
                assertThat(live.getTaskId()).isEqualTo(resumedTaskId);
                assertThat(live.getAttempt()).isEqualTo(2);
                assertThat(live.getPathPolicy().getAllowedPathsList()).containsExactly("src/main");
                assertThat(live.getResumeFrom().getResumeToken()).isEqualTo("cp-attempt-1");

                // 3. The coordinator cancels a running turn: the host delivers it to the
                //    sidecar, the turn stops, and its events count as handled.
                phase.set("block");
                coord.callTool("delegation-offer", MAPPER.createObjectNode().put("workerId", WORKER)
                        .put("taskId", cancelledTaskId).put("leaseSeconds", 60).set("spec", spec));
                Future<Boolean> blockedPoll = bg.submit(host::pollOnce);
                assertThat(blockedStarted.await(60, TimeUnit.SECONDS)).isTrue();
                coord.callTool("delegation-cancel", MAPPER.createObjectNode()
                        .put("taskId", cancelledTaskId).put("reason", "poster called it off"));
                assertThat(blockedPoll.get(60, TimeUnit.SECONDS)).isTrue();
                assertThat(blockedSawCancelled).isTrue();

                // 4. The cancellation itself arrives next; a closed attempt gets no turn.
                assertThat(host.pollOnce()).isTrue();
                assertThat(cancelledTaskCalls).hasValue(1);
                assertThat(host.state().cursor()).isEqualTo(feedCursor(coord));
                assertThat(workerFrames(coord, cancelledTaskId, 1)).isEmpty();
            }
        }
    }

    private static AgentHost.Config config(Path workspace) {
        return new AgentHost.Config(AgentRole.WORKER, WORKER, "gpt-5.2-codex", workspace,
                Duration.ofMillis(200), 16);
    }

    private static WorkspaceTaskResult reply(long cursor, String command) {
        return WorkspaceTaskResult.newBuilder()
                .setResponseText("{\"handledEventCursors\":[" + cursor + "],\"commands\":["
                        + command + "]}")
                .setSessionId("sidecar-host-session")
                .setModelUsed("gpt-5.2-codex")
                .build();
    }

    /** The coordinator feed's current end. */
    private static long feedCursor(McpHttpClient coord) {
        long cursor = 0;
        while (true) {
            ObjectNode watched = coord.callTool("delegation-watch", MAPPER.createObjectNode()
                    .put("afterCursor", cursor).put("timeoutMs", 0).put("maxEvents", 256));
            if (watched.path("events").isEmpty()) {
                return cursor;
            }
            cursor = watched.path("cursor").asLong();
        }
    }

    /** Long-polls the feed until the worker's progress with {@code message} is recorded. */
    private static void awaitWorkerProgress(McpHttpClient coord, long after, String taskId,
                                            String message) {
        long cursor = after;
        for (int poll = 0; poll < 12; poll++) {
            ObjectNode watched = coord.callTool("delegation-watch", MAPPER.createObjectNode()
                    .put("afterCursor", cursor).put("timeoutMs", 5_000).put("maxEvents", 64));
            for (JsonNode event : watched.path("events")) {
                JsonNode progress = event.path("entry").path("workerFrame").path("progress");
                if (taskId.equals(event.path("taskId").asText())
                        && message.equals(progress.path("message").asText())) {
                    return;
                }
            }
            cursor = watched.path("cursor").asLong(cursor);
        }
        throw new AssertionError("the worker's progress '" + message + "' was never recorded");
    }

    /** The worker frames recorded for one attempt of a task, in order. */
    private static List<String> workerFrames(McpHttpClient coord, String taskId, int attempt) {
        ObjectNode slice = coord.callTool("delegation-transcript", MAPPER.createObjectNode()
                .put("taskId", taskId).put("maxEntries", 500));
        List<String> frames = new ArrayList<>();
        for (JsonNode event : slice.path("events")) {
            JsonNode frame = event.path("entry").path("workerFrame");
            if (frame.path("accept").path("attempt").asInt() == attempt) {
                frames.add("accept");
            } else if (frame.path("progress").path("attempt").asInt() == attempt) {
                frames.add("progress:" + frame.path("progress").path("message").asText());
            } else if (frame.path("checkpoint").path("attempt").asInt() == attempt) {
                frames.add("checkpoint:" + frame.path("checkpoint").path("resumeToken").asText());
            }
        }
        return frames;
    }
}
