package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** A real coordinator, and an operator who offers, moves, and ends tasks of two workers on it. */
final class DelegationDesk implements AutoCloseable {

    static final String FIRST = "first-worker";
    static final String SECOND = "second-worker";
    static final String CHECK = "unit-tests";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final ProtoMoltServe serve;
    private final McpHttpClient operator;

    DelegationDesk() throws Exception {
        serve = ProtoMoltServe.start(new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
        operator = new McpHttpClient(endpoint(), () -> null);
    }

    URI endpoint() {
        return URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp");
    }

    ObjectNode run(AgentTurn.Command command) {
        return operator.callTool(command.tool(), command.arguments());
    }

    void register(String worker) {
        ObjectNode registration = MAPPER.createObjectNode().put("workerId", worker).put("provider", "fixture");
        registration.putArray("capabilities").addObject()
                .put("name", "structured-delegation").put("description", "runs commands");
        operator.callTool("delegation-worker-register", registration);
    }

    static AgentTurn.Command offer(String task, String worker, int leaseSeconds) {
        ObjectNode offer = MAPPER.createObjectNode()
                .put("workerId", worker).put("taskId", task).put("leaseSeconds", leaseSeconds);
        offer.putObject("spec").put("objective", "do the work")
                .putArray("requiredChecks").addObject().put("name", CHECK);
        return new AgentTurn.Command("delegation-offer", offer);
    }

    static AgentTurn.Command offer(String task, String worker) {
        return offer(task, worker, 300);
    }

    static AgentTurn.Command accept(String task, String worker, int attempt) {
        return new AgentTurn.Command("delegation-accept", worker(task, worker, attempt));
    }

    static AgentTurn.Command reject(String task, String worker, int attempt) {
        return new AgentTurn.Command("delegation-reject", worker(task, worker, attempt)
                .put("reason", "busy").put("retryable", true));
    }

    static AgentTurn.Command progress(String task, String worker, int attempt, String message) {
        return new AgentTurn.Command("delegation-progress",
                worker(task, worker, attempt).put("message", message));
    }

    static AgentTurn.Command checkpoint(String task, String worker, int attempt, String token) {
        return new AgentTurn.Command("delegation-checkpoint",
                worker(task, worker, attempt).put("resumeToken", token));
    }

    static AgentTurn.Command candidate(String task, String worker, int attempt, int revision) {
        ObjectNode arguments = MAPPER.createObjectNode().put("workerId", worker).put("taskId", task);
        ObjectNode candidate = arguments.putObject("candidate")
                .put("attempt", attempt).put("revision", revision)
                .put("summary", "finished revision " + revision);
        candidate.putArray("evidence").addObject().put("checkName", CHECK)
                .put("verdict", "CHECK_VERDICT_PASSED").put("ranAt", "2026-07-15T12:00:00Z")
                .put("detail", "passed");
        candidate.putArray("commits").addObject()
                .put("repository", "https://example.test/work.git").put("commit", "a".repeat(40));
        return new AgentTurn.Command("delegation-candidate", arguments);
    }

    static AgentTurn.Command message(String task, String sender, String recipient, String text) {
        return new AgentTurn.Command("delegation-message", MAPPER.createObjectNode()
                .put("taskId", task).put("sender", sender).put("recipient", recipient)
                .put("kind", "TASK_MESSAGE_KIND_NOTE").put("text", text));
    }

    static AgentTurn.Command cancel(String task, String reason) {
        return new AgentTurn.Command("delegation-cancel", MAPPER.createObjectNode()
                .put("taskId", task).put("reason", reason));
    }

    static AgentTurn.Command review(String task, int attempt, int revision, String verdict) {
        return new AgentTurn.Command("delegation-review", MAPPER.createObjectNode()
                .put("taskId", task).put("attempt", attempt).put("revision", revision)
                .put("decision", "REVIEW_DECISION_ACCEPT").put("verdict", verdict));
    }

    static AgentTurn.Command revise(String task, int attempt, int revision, String feedback) {
        return new AgentTurn.Command("delegation-review", MAPPER.createObjectNode()
                .put("taskId", task).put("attempt", attempt).put("revision", revision)
                .put("decision", "REVIEW_DECISION_REVISE").put("feedback", feedback));
    }

    private static ObjectNode worker(String task, String worker, int attempt) {
        return MAPPER.createObjectNode().put("workerId", worker).put("taskId", task).put("attempt", attempt);
    }

    /** Offers the task to the worker, which accepts it. */
    void lease(String task, String worker) {
        run(offer(task, worker));
        run(accept(task, worker, 1));
    }

    void cancel(String task) {
        run(cancel(task, "no longer needed"));
    }

    /** Takes attempt 1 from its worker and offers the task to another one. */
    void moveTo(String task, String worker) {
        cancel(task);
        run(offer(task, worker));
    }

    /** The recorded frames of one kind, such as {@code progress}, from both sides. */
    List<JsonNode> frames(String task, String kind) {
        List<JsonNode> frames = new ArrayList<>();
        for (JsonNode event : operator.callTool("delegation-transcript", MAPPER.createObjectNode()
                .put("taskId", task).put("maxEntries", 200)).path("events")) {
            for (JsonNode frame : event.path("entry")) {
                if (frame.has(kind)) {
                    frames.add(frame.path(kind));
                }
            }
        }
        return frames;
    }

    /** How many tasks were offered. */
    long offered() {
        long count = 0;
        for (JsonNode event : operator.callTool("delegation-watch", MAPPER.createObjectNode()
                .put("afterCursor", 0).put("timeoutMs", 0).put("maxEvents", 256)).path("events")) {
            if (event.path("entry").path("coordinatorFrame").has("offer")) {
                count++;
            }
        }
        return count;
    }

    /** How often this worker opened a stream. */
    long registrations(String worker) {
        long count = 0;
        for (JsonNode event : operator.callTool("delegation-watch", MAPPER.createObjectNode()
                .put("afterCursor", 0).put("timeoutMs", 0).put("maxEvents", 256)).path("events")) {
            if (worker.equals(event.path("workerId").asText())
                    && event.path("entry").path("workerFrame").has("hello")) {
                count++;
            }
        }
        return count;
    }

    /** The cursor of the last event. */
    long end() {
        long end = 0;
        while (true) {
            JsonNode watched = operator.callTool("delegation-watch", MAPPER.createObjectNode()
                    .put("afterCursor", end).put("timeoutMs", 0).put("maxEvents", 256));
            if (watched.path("events").isEmpty()) {
                return end;
            }
            end = watched.path("cursor").asLong();
        }
    }

    /** The id of the frame at this cursor. */
    String frameId(long cursor) {
        for (JsonNode frame : operator.callTool("delegation-watch", MAPPER.createObjectNode()
                .put("afterCursor", cursor - 1).put("timeoutMs", 0).put("maxEvents", 1)).at("/events/0/entry")) {
            if (frame.has("frameId")) {
                return frame.path("frameId").asText();
            }
        }
        throw new AssertionError("no event at " + cursor);
    }

    void awaitFrame(String task, String kind) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (frames(task, kind).isEmpty()) {
            assertThat(System.nanoTime()).as("no " + kind + " of task " + task + " in time")
                    .isLessThan(deadline);
            pause(Duration.ofMillis(50));
        }
    }

    static void pause(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted", e);
        }
    }

    @Override
    public void close() throws Exception {
        operator.close();
        serve.close();
    }
}
