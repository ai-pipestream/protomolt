package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A coordinator host saves the commands of a turn and runs them in order. Guidance to a worker
 * whose task has moved to another worker can never be sent, so it must not hold up what follows.
 */
class AgentHostMovedTaskTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String FIRST = "first-worker";
    private static final String SECOND = "second-worker";
    private static final String MOVED = "11111111-1111-4111-8111-111111111111";
    private static final String OTHER = "22222222-2222-4222-8222-222222222222";
    private static final String GUIDANCE = "carry on";

    @TempDir
    private Path temporary;
    private final AnsweringModel model = new AnsweringModel();
    private ProtoMoltServe serve;
    private McpHttpClient operator;
    private AgentHost host;

    @BeforeEach
    void start() throws Exception {
        serve = ProtoMoltServe.start(new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
        operator = new McpHttpClient(endpoint(), () -> null);
        Files.createDirectory(temporary.resolve("workspace"));
        host = host();
        register(FIRST);
    }

    @AfterEach
    void stop() throws Exception {
        host.close();
        operator.close();
        serve.close();
    }

    @Test
    void aTaskThatMovesWhileTheModelAnswers() {
        register(SECOND);
        offer(MOVED, FIRST);
        accept(MOVED, FIRST);
        offer(OTHER, SECOND);
        accept(OTHER, SECOND);
        model.whileItAnswers = this::moveToTheSecondWorker;

        assertThatTheHostReportsTheMessageOnceAndGoesOn();
    }

    @Test
    void aTaskThatMovedWhileTheHostWasDown() {
        register(SECOND);
        offer(MOVED, FIRST);
        accept(MOVED, FIRST);
        moveToTheSecondWorker();
        offer(OTHER, SECOND);
        accept(OTHER, SECOND);

        assertThatTheHostReportsTheMessageOnceAndGoesOn();
    }

    /** The turn offers the task to the second worker, and then answers the question of the first. */
    @Test
    void aTaskThatTheTurnItselfMoves() {
        register(SECOND);
        offer(MOVED, FIRST);
        operator.callTool("delegation-message", MAPPER.createObjectNode()
                .put("taskId", MOVED).put("sender", FIRST).put("recipient", "coordinator")
                .put("kind", "TASK_MESSAGE_KIND_QUESTION").put("text", "which branch?"));
        operator.callTool("delegation-reject", MAPPER.createObjectNode()
                .put("workerId", FIRST).put("taskId", MOVED).put("attempt", 1)
                .put("reason", "busy").put("retryable", true));
        offer(OTHER, SECOND);
        accept(OTHER, SECOND);
        model.firstCommands.add(new AgentTurn.Command("delegation-offer", offerOf(MOVED, SECOND)));

        assertThatTheHostReportsTheMessageOnceAndGoesOn();
        assertThat(frames(MOVED, "coordinatorFrame", "offer")).hasSize(2);
    }

    /** Only that refusal is final. A worker that is not there yet can still come. */
    @Test
    void anOfferToAWorkerThatIsNotThereYetWaitsForIt() {
        offer(MOVED, FIRST);
        accept(MOVED, FIRST);
        model.firstCommands.add(new AgentTurn.Command("delegation-offer", offerOf(OTHER, SECOND)));

        assertThatThrownBy(host::pollOnce).hasMessageContaining("worker is not admitted");
        restart();
        assertThatThrownBy(host::pollOnce).hasMessageContaining("worker is not admitted");
        register(SECOND);
        pollUntilIdle();

        assertThat(frames(OTHER, "coordinatorFrame", "offer")).hasSize(1);
        assertThat(guidanceFor(MOVED)).isEqualTo(1);
    }

    private void assertThatTheHostReportsTheMessageOnceAndGoesOn() {
        String reported = errorsOf(this::pollUntilIdle);
        assertThat(reported.lines().filter(line -> line.contains(MOVED))).singleElement().asString()
                .contains("delegation-message", FIRST, SECOND);
        assertThat(guidanceFor(MOVED)).isZero();
        assertThat(guidanceFor(OTHER)).isEqualTo(1);

        restart();
        operator.callTool("delegation-progress", MAPPER.createObjectNode()
                .put("workerId", SECOND).put("taskId", OTHER).put("attempt", 1).put("message", "halfway"));
        accept(MOVED, SECOND, 2);
        assertThat(errorsOf(this::pollUntilIdle)).doesNotContain(MOVED);
        assertThat(guidanceFor(OTHER)).isEqualTo(2);
        assertThat(guidanceFor(MOVED)).isEqualTo(1);
    }

    private void moveToTheSecondWorker() {
        operator.callTool("delegation-cancel", MAPPER.createObjectNode()
                .put("taskId", MOVED).put("reason", "another worker takes it"));
        offer(MOVED, SECOND);
    }

    private void pollUntilIdle() {
        while (host.pollOnce()) {
            assertThat(host.state().pending()).isNull();
        }
    }

    private void restart() {
        host.close();
        host = host();
    }

    private AgentHost host() {
        AgentHostStateStore store = new AgentHostStateStore(temporary.resolve("state/coordinator.json"));
        Path workspace = temporary.resolve("workspace");
        return new AgentHost(new AgentHost.Config(AgentRole.COORDINATOR, "lead", null,
                workspace.toAbsolutePath(), Duration.ofMillis(50), 64),
                new McpHttpClient(endpoint(), () -> null), model, store,
                store.loadOrCreate("lead", AgentRole.COORDINATOR, model.name(), workspace));
    }

    private URI endpoint() {
        return URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp");
    }

    private void register(String worker) {
        ObjectNode registration = MAPPER.createObjectNode().put("workerId", worker).put("provider", "fixture");
        registration.putArray("capabilities").addObject()
                .put("name", "structured-delegation").put("description", "runs commands");
        operator.callTool("delegation-worker-register", registration);
    }

    private void offer(String task, String worker) {
        operator.callTool("delegation-offer", offerOf(task, worker));
    }

    private static ObjectNode offerOf(String task, String worker) {
        ObjectNode offer = MAPPER.createObjectNode()
                .put("workerId", worker).put("taskId", task).put("leaseSeconds", 300);
        offer.putObject("spec").put("objective", "do the work")
                .putArray("requiredChecks").addObject().put("name", "unit-tests");
        return offer;
    }

    private void accept(String task, String worker) {
        accept(task, worker, 1);
    }

    private void accept(String task, String worker, int attempt) {
        operator.callTool("delegation-accept", MAPPER.createObjectNode()
                .put("workerId", worker).put("taskId", task).put("attempt", attempt));
    }

    private long guidanceFor(String task) {
        return frames(task, "coordinatorFrame", "taskMessage").stream()
                .filter(message -> GUIDANCE.equals(message.path("text").asText())).count();
    }

    private List<JsonNode> frames(String task, String side, String kind) {
        List<JsonNode> frames = new ArrayList<>();
        for (JsonNode event : operator.callTool("delegation-transcript",
                MAPPER.createObjectNode().put("taskId", task).put("maxEntries", 100)).path("events")) {
            JsonNode frame = event.path("entry").path(side);
            if (frame.has(kind)) {
                frames.add(frame.path(kind));
            }
        }
        return frames;
    }

    private static String errorsOf(Runnable work) {
        PrintStream before = System.err;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            work.run();
        } finally {
            System.setErr(before);
        }
        return captured.toString(StandardCharsets.UTF_8);
    }

    /** Answers every worker frame that needs an answer with guidance to the worker that sent it. */
    private static final class AnsweringModel implements AgentProvider {
        private Runnable whileItAnswers = () -> { };
        private final Deque<AgentTurn.Command> firstCommands = new ArrayDeque<>();

        @Override
        public String name() {
            return "fixture";
        }

        @Override
        public String sessionId() {
            return "moved-task-session";
        }

        @Override
        public String prompt(String prompt) {
            Runnable meanwhile = whileItAnswers;
            whileItAnswers = () -> { };
            meanwhile.run();
            ObjectNode turn = MAPPER.createObjectNode();
            ArrayNode cursors = turn.putArray("handledEventCursors");
            ArrayNode commands = turn.putArray("commands");
            while (!firstCommands.isEmpty()) {
                AgentTurn.Command command = firstCommands.remove();
                commands.addObject().put("tool", command.tool()).set("arguments", command.arguments());
            }
            for (JsonNode event : events(prompt)) {
                cursors.add(event.path("cursor").asLong());
                JsonNode frame = event.path("entry").path("workerFrame");
                if (frame.has("accept") || frame.has("progress") || frame.has("taskMessage")) {
                    commands.addObject().put("tool", "delegation-message").putObject("arguments")
                            .put("taskId", event.path("taskId").asText())
                            .put("recipient", event.path("workerId").asText())
                            .put("kind", "TASK_MESSAGE_KIND_GUIDANCE").put("text", GUIDANCE);
                }
            }
            if (commands.isEmpty()) {
                commands.addObject().put("tool", "host-ack").putObject("arguments").put("reason", "nothing to answer");
            }
            return turn.toString();
        }

        private static JsonNode events(String prompt) {
            String marker = "Packet:\n";
            try {
                return MAPPER.readTree(prompt.substring(prompt.lastIndexOf(marker) + marker.length()))
                        .path("events");
            } catch (JsonProcessingException e) {
                throw new AgentHostException("the prompt holds no packet", e);
            }
        }

        @Override
        public void close() {
        }
    }
}
