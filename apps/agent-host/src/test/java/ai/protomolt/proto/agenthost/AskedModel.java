package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/** A model that returns the commands a test gives it, or an acknowledgement, and keeps its packets. */
final class AskedModel implements AgentProvider {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String MARKER = "Packet:\n";

    /** What happens to the tasks while the model thinks. */
    Runnable meanwhile = () -> { };
    /** How many of the next answers are no answers that the host can read. */
    int unreadable;
    /** How many of the next prompts fail, as they do when the model's process or endpoint is gone. */
    int broken;
    /** The host may ask so often. The next prompt ends the test's look at the host. */
    int patience = Integer.MAX_VALUE;
    /** Whether the model runs one turn per task. */
    boolean taskScoped;
    /** What happens when the host closes the model. */
    Runnable closing = () -> { };
    /** What each turn for one task streams while it runs. */
    Consumer<TurnContext> streams = context -> { };
    /** The commands of the next answer. */
    List<AgentTurn.Command> answer = List.of();
    /** The commands of every answer that a test gives no commands of its own. */
    List<AgentTurn.Command> otherwise = List.of();
    /** Decides on the commands of such an answer when they depend on the packet. */
    Function<JsonNode, List<AgentTurn.Command>> decision = packet -> otherwise;
    final List<JsonNode> packets = new ArrayList<>();
    final List<String> prompts = new ArrayList<>();
    private final CountDownLatch cancelled = new CountDownLatch(1);
    private TurnContext context;

    @Override
    public String name() {
        return "fixture";
    }

    @Override
    public String sessionId() {
        return "asked-model-session";
    }

    @Override
    public String prompt(String prompt) {
        if (prompts.size() >= patience) {
            throw new Stopped();
        }
        prompts.add(prompt);
        JsonNode packet = packet(prompt);
        packets.add(packet);
        Runnable now = meanwhile;
        meanwhile = () -> { };
        now.run();
        if (context != null) {
            streams.accept(context);
        }
        if (broken > 0) {
            broken--;
            throw new AgentHostException("the model is gone");
        }
        if (unreadable > 0) {
            unreadable--;
            return "I will do that.";
        }
        ObjectNode turn = MAPPER.createObjectNode();
        ArrayNode cursors = turn.putArray("handledEventCursors");
        packet.path("events").forEach(event -> cursors.add(event.path("cursor").asLong()));
        ArrayNode commands = turn.putArray("commands");
        for (AgentTurn.Command command : answer.isEmpty() ? decision.apply(packet) : answer) {
            commands.addObject().put("tool", command.tool()).set("arguments", command.arguments());
        }
        if (commands.isEmpty()) {
            commands.addObject().put("tool", "host-ack").putObject("arguments").put("reason", "seen");
        }
        answer = List.of();
        return turn.toString();
    }

    @Override
    public boolean taskScopedTurns() {
        return taskScoped;
    }

    @Override
    public void prepareTurn(TurnContext context) {
        this.context = context;
    }

    @Override
    public boolean cancelTurn(String taskId, int attempt, String reason) {
        cancelled.countDown();
        return true;
    }

    /** Waits for the host to cancel the turn, and ends it then. */
    void awaitCancelledTurn() {
        try {
            assertThat(cancelled.await(20, TimeUnit.SECONDS)).as("the turn was cancelled").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted", e);
        }
        throw new TurnCancelledException("the turn was cancelled");
    }

    /** The undelivered commands that the model was told of, once for each packet that held them. */
    List<JsonNode> told() {
        List<JsonNode> told = new ArrayList<>();
        packets.forEach(packet -> packet.path("undeliveredCommands").forEach(told::add));
        return told;
    }

    /** Ends the host from inside, as the end of its process does. The host catches no such failure. */
    static final class Stopped extends RuntimeException {
        Stopped() {
            super("the host is stopped");
        }
    }

    private static JsonNode packet(String prompt) {
        try {
            return MAPPER.readTree(prompt.substring(prompt.lastIndexOf(MARKER) + MARKER.length()));
        } catch (JsonProcessingException e) {
            throw new AgentHostException("the prompt holds no packet", e);
        }
    }

    @Override
    public void close() {
        closing.run();
    }
}
