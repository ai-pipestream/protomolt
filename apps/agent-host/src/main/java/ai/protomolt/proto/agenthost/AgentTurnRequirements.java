package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.HashSet;
import java.util.Set;

/** Required protocol actions for a parsed model turn. */
final class AgentTurnRequirements {

    private AgentTurnRequirements() {
    }

    /**
     * Checks that the model's commands answer the packet's events for its worker or coordinator role,
     * and that they begin the work on an objective.
     *
     * @throws ModelReplyException if the turn fails to supply a required response
     */
    static void validateRequiredActions(AgentRole role, ObjectNode packet, AgentTurn turn) {
        if (HostPromptFormatter.BOOTSTRAP.equals(packet.path("kind").asText()) && turn.commands().stream()
                .noneMatch(command -> AgentCommands.OFFER.equals(command.tool()))) {
            throw new ModelReplyException("coordinator bootstrap must offer at least one task");
        }
        Set<String> completionTasks = new HashSet<>();
        if (role == AgentRole.COORDINATOR) {
            for (JsonNode event : packet.path("events")) {
                if (event.path("entry").path("workerFrame").has("completion")) {
                    completionTasks.add(event.path("taskId").asText());
                }
            }
        }
        for (JsonNode event : packet.path("events")) {
            String taskId = event.path("taskId").asText();
            JsonNode entry = event.path("entry");
            JsonNode frame = role == AgentRole.WORKER
                    ? entry.path("coordinatorFrame") : entry.path("workerFrame");
            if (role == AgentRole.WORKER) {
                if (frame.has("offer")) {
                    int attempt = frame.path("offer").path("attempt").asInt();
                    long decisions = turn.commands().stream().filter(command ->
                            ("delegation-accept".equals(command.tool())
                                    || "delegation-reject".equals(command.tool()))
                                    && taskId.equals(command.arguments().path("taskId").asText()))
                            .count();
                    boolean correctAttempt = turn.commands().stream().anyMatch(command ->
                            ("delegation-accept".equals(command.tool())
                                    || "delegation-reject".equals(command.tool()))
                                    && taskId.equals(command.arguments().path("taskId").asText())
                                    && attempt == command.arguments().path("attempt").asInt());
                    if (decisions != 1 || !correctAttempt) {
                        throw new ModelReplyException("a task offer requires"
                                + " delegation-accept or delegation-reject exactly once"
                                + " for task " + taskId + " attempt " + attempt);
                    }
                }
                if (frame.has("revisionRequested")) {
                    requireTaskCommand(turn, taskId, Set.of(
                                    "delegation-message", "delegation-progress",
                                    "delegation-checkpoint", "delegation-candidate"),
                            "a revision request requires a task action");
                }
                JsonNode message = frame.path("taskMessage");
                if (message.isObject()) {
                    String kind = message.path("kind").asText();
                    if ("TASK_MESSAGE_KIND_QUESTION".equals(kind)) {
                        requireTaskCommand(turn, taskId, Set.of("delegation-message"),
                                "a task question requires delegation-message");
                    } else if ("TASK_MESSAGE_KIND_GUIDANCE".equals(kind)) {
                        requireTaskCommand(turn, taskId, Set.of(
                                        "delegation-message", "delegation-progress",
                                        "delegation-checkpoint", "delegation-candidate"),
                                "task guidance cannot be acknowledged without a task action");
                    }
                }
            } else {
                if (frame.has("completion")) {
                    requireTaskCommand(turn, taskId, Set.of("delegation-review"),
                            "a completion candidate requires delegation-review");
                }
                if (frame.has("accept") || frame.has("progress")
                        || frame.has("checkpoint")) {
                    requireStepAction(turn, taskId, completionTasks);
                }
                JsonNode message = frame.path("taskMessage");
                if (message.isObject()
                        && "TASK_MESSAGE_KIND_QUESTION".equals(
                        message.path("kind").asText())) {
                    requireTaskCommand(turn, taskId, Set.of("delegation-message"),
                            "a task question requires delegation-message");
                }
            }
        }
    }

    private static void requireTaskCommand(AgentTurn turn, String taskId,
                                           Set<String> tools, String message) {
        boolean present = turn.commands().stream().anyMatch(command ->
                tools.contains(command.tool())
                        && taskId.equals(command.arguments().path("taskId").asText()));
        if (!present) {
            throw new ModelReplyException(message + " for task " + taskId);
        }
    }

    /**
     * A worker accept, progress, or checkpoint is a short step the coordinator must steer:
     * answer it with task guidance or a cancellation. A delegation-review also satisfies the
     * requirement when the same batch carries the task's completion candidate, which keeps
     * the combined end-of-task batch answerable in one turn.
     */
    private static void requireStepAction(AgentTurn turn, String taskId,
                                          Set<String> completionTasks) {
        boolean present = turn.commands().stream().anyMatch(command -> {
            if (!taskId.equals(command.arguments().path("taskId").asText())) {
                return false;
            }
            if ("delegation-cancel".equals(command.tool())) {
                return true;
            }
            if ("delegation-message".equals(command.tool())) {
                return "TASK_MESSAGE_KIND_GUIDANCE".equals(
                        command.arguments().path("kind").asText());
            }
            return "delegation-review".equals(command.tool())
                    && completionTasks.contains(taskId);
        });
        if (!present) {
            throw new ModelReplyException("a worker accept, progress, or checkpoint "
                    + "requires coordinator guidance or cancellation for task " + taskId);
        }
    }
}
