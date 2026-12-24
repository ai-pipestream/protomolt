package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.Path;

/**
 * A command that the host gave up, as the model that wrote it is told.
 *
 * @param arguments the arguments, or only the task and a note when they are long
 * @param code the coordinator's error code, see {@link ToolRefusedException#refusesForGood()}
 * @param reason the coordinator's answer
 * @param file where the host keeps the whole command
 */
record UndeliveredCommand(String tool, ObjectNode arguments, String code, String reason, String file) {

    /**
     * What a model is told has to fit into its next prompt. A command can be given up for its size
     * alone, and then it would hold up the host again from there.
     */
    static final int MAX_ARGUMENTS_CHARS = 4_000;
    private static final int MAX_REASON_CHARS = 1_000;
    private static final int MAX_TASK_ID_CHARS = 100;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    static UndeliveredCommand of(AgentTurn.Command command, ToolRefusedException refused, Path file) {
        ObjectNode arguments = command.arguments();
        int chars = arguments.toString().length();
        if (chars > MAX_ARGUMENTS_CHARS) {
            arguments = MAPPER.createObjectNode()
                    .put("taskId", start(taskOf(command), MAX_TASK_ID_CHARS))
                    .put("leftOut", chars + " characters of arguments");
        }
        return new UndeliveredCommand(command.tool(), arguments, refused.code(),
                start(refused.getMessage(), MAX_REASON_CHARS), file.toString());
    }

    static String taskOf(AgentTurn.Command command) {
        return command.arguments().path("taskId").asText();
    }

    /** Whether the command is about this task. */
    boolean concerns(String taskId) {
        return taskId.equals(arguments.path("taskId").asText());
    }

    /** The command and its task, for a report. A command without a task is named alone. */
    static String name(AgentTurn.Command command) {
        String task = taskOf(command);
        return command.tool() + (task.isBlank() ? "" : " for task " + task);
    }

    /** Which command was given up and why, for a report. */
    String report() {
        return name(new AgentTurn.Command(tool, arguments)) + " (" + code + "): " + reason;
    }

    /** Whether the model has made the same mistake again: with the same task, or the same one with another. */
    boolean repeats(UndeliveredCommand earlier) {
        String task = arguments.path("taskId").asText();
        return !task.isBlank() && earlier.concerns(task)
                || tool.equals(earlier.tool) && code.equals(earlier.code) && reason.equals(earlier.reason);
    }

    /**
     * Whether this is an offer that the coordinator never took. After {@code task-moved-on} the task has
     * been offered already, by an earlier try whose answer was lost or by somebody else.
     */
    boolean isRefusedOffer() {
        return AgentCommands.OFFER.equals(tool) && !ToolRefusedException.TASK_MOVED_ON.equals(code);
    }

    private static String start(String text, int chars) {
        return text.length() <= chars ? text : text.substring(0, chars) + "...";
    }
}
