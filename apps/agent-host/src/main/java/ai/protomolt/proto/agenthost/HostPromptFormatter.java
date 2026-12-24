package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.DeliverableContract;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Renders event packets and descriptor-derived command contracts into the prompt presented to
 * an {@link AgentProvider}.
 */
final class HostPromptFormatter {

    /** The packet's member for the commands that were given up since the last turn. */
    static final String UNDELIVERED = "undeliveredCommands";

    /** The kind of the packet that holds the objective of a coordinator. */
    static final String BOOTSTRAP = "bootstrap";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private HostPromptFormatter() {
    }

    /**
     * Replaces raw base64 descriptor bytes on offered deliverable contracts with a concise note
     * and expands the rendered JSON Schema as an inline JSON object.
     */
    static ArrayNode presented(ArrayNode events) {
        ArrayNode shown = events.deepCopy();
        for (JsonNode event : shown) {
            JsonNode contract = event.path("entry").path("coordinatorFrame").path("offer")
                    .path("spec").path("contract");
            if (!(contract instanceof ObjectNode visible)) {
                continue;
            }
            JsonNode bytes = visible.remove("descriptorSet");
            if (bytes != null) {
                visible.put("descriptorSetNote", "the host holds the descriptor set ("
                        + bytes.asText().length() + " base64 characters) and reads the"
                        + " result with it");
            }
            JsonNode schema = visible.remove("jsonSchema");
            if (schema != null && schema.isTextual()) {
                try {
                    visible.set("schema", MAPPER.readTree(schema.asText()));
                } catch (java.io.IOException notJson) {
                    visible.put("schema", schema.asText());
                }
            }
        }
        return shown;
    }

    static String promptText(AgentHost.Config config,
                             Map<String, DeliverableContract> contracts,
                             ObjectNode packet,
                             List<Long> expectedCursors,
                             String error) {
        String allowed = String.join(", ", AgentTurn.tools(config.role()));
        StringBuilder prompt = new StringBuilder();
        prompt.append("You are the ")
                .append(config.role().name().toLowerCase(Locale.ROOT))
                .append(" agent attached to ProtoMolt as '").append(config.identity())
                .append("'. Process every supplied event. Return only one JSON object with "
                        + "handledEventCursors and commands. handledEventCursors must equal ")
                .append(expectedCursors).append(" in that order. Allowed tools: ")
                .append(allowed).append(". Each command has tool and arguments. Use host-ack "
                        + "with a short reason when an event needs no protocol action. Do not "
                        + "claim completion without the required passing evidence and a commit "
                        + "or artifact. Do not add Markdown fences or prose outside the JSON. ")
                .append(commandContract(config.role())).append(contractLines(contracts));
        boolean bootstrap = BOOTSTRAP.equals(packet.path("kind").asText());
        if (packet.has(UNDELIVERED)) {
            prompt.append(" The packet's ").append(UNDELIVERED).append(" are commands of an earlier"
                    + " turn that the coordinator can no longer take. They are not tried again. An"
                    + " earlier try may have gone through. The file of each holds the whole command."
                    + " If their work still matters, send new commands that fit the task as it is"
                    + " now.").append(bootstrap ? "" : " Otherwise host-ack is enough for them.");
        }
        if (bootstrap) {
            prompt.append(" The packet's objective needs at least one delegation-offer, so host-ack"
                    + " alone is not an answer to it.");
        }
        if (error != null) {
            prompt.append(" Your previous response was rejected: ").append(error)
                    .append(". Correct the response for the same packet.");
        }
        prompt.append("\nPacket:\n").append(packet);
        return prompt.toString();
    }

    private static String contractLines(Map<String, DeliverableContract> contracts) {
        if (contracts.isEmpty()) {
            return "";
        }
        StringBuilder lines = new StringBuilder();
        contracts.forEach((taskId, contract) -> lines.append(" Task ").append(taskId)
                .append(" requires delegation-candidate with candidate.result of type ")
                .append(contract.getTypeName())
                .append(" (\"@type\": \"type.googleapis.com/").append(contract.getTypeName())
                .append("\" plus the fields of the schema in its offer)."));
        return lines.toString();
    }

    private static String commandContract(AgentRole role) {
        String contract = AgentTurn.commandContract(role);
        return role == AgentRole.WORKER
                ? contract + " An offer requires delegation-accept or delegation-reject."
                + " A question requires "
                + "delegation-message. Guidance and revision requests require a task "
                + "action and cannot use host-ack alone."
                : contract + " A completion candidate requires delegation-review naming "
                + "the attempt and revision of the candidate you inspected. A "
                + "question requires delegation-message. A worker accept, progress, or "
                + "checkpoint requires guidance (a delegation-message of kind "
                + "TASK_MESSAGE_KIND_GUIDANCE) or delegation-cancel; delegation-review "
                + "also answers them when the same batch carries the task's completion "
                + "candidate.";
    }
}
