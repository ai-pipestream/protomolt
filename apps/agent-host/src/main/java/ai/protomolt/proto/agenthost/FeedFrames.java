package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.function.UnaryOperator;

/**
 * Tells one transcript from another by the id of a frame. A coordinator that was rebuilt over an empty
 * store counts its events from the start again, so a cursor alone says nothing.
 */
final class FeedFrames {

    /** In place of the id of a frame of which an operator has said that it is lost. */
    static final String LOST = "(lost)";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final UnaryOperator<ObjectNode> watch;

    /** @param watch asks the coordinator with these arguments of {@code delegation-watch} */
    FeedFrames(UnaryOperator<ObjectNode> watch) {
        this.watch = watch;
    }

    /** The id of the frame of this event, or an empty text when there is no event. */
    static String idOf(JsonNode event) {
        JsonNode entry = event.path("entry");
        return (entry.has("workerFrame") ? entry.path("workerFrame") : entry.path("coordinatorFrame"))
                .path("frameId").asText();
    }

    /**
     * Whether the frame that the coordinator has at a cursor is the one that the host has read there.
     *
     * @param read what the host has read, {@link #LOST}, or an empty text when an older host did not
     *     keep it
     * @param there what the coordinator has, or an empty text when it has no event there
     */
    static boolean isSame(String read, String there) {
        return read.equals(LOST) || !there.isEmpty() && (read.isEmpty() || read.equals(there));
    }

    /** The id of the frame at this cursor, or an empty text when the coordinator does not have it. */
    String idAt(long cursor) {
        String there = idAfter(cursor - 1);
        if (there.isEmpty()) {
            // Says that the host has read further, so a coordinator that is behind catches up.
            idAfter(cursor);
            there = idAfter(cursor - 1);
        }
        return there;
    }

    private String idAfter(long cursor) {
        return idOf(watch.apply(MAPPER.createObjectNode()
                .put("afterCursor", cursor).put("timeoutMs", 0).put("maxEvents", 1)).path("events").path(0));
    }
}
