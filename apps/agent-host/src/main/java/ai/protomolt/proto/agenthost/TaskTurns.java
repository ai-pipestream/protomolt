package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.CheckpointReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds task-scoped turns for providers that run one task attempt per turn, such as the
 * local worker sidecar. A routed batch can hold events of several tasks, and a batch for a
 * running task carries no offer, so neither the batch's last task id nor a default attempt
 * may name the attempt. Each turn covers the events of exactly one task, and its attempt,
 * path scope and resume point come from that task's latest offer to this worker: the one in
 * the batch, or else the one the coordinator's transcript recorded at or before the batch.
 */
final class TaskTurns {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    /** Transcript slice size per read; the coordinator caps a slice at 500. */
    private static final int TRANSCRIPT_PAGE = 200;

    private TaskTurns() {
    }

    /**
     * One task attempt a turn runs for.
     *
     * @param leased whether this worker's accept of the attempt is already recorded and the
     *     attempt is still open, so progress and checkpoints may be published while the turn
     *     runs; an attempt offered in this batch is not leased yet
     * @param over whether the attempt has ended, for example because its candidate was accepted, so
     *     that nothing more can be recorded for it
     */
    record TaskAttempt(String taskId, int attempt, List<String> allowedPaths,
                       CheckpointReference resumeFrom, boolean leased, boolean over) {
    }

    /**
     * Splits one routed plan into plans that each hold the events of one task, in the order
     * the tasks first appear. Auto-rejected commands move to a leading plan with no events,
     * so they are emitted once whatever happens to the task turns.
     */
    static List<HostBidRouter.BatchRoutingPlan> splitByTask(HostBidRouter.BatchRoutingPlan plan) {
        if (plan.promptEvents().size() != plan.promptCursors().size()) {
            throw new AgentHostException("routed plan events and cursors are out of step");
        }
        Map<String, ArrayNode> events = new LinkedHashMap<>();
        Map<String, List<Long>> cursors = new LinkedHashMap<>();
        for (int i = 0; i < plan.promptEvents().size(); i++) {
            JsonNode event = plan.promptEvents().get(i);
            String taskId = event.path("taskId").asText("");
            if (taskId.isEmpty()) {
                throw new AgentHostException("event at cursor " + plan.promptCursors().get(i)
                        + " names no task; a task-scoped turn cannot carry it");
            }
            events.computeIfAbsent(taskId, ignored -> MAPPER.createArrayNode()).add(event);
            cursors.computeIfAbsent(taskId, ignored -> new ArrayList<>())
                    .add(plan.promptCursors().get(i));
        }
        List<HostBidRouter.BatchRoutingPlan> split = new ArrayList<>();
        if (!plan.autoRejectedByCursor().isEmpty()) {
            split.add(new HostBidRouter.BatchRoutingPlan(MAPPER.createArrayNode(), List.of(),
                    plan.autoRejectedByCursor(), plan.activeProfile()));
        }
        events.forEach((taskId, taskEvents) -> split.add(new HostBidRouter.BatchRoutingPlan(
                taskEvents, List.copyOf(cursors.get(taskId)), Map.of(), plan.activeProfile())));
        return split;
    }

    /**
     * Resolves the attempt a turn over {@code taskEvents} (all of one task) runs for. Fails
     * rather than guess when no offer to this worker is recorded, or when a frame after the
     * latest offer names another attempt. Whether the attempt is leased or over is read from
     * the whole transcript, because the task may have gone on since the batch: a message can
     * be older than the worker's accept, and a turn may only be a retry.
     */
    static TaskAttempt resolve(String workerId, ArrayNode taskEvents, McpHttpClient mcp) {
        String taskId = taskEvents.get(0).path("taskId").asText();
        long lastCursor = taskEvents.get(taskEvents.size() - 1).path("cursor").asLong();
        List<JsonNode> history = new ArrayList<>();
        int offerInBatch = lastOfferIndex(workerId, taskEvents, lastCursor);
        if (offerInBatch < 0) {
            history.addAll(transcript(mcp, taskId));
        } else {
            taskEvents.forEach(history::add);
        }
        int offerIndex = lastOfferIndex(workerId, history, lastCursor);
        if (offerIndex < 0) {
            throw new AgentHostException("no offer of task " + taskId + " to worker '"
                    + workerId + "' is recorded at or before cursor " + lastCursor
                    + "; refusing to guess the attempt");
        }
        JsonNode offer = history.get(offerIndex).path("entry").path("coordinatorFrame")
                .path("offer");
        int attempt = requirePositive(offer.path("attempt"), "offer attempt", taskId);
        boolean accepted = false;
        boolean closed = false;
        for (int i = offerIndex + 1; i < history.size(); i++) {
            JsonNode entry = history.get(i).path("entry");
            JsonNode coordinator = entry.path("coordinatorFrame");
            if (coordinator.has("offer")) {
                // The next attempt; there is none before this one has ended.
                closed = true;
                break;
            }
            Integer named = namedAttempt(coordinator);
            if (named != null && named != attempt) {
                throw new AgentHostException("task " + taskId + " frame at cursor "
                        + history.get(i).path("cursor").asLong() + " names attempt " + named
                        + " after the offer of attempt " + attempt);
            }
            if (coordinator.has("cancellation") || coordinator.has("expired")
                    || coordinator.has("accepted")) {
                closed = true;
            }
            JsonNode worker = entry.path("workerFrame");
            if (worker.has("accept") && worker.path("accept").path("attempt").asInt() == attempt) {
                accepted = true;
            }
            if (worker.has("reject") || worker.has("blocked") || worker.has("failed")
                    || worker.has("cancelled")) {
                closed = true;
            }
        }
        return new TaskAttempt(taskId, attempt,
                strings(offer.path("spec").path("allowedScope")),
                resumeFrom(offer.path("resumeFrom"), taskId),
                offerInBatch < 0 && accepted && !closed, closed);
    }

    /**
     * The cancellation or expiry of {@code attempt} among {@code taskEvents}, described for a
     * report, or null when the batch leaves the attempt open. A turn for a closed attempt
     * would only start work nobody can record.
     */
    static String closingFrame(ArrayNode taskEvents, TaskAttempt attempt) {
        for (JsonNode event : taskEvents) {
            JsonNode frame = event.path("entry").path("coordinatorFrame");
            for (String payload : List.of("cancellation", "expired")) {
                JsonNode closing = frame.path(payload);
                if (closing.isObject() && closing.path("attempt").asInt() == attempt.attempt()) {
                    return payload + " at cursor " + event.path("cursor").asLong() + ": "
                            + closing.path("reason").asText("");
                }
            }
        }
        return null;
    }

    private static int lastOfferIndex(String workerId, Iterable<JsonNode> events, long lastCursor) {
        int index = -1;
        int i = 0;
        for (JsonNode event : events) {
            if (event.path("cursor").asLong() <= lastCursor
                    && event.path("entry").path("coordinatorFrame").has("offer")
                    && workerId.equals(event.path("workerId").asText())) {
                index = i;
            }
            i++;
        }
        return index;
    }

    /** The attempt a coordinator frame other than an offer names, or null when it names none. */
    private static Integer namedAttempt(JsonNode coordinator) {
        for (String payload : List.of("cancellation", "expired", "revisionRequested", "accepted")) {
            JsonNode frame = coordinator.path(payload);
            if (frame.isObject() && frame.has("attempt")) {
                return frame.path("attempt").asInt();
            }
        }
        return null;
    }

    /** Reads the task's recorded events. */
    private static List<JsonNode> transcript(McpHttpClient mcp, String taskId) {
        List<JsonNode> events = new ArrayList<>();
        long after = 0;
        while (true) {
            ObjectNode arguments = MAPPER.createObjectNode()
                    .put("taskId", taskId)
                    .put("afterCursor", after)
                    .put("maxEntries", TRANSCRIPT_PAGE);
            ObjectNode slice = mcp.callTool("delegation-transcript", arguments);
            slice.path("events").forEach(events::add);
            if (!slice.path("truncated").asBoolean()) {
                return events;
            }
            long next = slice.path("cursor").asLong();
            if (next <= after) {
                throw new AgentHostException("delegation transcript cursor did not advance for task "
                        + taskId);
            }
            after = next;
        }
    }

    private static CheckpointReference resumeFrom(JsonNode node, String taskId) {
        if (node.isMissingNode() || node.isNull()) {
            return null;
        }
        String token = node.path("resumeToken").asText("");
        if (token.isEmpty()) {
            throw new AgentHostException("the offer of task " + taskId
                    + " has a resume point without a resume token");
        }
        return CheckpointReference.newBuilder()
                .setAttempt(requirePositive(node.path("attempt"), "resume attempt", taskId))
                .setCheckpointSeq(requirePositive(node.path("checkpointSeq"), "resume checkpointSeq",
                        taskId))
                .setResumeToken(token)
                .build();
    }

    private static int requirePositive(JsonNode value, String what, String taskId) {
        if (!value.canConvertToInt() || value.asInt() < 1) {
            throw new AgentHostException("the offer of task " + taskId + " has no valid " + what);
        }
        return value.asInt();
    }

    private static List<String> strings(JsonNode node) {
        List<String> out = new ArrayList<>();
        for (JsonNode item : node) {
            out.add(item.asText());
        }
        return List.copyOf(out);
    }
}
