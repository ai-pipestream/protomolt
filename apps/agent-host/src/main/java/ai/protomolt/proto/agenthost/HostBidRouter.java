package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.contract.RoutingEvaluator;
import ai.protomolt.proto.delegation.contract.RoutingOffers;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Evaluates the worker host's {@link HostRoutingConfig} on incoming task offers, persists
 * selected bid profiles across restarts, tracks per-task provider token usage, and stamps
 * authoritative {@code profileId}, {@code modelUsed}, and token counters onto outgoing MCP
 * commands.
 */
final class HostBidRouter {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Set<PosixFilePermission> OWNER_ONLY = Set.of(
            PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);

    record PersistedRouting(Map<String, String> selectedProfiles,
                            Map<String, long[]> taskTokens) {
    }

    record BatchRoutingPlan(ArrayNode promptEvents, List<Long> promptCursors,
                            Map<Long, AgentTurn.Command> autoRejectedByCursor,
                            ModelProfile activeProfile) {
    }

    private final HostRoutingConfig config;
    private final Path sidecarPath;
    private final Map<String, String> selectedProfiles = new LinkedHashMap<>();
    private final Map<String, AgentProvider.Usage> accumulatedUsage = new LinkedHashMap<>();

    HostBidRouter(HostRoutingConfig config, Path statePath) {
        this.config = Objects.requireNonNull(config, "config");
        Path normalized = Objects.requireNonNull(statePath, "statePath")
                .toAbsolutePath().normalize();
        Path parent = normalized.getParent();
        this.sidecarPath = parent == null
                ? null
                : parent.resolve(normalized.getFileName() + ".routing.json");
        loadSidecar();
    }

    void populateRegistration(ObjectNode arguments, String providerName) {
        ArrayNode capabilities = arguments.withArray("capabilities");
        if (!config.hasProfiles()) {
            return;
        }
        Set<String> advertisedCaps = new LinkedHashSet<>();
        capabilities.forEach(c -> advertisedCaps.add(c.path("name").asText()));
        ArrayNode profileIds = arguments.putArray("profileIds");
        ArrayNode profilesNode = arguments.putArray("profiles");
        for (ModelProfile profile : servableProfiles(providerName)) {
            profileIds.add(profile.getProfileId());
            try {
                profilesNode.add(MAPPER.readTree(
                        JsonFormat.printer().omittingInsignificantWhitespace().print(profile)));
            } catch (IOException e) {
                throw new AgentHostException("could not serialize ModelProfile "
                        + profile.getProfileId(), e);
            }
            for (String tier : profile.getTierTagsList()) {
                if (advertisedCaps.add(tier)) {
                    capabilities.addObject().put("name", tier)
                            .put("description", "Rated tier " + tier);
                }
            }
            for (String skill : profile.getSkillTagsList()) {
                if (advertisedCaps.add(skill)) {
                    capabilities.addObject().put("name", skill)
                            .put("description", "Skill tag " + skill);
                }
            }
        }
    }

    /**
     * Plans one provider turn per executing profile for a watch batch. A batch can carry
     * offers for several tasks with different winning profiles, or an offer plus traffic
     * for a task already running on another profile; running all of that through a single
     * {@code selectProfile} would execute some tasks' work on another profile's model
     * while stamping their own {@code profileId} on the accept. Grouping keeps the model
     * that does the work and the profile recorded for it on the same task.
     *
     * @return one turn plan per distinct executing profile, in first-appearance order.
     *         Events that name no executing profile ride with the first turn. The batch's
     *         auto-rejections travel with the first turn so they are emitted exactly once.
     */
    List<BatchRoutingPlan> planBatch(AgentRole role, ArrayNode relevantEvents,
                                     AgentProvider provider) {
        ArrayNode promptEvents = MAPPER.createArrayNode();
        List<Long> promptCursors = new ArrayList<>();
        Map<Long, AgentTurn.Command> autoRejected = new LinkedHashMap<>();
        if (role != AgentRole.WORKER || !config.hasProfiles()) {
            for (JsonNode event : relevantEvents) {
                promptEvents.add(event);
                promptCursors.add(event.path("cursor").asLong());
            }
            return List.of(new BatchRoutingPlan(promptEvents, promptCursors, autoRejected,
                    null));
        }
        List<ModelProfile> hostProfiles = servableProfiles(provider.name());
        record IncludedEvent(JsonNode event, long cursor, String profileId) {
        }
        List<IncludedEvent> included = new ArrayList<>();
        Map<Long, String> terminalOwnerByCursor = new LinkedHashMap<>();
        boolean dirty = false;
        for (JsonNode event : relevantEvents) {
            long cursor = event.path("cursor").asLong();
            String taskId = event.path("taskId").asText("");
            JsonNode frame = event.path("entry").path("coordinatorFrame");
            if (frame.has("offer")) {
                TaskOffer offer = parseOffer(taskId, frame.path("offer"));
                List<ModelProfile> candidates = filterByOfferAllowed(hostProfiles, offer);
                RoutingEvaluator.Evaluation eval = RoutingEvaluator.evaluate(
                        config.compiledBidPolicy(), RoutingOffers.fromOffer(offer), candidates);
                Optional<ModelProfile> winner = eval.winner();
                if (winner.isEmpty()) {
                    ObjectNode rejectArgs = MAPPER.createObjectNode();
                    rejectArgs.put("workerId", event.path("workerId").asText());
                    rejectArgs.put("taskId", taskId);
                    rejectArgs.put("attempt", offer.getAttempt());
                    rejectArgs.put("reason",
                            "host routing policy rejected offer: " + eval.refusalSummary());
                    rejectArgs.put("retryable", true);
                    autoRejected.put(cursor,
                            new AgentTurn.Command("delegation-reject", rejectArgs));
                    continue;
                }
                selectedProfiles.put(taskId, winner.get().getProfileId());
                dirty = true;
                included.add(new IncludedEvent(event, cursor, winner.get().getProfileId()));
            } else if (!taskId.isEmpty()) {
                if (isTerminalFrame(frame)) {
                    terminalOwnerByCursor.put(cursor, selectedProfiles.get(taskId));
                    selectedProfiles.remove(taskId);
                    accumulatedUsage.remove(taskId);
                    dirty = true;
                    included.add(new IncludedEvent(event, cursor, null));
                } else {
                    ModelProfile continuing = config.profilesById()
                            .get(selectedProfiles.get(taskId));
                    included.add(new IncludedEvent(event, cursor,
                            continuing == null ? null : continuing.getProfileId()));
                }
            } else {
                included.add(new IncludedEvent(event, cursor, null));
            }
        }
        if (dirty) {
            saveSidecar();
        }
        Map<String, ModelProfile> byId = config.profilesById();
        LinkedHashMap<String, List<IncludedEvent>> groups = new LinkedHashMap<>();
        List<IncludedEvent> ungrouped = new ArrayList<>();
        for (IncludedEvent in : included) {
            if (in.profileId() == null || !byId.containsKey(in.profileId())) {
                ungrouped.add(in);
                continue;
            }
            groups.computeIfAbsent(in.profileId(), key -> new ArrayList<>()).add(in);
        }
        // A terminal frame belongs with its task's earlier events when that task's
        // profile runs a turn in this batch. Leaving it ungrouped shows another
        // profile's model a foreign close-out while hiding it from the owning
        // profile's turn. Terminals with no turn of their own still ride the first.
        for (Iterator<IncludedEvent> it = ungrouped.iterator(); it.hasNext();) {
            IncludedEvent in = it.next();
            List<IncludedEvent> ownerGroup = terminalOwnerByCursor.containsKey(in.cursor())
                    ? groups.get(terminalOwnerByCursor.get(in.cursor())) : null;
            if (ownerGroup != null) {
                ownerGroup.add(in);
                it.remove();
            }
        }
        List<BatchRoutingPlan> turns = new ArrayList<>();
        List<Map.Entry<String, List<IncludedEvent>>> ordered =
                new ArrayList<>(groups.entrySet());
        for (int index = 0; index < ordered.size(); index++) {
            List<IncludedEvent> pairs = new ArrayList<>(ordered.get(index).getValue());
            Map<Long, AgentTurn.Command> rejects = new LinkedHashMap<>();
            if (index == 0) {
                pairs.addAll(ungrouped);
                rejects = autoRejected;
            }
            // handledEventCursors must be strictly increasing within each turn.
            pairs.sort(Comparator.comparingLong(IncludedEvent::cursor));
            ArrayNode turnEvents = MAPPER.createArrayNode();
            List<Long> turnCursors = new ArrayList<>();
            for (IncludedEvent pair : pairs) {
                turnEvents.add(pair.event());
                turnCursors.add(pair.cursor());
            }
            turns.add(new BatchRoutingPlan(turnEvents, turnCursors, rejects,
                    byId.get(ordered.get(index).getKey())));
        }
        if (turns.isEmpty()) {
            ArrayNode turnEvents = MAPPER.createArrayNode();
            List<Long> turnCursors = new ArrayList<>();
            for (IncludedEvent pair : ungrouped) {
                turnEvents.add(pair.event());
                turnCursors.add(pair.cursor());
            }
            turns.add(new BatchRoutingPlan(turnEvents, turnCursors, autoRejected, null));
        }
        return List.copyOf(turns);
    }

    void recordTurnUsage(ArrayNode promptEvents, AgentProvider.Usage before,
                         AgentProvider.Usage after) {
        if (before == null || after == null) {
            return;
        }
        long deltaInput = Math.max(0L, after.promptTokens() - before.promptTokens());
        long deltaOutput = Math.max(0L, after.outputTokens() - before.outputTokens());
        if (deltaInput == 0L && deltaOutput == 0L) {
            return;
        }
        Set<String> tasksInTurn = new LinkedHashSet<>();
        for (JsonNode event : promptEvents) {
            String taskId = event.path("taskId").asText("");
            if (!taskId.isEmpty()) {
                tasksInTurn.add(taskId);
            }
        }
        // A provider call reports one measured total. A turn that names several tasks
        // does not say how that total splits, so those tokens stay unattributed.
        if (tasksInTurn.size() != 1) {
            return;
        }
        String taskId = tasksInTurn.iterator().next();
        if (closesTask(promptEvents, taskId)) {
            // The attempt is over: no later candidate can carry these tokens, and
            // banking them would resurrect a dead entry for a closed task in the
            // routing sidecar that planning just removed.
            return;
        }
        AgentProvider.Usage prev = accumulatedUsage.getOrDefault(
                taskId, new AgentProvider.Usage(0, 0));
        accumulatedUsage.put(taskId, prev.plus(deltaInput, deltaOutput));
        saveSidecar();
    }

    private static boolean isTerminalFrame(JsonNode frame) {
        return frame.has("accepted") || frame.has("cancellation") || frame.has("expired");
    }

    private static boolean closesTask(ArrayNode promptEvents, String taskId) {
        for (JsonNode event : promptEvents) {
            if (taskId.equals(event.path("taskId").asText(""))
                    && isTerminalFrame(event.path("entry").path("coordinatorFrame"))) {
                return true;
            }
        }
        return false;
    }

    List<AgentTurn.Command> assembleAndEnrich(
            AgentRole role,
            ArrayNode allRelevantEvents,
            BatchRoutingPlan plan,
            List<AgentTurn.Command> modelCommands,
            AgentProvider provider) {
        List<AgentTurn.Command> combined = new ArrayList<>();
        for (Long cursor : plan.autoRejectedByCursor().keySet()) {
            combined.add(plan.autoRejectedByCursor().get(cursor));
        }
        if (role != AgentRole.WORKER) {
            combined.addAll(modelCommands);
            return List.copyOf(combined);
        }
        Optional<String> reportedModel = provider.modelUsed();
        for (AgentTurn.Command cmd : modelCommands) {
            ObjectNode args = cmd.arguments().deepCopy();
            String taskId = args.path("taskId").asText("");
            String selectedId = selectedProfiles.get(taskId);
            if ("delegation-accept".equals(cmd.tool()) && selectedId != null) {
                args.put("profileId", selectedId);
            } else if ("delegation-candidate".equals(cmd.tool())) {
                String modelUsed = reportedModel.orElseGet(() -> fallbackModelFor(selectedId));
                if (modelUsed != null && !modelUsed.isEmpty()) {
                    args.put("modelUsed", modelUsed);
                }
                AgentProvider.Usage taskUsage = accumulatedUsage.get(taskId);
                if (taskUsage != null && taskUsage.total() > 0L) {
                    args.put("inputTokens", taskUsage.promptTokens());
                    args.put("outputTokens", taskUsage.outputTokens());
                }
            }
            combined.add(new AgentTurn.Command(cmd.tool(), args));
        }
        return List.copyOf(combined);
    }

    private String fallbackModelFor(String profileId) {
        if (profileId == null) {
            return "";
        }
        ModelProfile profile = config.profilesById().get(profileId);
        if (profile == null || profile.getProviderSelected()) {
            return "";
        }
        return profile.getModelId();
    }

    private List<ModelProfile> servableProfiles(String providerName) {
        List<ModelProfile> matched = config.profiles().stream()
                .filter(p -> p.getProvider().equals(providerName))
                .toList();
        return matched.isEmpty() ? config.profiles() : matched;
    }

    private static List<ModelProfile> filterByOfferAllowed(List<ModelProfile> profiles,
                                                           TaskOffer offer) {
        List<String> allowed = offer.getAllowedProfileIdsList();
        if (allowed.isEmpty()) {
            return profiles;
        }
        return profiles.stream()
                .filter(p -> allowed.contains(p.getProfileId()))
                .toList();
    }

    private static TaskOffer parseOffer(String taskId, JsonNode offerNode) {
        TaskOffer.Builder builder = TaskOffer.newBuilder();
        try {
            JsonFormat.parser().ignoringUnknownFields().merge(offerNode.toString(), builder);
            return builder.build();
        } catch (InvalidProtocolBufferException e) {
            throw new AgentHostException(
                    "could not parse offer for task " + taskId, e);
        }
    }

    private void loadSidecar() {
        if (sidecarPath == null || Files.notExists(sidecarPath)) {
            return;
        }
        try {
            PersistedRouting saved = MAPPER.readValue(
                    sidecarPath.toFile(), new TypeReference<>() { });
            if (saved.selectedProfiles() != null) {
                selectedProfiles.putAll(saved.selectedProfiles());
            }
            if (saved.taskTokens() != null) {
                saved.taskTokens().forEach((taskId, pair) -> {
                    if (pair != null && pair.length == 2) {
                        accumulatedUsage.put(taskId,
                                new AgentProvider.Usage(pair[0], pair[1]));
                    }
                });
            }
        } catch (IOException | RuntimeException e) {
            throw new AgentHostException("could not read host routing state", e);
        }
    }

    private void saveSidecar() {
        if (sidecarPath == null) {
            return;
        }
        Path parent = sidecarPath.getParent();
        if (parent == null) {
            return;
        }
        Map<String, long[]> tokens = new LinkedHashMap<>();
        accumulatedUsage.forEach((taskId, u) ->
                tokens.put(taskId, new long[]{u.promptTokens(), u.outputTokens()}));
        PersistedRouting snapshot = new PersistedRouting(
                Map.copyOf(selectedProfiles), tokens);
        Path temp = parent.resolve(sidecarPath.getFileName() + ".tmp");
        try {
            Files.createDirectories(parent);
            MAPPER.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), snapshot);
            ownerOnly(temp);
            try {
                Files.move(temp, sidecarPath, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temp, sidecarPath, StandardCopyOption.REPLACE_EXISTING);
            }
            ownerOnly(sidecarPath);
        } catch (IOException e) {
            throw new AgentHostException("could not persist host routing state", e);
        }
    }

    private static void ownerOnly(Path target) throws IOException {
        if (Files.getFileStore(target).supportsFileAttributeView("posix")) {
            Files.setPosixFilePermissions(target, OWNER_ONLY);
        }
    }
}
