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
                            Map<Long, AgentTurn.Command> autoRejectedByCursor) {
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

    BatchRoutingPlan planBatch(AgentRole role, ArrayNode relevantEvents,
                               AgentProvider provider) {
        ArrayNode promptEvents = MAPPER.createArrayNode();
        List<Long> promptCursors = new ArrayList<>();
        Map<Long, AgentTurn.Command> autoRejected = new LinkedHashMap<>();
        if (role != AgentRole.WORKER || !config.hasProfiles()) {
            for (JsonNode event : relevantEvents) {
                promptEvents.add(event);
                promptCursors.add(event.path("cursor").asLong());
            }
            return new BatchRoutingPlan(promptEvents, promptCursors, autoRejected);
        }
        List<ModelProfile> hostProfiles = servableProfiles(provider.name());
        ModelProfile offerProfile = null;
        ModelProfile continuingProfile = null;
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
                if (offerProfile == null) {
                    offerProfile = winner.get();
                }
            } else if (!taskId.isEmpty()) {
                if (frame.has("accepted") || frame.has("cancellation") || frame.has("expired")) {
                    selectedProfiles.remove(taskId);
                    accumulatedUsage.remove(taskId);
                    dirty = true;
                } else {
                    String savedId = selectedProfiles.get(taskId);
                    if (savedId != null && continuingProfile == null) {
                        continuingProfile = config.profilesById().get(savedId);
                    }
                }
            }
            promptEvents.add(event);
            promptCursors.add(cursor);
        }
        if (dirty) {
            saveSidecar();
        }
        ModelProfile activeForPrompt = offerProfile != null ? offerProfile : continuingProfile;
        if (activeForPrompt != null) {
            provider.selectProfile(activeForPrompt);
        }
        return new BatchRoutingPlan(promptEvents, promptCursors, autoRejected);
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
        AgentProvider.Usage prev = accumulatedUsage.getOrDefault(
                taskId, new AgentProvider.Usage(0, 0));
        accumulatedUsage.put(taskId, prev.plus(deltaInput, deltaOutput));
        saveSidecar();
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
