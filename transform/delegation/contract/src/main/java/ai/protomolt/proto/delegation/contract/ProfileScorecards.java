package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.delegation.v1.CompletionAccepted;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.TagScorecard;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSettlement;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Timestamp;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Deterministically projects empirical {@link TagScorecard} metrics and task settlement
 * records ({@code profile_id}, concrete {@code model_used}, tokens, and wall time) from an
 * authoritative delegation {@link Transcript}.
 *
 * <p>Projection is pure and idempotent: replaying the same transcript over profiles that
 * already carry previously projected scores yields identical {@link ModelProfile} values
 * without double-counting across coordinator restarts.
 */
public final class ProfileScorecards {

    private ProfileScorecards() {
    }

    /** Task attempt coordinates for one settled delegation attempt. */
    public record AttemptRef(String taskId, int attempt, String workerId) {
        public AttemptRef {
            Objects.requireNonNull(taskId, "taskId");
            Objects.requireNonNull(workerId, "workerId");
        }
    }

    /** Token and wall-clock consumption recorded for one settled delegation attempt. */
    public record UsageMetrics(long inputTokens, long outputTokens, Duration wallTime) {
        public UsageMetrics {
            Objects.requireNonNull(wallTime, "wallTime");
        }
    }

    /** Authoritative settlement record for one task's latest attempt. */
    public record SettlementSummary(AttemptRef attemptRef, String profileId, String modelUsed,
                                    UsageMetrics metrics) {
        public SettlementSummary {
            Objects.requireNonNull(attemptRef, "attemptRef");
            Objects.requireNonNull(profileId, "profileId");
            Objects.requireNonNull(modelUsed, "modelUsed");
            Objects.requireNonNull(metrics, "metrics");
        }

        public String taskId() {
            return attemptRef.taskId();
        }

        public int attempt() {
            return attemptRef.attempt();
        }

        public String workerId() {
            return attemptRef.workerId();
        }

        public long inputTokens() {
            return metrics.inputTokens();
        }

        public long outputTokens() {
            return metrics.outputTokens();
        }

        public Duration wallTime() {
            return metrics.wallTime();
        }
    }

    /** Immutable result of projecting a transcript onto known model profiles. */
    public record Projection(Map<String, ModelProfile> profiles,
                             Map<String, SettlementSummary> settlementsByTask) {
        public Projection {
            profiles = Map.copyOf(Objects.requireNonNull(profiles, "profiles"));
            settlementsByTask = Map.copyOf(
                    Objects.requireNonNull(settlementsByTask, "settlementsByTask"));
        }
    }

    private static final class MutableTagScore {
        long accepted;
        long revised;
        long cancelled;
        long failed;
        long inputTokens;
        long outputTokens;
        Duration wallTime = Duration.ZERO;

        TagScorecard toProto() {
            return TagScorecard.newBuilder()
                    .setAccepted(accepted)
                    .setRevised(revised)
                    .setCancelled(cancelled)
                    .setFailed(failed)
                    .setInputTokens(inputTokens)
                    .setOutputTokens(outputTokens)
                    .setWallTime(com.google.protobuf.Duration.newBuilder()
                            .setSeconds(wallTime.getSeconds())
                            .setNanos(wallTime.getNano())
                            .build())
                    .build();
        }
    }

    private static final class WorkerAdvertised {
        final List<String> profileIds = new ArrayList<>();
        String provider = "";
        String model = "";
    }

    private static final class AttemptLedger {
        final AttemptRef ref;
        final List<String> tags;
        String profileId;
        String modelUsed = "";
        Instant startedAt;
        Duration settledWallTime = Duration.ZERO;
        long candidateInputTokens;
        long candidateOutputTokens;
        long committedInputTokens;
        long committedOutputTokens;

        AttemptLedger(AttemptRef ref, List<String> tags, String profileId, Instant startedAt) {
            this.ref = ref;
            this.tags = tags;
            this.profileId = profileId;
            this.startedAt = startedAt;
        }
    }

    private static final class ProjectionContext {
        final Map<String, ModelProfile> catalog = new LinkedHashMap<>();
        final Map<String, Map<String, MutableTagScore>> scores = new LinkedHashMap<>();
        final Map<String, WorkerAdvertised> workers = new HashMap<>();
        final Map<String, AttemptLedger> latestAttemptByTask = new LinkedHashMap<>();
        final Set<String> seenFrames = new HashSet<>();
        final Set<String> seenMessages = new HashSet<>();
    }

    /** Projects {@code transcript} onto {@code registeredProfiles}. */
    public static Projection project(Transcript transcript,
                                     Collection<ModelProfile> registeredProfiles) {
        Objects.requireNonNull(transcript, "transcript");
        Objects.requireNonNull(registeredProfiles, "registeredProfiles");

        ProjectionContext ctx = new ProjectionContext();
        for (ModelProfile profile : registeredProfiles) {
            ctx.catalog.put(profile.getProfileId(), profile.toBuilder().clearScore().build());
        }

        for (TranscriptEntry entry : transcript.getEntriesList()) {
            String frameId = entry.getLane() == Lane.LANE_WORKER
                    ? entry.getWorkerFrame().getFrameId()
                    : entry.getCoordinatorFrame().getFrameId();
            if (!ctx.seenFrames.add(frameId)) {
                continue;
            }
            if (entry.getLane() == Lane.LANE_WORKER) {
                applyWorkerFrame(ctx, entry.getWorkerId(), entry.getWorkerFrame());
            } else {
                applyCoordinatorFrame(ctx, entry.getWorkerId(), entry.getCoordinatorFrame());
            }
        }

        Map<String, ModelProfile> updatedProfiles = new LinkedHashMap<>();
        for (Map.Entry<String, ModelProfile> entry : ctx.catalog.entrySet()) {
            ModelProfile.Builder builder = entry.getValue().toBuilder().clearScore();
            Map<String, MutableTagScore> tagScores = ctx.scores.get(entry.getKey());
            if (tagScores != null) {
                tagScores.forEach((tag, mutable) -> {
                    if (WorkTags.isWorkTag(tag)) {
                        builder.putScore(tag, mutable.toProto());
                    }
                });
            }
            updatedProfiles.put(entry.getKey(), builder.build());
        }

        Map<String, SettlementSummary> settlements = new LinkedHashMap<>();
        for (AttemptLedger ledger : ctx.latestAttemptByTask.values()) {
            settlements.put(ledger.ref.taskId(), new SettlementSummary(
                    ledger.ref,
                    ledger.profileId,
                    ledger.modelUsed,
                    new UsageMetrics(ledger.committedInputTokens,
                            ledger.committedOutputTokens,
                            ledger.settledWallTime)));
        }
        return new Projection(updatedProfiles, settlements);
    }

    private static void applyWorkerFrame(
            ProjectionContext ctx, String workerId, DelegateRequest frame) {
        if (frame.hasHello()) {
            recordHello(workerId, frame.getHello(), ctx.catalog, ctx.workers);
            return;
        }
        AttemptLedger attempt = ctx.latestAttemptByTask.get(frame.getTaskId());
        // An older transcript can hold a message about a task that belongs to another worker.
        if (attempt == null || !attempt.ref.workerId().equals(workerId)) {
            return;
        }
        if (frame.hasSettlement()) {
            applyCandidateSettlement(attempt, frame.getSettlement());
        }
        switch (frame.getPayloadCase()) {
            case ACCEPT -> {
                attempt.startedAt = toInstant(frame.getSentAt());
                if (!frame.getAccept().getProfileId().isEmpty()) {
                    attempt.profileId = frame.getAccept().getProfileId();
                }
            }
            case REJECT, BLOCKED, FAILED -> settleTerminal(
                    attempt, toInstant(frame.getSentAt()), ctx.scores, OutcomeKind.FAILED);
            case TASK_MESSAGE -> applySettlementMessage(
                    attempt, frame.getTaskMessage(), ctx.scores, ctx.seenMessages);
            default -> {
            }
        }
    }

    private static void applyCoordinatorFrame(
            ProjectionContext ctx, String workerId, DelegateResponse frame) {
        switch (frame.getPayloadCase()) {
            case OFFER -> {
                TaskOffer offer = frame.getOffer();
                String profileId = resolveOfferProfile(
                        offer, ctx.workers.get(workerId), ctx.catalog);
                List<String> tags = WorkTags.parseSpec(offer.getSpec()).allWorkTags();
                AttemptLedger ledger = new AttemptLedger(
                        new AttemptRef(frame.getTaskId(), offer.getAttempt(), workerId),
                        tags, profileId, toInstant(frame.getSentAt()));
                ctx.latestAttemptByTask.put(frame.getTaskId(), ledger);
            }
            case REVISION_REQUESTED -> {
                AttemptLedger attempt = ctx.latestAttemptByTask.get(frame.getTaskId());
                if (attempt != null && !attempt.profileId.isEmpty()) {
                    for (String tag : attempt.tags) {
                        scoreFor(ctx.scores, attempt.profileId, tag).revised++;
                    }
                }
            }
            case ACCEPTED -> {
                AttemptLedger attempt = ctx.latestAttemptByTask.get(frame.getTaskId());
                if (attempt != null) {
                    CompletionAccepted accepted = frame.getAccepted();
                    if (attempt.profileId.isEmpty() && !accepted.getProfileId().isEmpty()) {
                        attempt.profileId = accepted.getProfileId();
                    }
                    if (attempt.modelUsed.isEmpty() && !accepted.getModelUsed().isEmpty()) {
                        attempt.modelUsed = accepted.getModelUsed();
                    }
                    settleTerminal(attempt, toInstant(frame.getSentAt()), ctx.scores,
                            OutcomeKind.ACCEPTED);
                }
            }
            case CANCELLATION -> {
                AttemptLedger attempt = ctx.latestAttemptByTask.get(frame.getTaskId());
                if (attempt != null) {
                    settleTerminal(attempt, toInstant(frame.getSentAt()), ctx.scores,
                            OutcomeKind.CANCELLED);
                }
            }
            case EXPIRED -> {
                AttemptLedger attempt = ctx.latestAttemptByTask.get(frame.getTaskId());
                if (attempt != null) {
                    settleTerminal(attempt, toInstant(frame.getSentAt()), ctx.scores,
                            OutcomeKind.FAILED);
                }
            }
            default -> {
            }
        }
    }

    private enum OutcomeKind {
        ACCEPTED,
        CANCELLED,
        FAILED
    }

    private static void settleTerminal(
            AttemptLedger attempt,
            Instant endedAt,
            Map<String, Map<String, MutableTagScore>> scores,
            OutcomeKind outcome) {
        Duration elapsed = elapsed(attempt.startedAt, endedAt);
        attempt.settledWallTime = elapsed;
        long deltaInput = Math.max(0L, attempt.candidateInputTokens - attempt.committedInputTokens);
        long deltaOutput = Math.max(0L,
                attempt.candidateOutputTokens - attempt.committedOutputTokens);
        attempt.committedInputTokens += deltaInput;
        attempt.committedOutputTokens += deltaOutput;
        if (attempt.profileId.isEmpty()) {
            return;
        }
        for (String tag : attempt.tags) {
            MutableTagScore score = scoreFor(scores, attempt.profileId, tag);
            switch (outcome) {
                case ACCEPTED -> score.accepted++;
                case CANCELLED -> score.cancelled++;
                case FAILED -> score.failed++;
            }
            score.inputTokens += deltaInput;
            score.outputTokens += deltaOutput;
            score.wallTime = score.wallTime.plus(elapsed);
        }
    }

    private static void applyCandidateSettlement(AttemptLedger attempt, TaskSettlement settlement) {
        if (!settlement.getProfileId().isEmpty() && attempt.profileId.isEmpty()) {
            attempt.profileId = settlement.getProfileId();
        }
        if (!settlement.getModelUsed().isEmpty()) {
            attempt.modelUsed = settlement.getModelUsed();
        }
        if (settlement.getInputTokens() > 0) {
            attempt.candidateInputTokens = settlement.getInputTokens();
        }
        if (settlement.getOutputTokens() > 0) {
            attempt.candidateOutputTokens = settlement.getOutputTokens();
        }
    }

    private static void applySettlementMessage(
            AttemptLedger attempt,
            TaskMessage message,
            Map<String, Map<String, MutableTagScore>> scores,
            Set<String> seenMessages) {
        if (!seenMessages.add(message.getMessageId())) {
            return;
        }
        TaskSettlement parsed = message.hasSettlement()
                ? message.getSettlement()
                : parseTextNote(message.getText());
        if (parsed == null) {
            return;
        }
        if (!parsed.getProfileId().isEmpty() && attempt.profileId.isEmpty()) {
            attempt.profileId = parsed.getProfileId();
        }
        if (!parsed.getModelUsed().isEmpty()) {
            attempt.modelUsed = parsed.getModelUsed();
        }
        long deltaInput = Math.max(0L, parsed.getInputTokens() - attempt.committedInputTokens);
        long deltaOutput = Math.max(0L, parsed.getOutputTokens() - attempt.committedOutputTokens);
        if (deltaInput == 0L && deltaOutput == 0L) {
            return;
        }
        attempt.committedInputTokens += deltaInput;
        attempt.committedOutputTokens += deltaOutput;
        if (!attempt.profileId.isEmpty()) {
            for (String tag : attempt.tags) {
                MutableTagScore score = scoreFor(scores, attempt.profileId, tag);
                score.inputTokens += deltaInput;
                score.outputTokens += deltaOutput;
            }
        }
    }

    /**
     * Zero-regex parser for settlement note text tokens such as
     * {@code tokens-spent: 1200 provider: cursor model: claude-4-sonnet} or
     * {@code profile: cursor-auto model_used: claude-4-sonnet input_tokens: 800 output_tokens: 400}.
     */
    static TaskSettlement parseTextNote(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        String profileId = "";
        String modelUsed = "";
        long inputTokens = 0L;
        long outputTokens = 0L;
        boolean matchedAny = false;
        List<String> tokens = splitWhitespace(text);
        for (int i = 0; i + 1 < tokens.size(); i++) {
            String key = tokens.get(i);
            String val = tokens.get(i + 1);
            switch (key) {
                case "profile:" -> {
                    profileId = val;
                    matchedAny = true;
                    i++;
                }
                case "model:", "model-used:", "model_used:" -> {
                    if (RoutingValidation.isModelIdentifier(val)) {
                        modelUsed = val;
                        matchedAny = true;
                    }
                    i++;
                }
                case "input-tokens:", "input_tokens:" -> {
                    long parsed = parseNonNegativeLong(val);
                    if (parsed >= 0) {
                        inputTokens = parsed;
                        matchedAny = true;
                    }
                    i++;
                }
                case "output-tokens:", "output_tokens:" -> {
                    long parsed = parseNonNegativeLong(val);
                    if (parsed >= 0) {
                        outputTokens = parsed;
                        matchedAny = true;
                    }
                    i++;
                }
                case "tokens-spent:" -> {
                    long parsed = parseNonNegativeLong(val);
                    if (parsed >= 0 && inputTokens == 0L && outputTokens == 0L) {
                        inputTokens = parsed;
                        matchedAny = true;
                    }
                    i++;
                }
                default -> {
                }
            }
        }
        if (!matchedAny) {
            return null;
        }
        return TaskSettlement.newBuilder()
                .setProfileId(profileId)
                .setModelUsed(modelUsed)
                .setInputTokens(inputTokens)
                .setOutputTokens(outputTokens)
                .build();
    }

    private static List<String> splitWhitespace(String text) {
        List<String> words = new ArrayList<>();
        int i = 0;
        int len = text.length();
        while (i < len) {
            while (i < len && Character.isWhitespace(text.charAt(i))) {
                i++;
            }
            int start = i;
            while (i < len && !Character.isWhitespace(text.charAt(i))) {
                i++;
            }
            if (start < i) {
                words.add(text.substring(start, i));
            }
        }
        return words;
    }

    private static long parseNonNegativeLong(String text) {
        if (text.isEmpty() || text.length() > 18) {
            return -1L;
        }
        long result = 0L;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < '0' || c > '9') {
                return -1L;
            }
            result = result * 10L + (c - '0');
        }
        return result;
    }

    private static void recordHello(String workerId, WorkerHello hello,
                                    Map<String, ModelProfile> catalog,
                                    Map<String, WorkerAdvertised> workers) {
        WorkerAdvertised advertised = new WorkerAdvertised();
        advertised.provider = hello.getProvider();
        advertised.model = hello.getModel();
        advertised.profileIds.addAll(hello.getProfileIdsList());
        for (ModelProfile inline : hello.getProfilesList()) {
            catalog.putIfAbsent(inline.getProfileId(), inline.toBuilder().clearScore().build());
            if (!advertised.profileIds.contains(inline.getProfileId())) {
                advertised.profileIds.add(inline.getProfileId());
            }
        }
        workers.put(workerId, advertised);
    }

    private static String resolveOfferProfile(TaskOffer offer,
                                              WorkerAdvertised worker,
                                              Map<String, ModelProfile> catalog) {
        if (!offer.getSelectedProfileId().isEmpty()) {
            return offer.getSelectedProfileId();
        }
        if (worker == null) {
            return "";
        }
        if (worker.profileIds.size() == 1) {
            return worker.profileIds.getFirst();
        }
        if (!worker.provider.isEmpty() && !worker.model.isEmpty()) {
            for (ModelProfile profile : catalog.values()) {
                if (worker.provider.equals(profile.getProvider())
                        && worker.model.equals(profile.getModelId())) {
                    return profile.getProfileId();
                }
            }
        }
        return "";
    }

    private static MutableTagScore scoreFor(
            Map<String, Map<String, MutableTagScore>> scores, String profileId, String tag) {
        return scores.computeIfAbsent(profileId, _ -> new LinkedHashMap<>())
                .computeIfAbsent(tag, _ -> new MutableTagScore());
    }

    private static Instant toInstant(Timestamp ts) {
        return Instant.ofEpochSecond(ts.getSeconds(), ts.getNanos());
    }

    private static Duration elapsed(Instant start, Instant end) {
        if (start == null || end == null || end.isBefore(start)) {
            return Duration.ZERO;
        }
        return Duration.between(start, end);
    }
}
