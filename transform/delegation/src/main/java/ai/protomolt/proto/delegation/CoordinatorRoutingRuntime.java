package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.contract.ProfileScorecards;
import ai.protomolt.proto.delegation.contract.RoutingEvaluator;
import ai.protomolt.proto.delegation.contract.RoutingOffers;
import ai.protomolt.proto.delegation.contract.RoutingPolicies;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingOffer;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.WorkerHello;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Package-private coordinator collaborator managing registered {@link ModelProfile}s, the
 * poster's compiled {@link RoutingPolicy}, empirical transcript scorecard projection,
 * cross-worker offer routing, and acceptance-time poster policy checks.
 *
 * <p>All reads and writes execute under {@link CoordinatorPublication#lock()}.
 */
final class CoordinatorRoutingRuntime {

    private static final Comparator<WorkerCandidate> CANDIDATE_ORDER = Comparator
            .comparingDouble((WorkerCandidate c) -> c.ranked().preferenceWeight()).reversed()
            .thenComparingDouble(c -> c.ranked().unitCost())
            .thenComparingDouble(c -> c.ranked().profile().getCostInput())
            .thenComparing(c -> c.ranked().profile().getCurrency())
            .thenComparing(c -> c.ranked().profile().getProfileId())
            .thenComparing(WorkerCandidate::workerId);

    record WorkerCandidate(String workerId, Session session,
                           RoutingEvaluator.RankedProfile ranked,
                           List<String> workerAllowedProfileIds) {
    }

    record SelectedTarget(Session session, String workerId, String selectedProfileId,
                          List<String> allowedProfileIds) {
    }

    private final CoordinatorPublication publication;
    private ModelProfileStore profileStore;
    private final Map<String, ModelProfile> catalog = new LinkedHashMap<>();
    private RoutingPolicies.CompiledPolicy posterPolicy = RoutingPolicies.empty();
    private long cachedVersion = -1L;
    private ProfileScorecards.Projection cachedProjection =
            new ProfileScorecards.Projection(Map.of(), Map.of());

    CoordinatorRoutingRuntime(CoordinatorPublication publication,
                              ModelProfileStore profileStore) {
        this.publication = Objects.requireNonNull(publication, "publication");
        this.profileStore = Objects.requireNonNull(profileStore, "profileStore");
        for (ModelProfile stored : profileStore.list()) {
            DelegationValidation.validate(stored);
            catalog.put(stored.getProfileId(), stored);
        }
    }

    void attachProfileStore(ModelProfileStore nextStore) {
        Objects.requireNonNull(nextStore, "profileStore");
        this.profileStore = nextStore;
        for (ModelProfile stored : nextStore.list()) {
            DelegationValidation.validate(stored);
            catalog.put(stored.getProfileId(), stored);
        }
        invalidateAndSync();
    }

    void registerProfile(ModelProfile profile) {
        Objects.requireNonNull(profile, "profile");
        DelegationValidation.validate(profile);
        catalog.put(profile.getProfileId(), profile);
        invalidateAndSync();
    }

    void registerProfiles(Collection<ModelProfile> profiles) {
        Objects.requireNonNull(profiles, "profiles");
        for (ModelProfile profile : profiles) {
            DelegationValidation.validate(profile);
            catalog.put(profile.getProfileId(), profile);
        }
        invalidateAndSync();
    }

    void setPosterPolicy(RoutingPolicy policy) {
        this.posterPolicy = RoutingPolicies.compile(Objects.requireNonNull(policy, "policy"));
    }

    RoutingPolicy posterPolicy() {
        return posterPolicy.source();
    }

    RoutingPolicies.CompiledPolicy compiledPosterPolicy() {
        return posterPolicy;
    }

    void recordWorkerProfiles(WorkerHello hello) {
        boolean added = false;
        for (ModelProfile inline : hello.getProfilesList()) {
            DelegationValidation.validate(inline);
            if (!catalog.containsKey(inline.getProfileId())) {
                catalog.put(inline.getProfileId(), inline.toBuilder().clearScore().build());
                added = true;
            }
        }
        if (added) {
            invalidateAndSync();
        }
    }

    List<ModelProfile> profiles() {
        return List.copyOf(currentProjection().profiles().values());
    }

    Optional<ModelProfile> profile(String profileId) {
        Objects.requireNonNull(profileId, "profileId");
        return Optional.ofNullable(currentProjection().profiles().get(profileId));
    }

    Optional<ProfileScorecards.SettlementSummary> settlement(String taskId) {
        Objects.requireNonNull(taskId, "taskId");
        return Optional.ofNullable(currentProjection().settlementsByTask().get(taskId));
    }

    /**
     * The worker's profiles: those its hello registers by id or inline, or, when it
     * registers none, every known profile matching the hello's provider and model.
     */
    List<ModelProfile> workerProfiles(Session session) {
        Map<String, ModelProfile> live = currentProjection().profiles();
        Map<String, ModelProfile> resolved = registeredProfiles(session, live);
        if (resolved.isEmpty()
                && !session.hello.getProvider().isEmpty()
                && !session.hello.getModel().isEmpty()) {
            for (ModelProfile candidate : live.values()) {
                if (session.hello.getProvider().equals(candidate.getProvider())
                        && session.hello.getModel().equals(candidate.getModelId())) {
                    resolved.put(candidate.getProfileId(), candidate);
                }
            }
        }
        return List.copyOf(resolved.values());
    }

    private static Map<String, ModelProfile> registeredProfiles(Session session,
            Map<String, ModelProfile> live) {
        Map<String, ModelProfile> resolved = new LinkedHashMap<>();
        for (String id : session.hello.getProfileIdsList()) {
            ModelProfile found = live.get(id);
            if (found != null) {
                resolved.put(id, found);
            }
        }
        for (ModelProfile inline : session.hello.getProfilesList()) {
            ModelProfile authoritative = live.get(inline.getProfileId());
            resolved.putIfAbsent(inline.getProfileId(),
                    authoritative != null ? authoritative : inline);
        }
        return resolved;
    }

    List<String> evaluateAllowedProfilesForWorker(Session session, TaskSpec spec,
                                                  Duration leaseDuration, int attempt) {
        List<ModelProfile> available = workerProfiles(session);
        if (available.isEmpty()) {
            return List.of();
        }
        RoutingOffer routingOffer = RoutingOffers.fromSpec(spec, leaseDuration, attempt);
        RoutingEvaluator.Evaluation eval = RoutingEvaluator.evaluate(
                posterPolicy, routingOffer, available);
        if (eval.eligible().isEmpty()) {
            throw new IllegalArgumentException("poster routing policy rejected worker '"
                    + session.workerId + "': " + eval.refusalSummary());
        }
        return eval.allowedProfileIds();
    }

    /**
     * Evaluates one worker's profiles for a new attempt under the given policy, or under
     * the poster policy when it is null. With {@code registeredOnly}, only the profiles
     * the hello registers by id or inline count, not a provider and model match. Returns
     * null when no profile counts, so no policy applies to the worker. Does not throw on
     * a refusal: the caller reads an empty {@code eligible} list.
     */
    RoutingEvaluator.Evaluation evaluateWorker(Session session, TaskSpec spec,
            Duration leaseDuration, int attempt, RoutingPolicies.CompiledPolicy policy,
            boolean registeredOnly) {
        List<ModelProfile> available = registeredOnly
                ? List.copyOf(registeredProfiles(session, currentProjection().profiles())
                        .values())
                : workerProfiles(session);
        if (available.isEmpty()) {
            return null;
        }
        return RoutingEvaluator.evaluate(policy != null ? policy : posterPolicy,
                RoutingOffers.fromSpec(spec, leaseDuration, attempt), available);
    }

    SelectedTarget selectWorkerAndProfile(TaskSpec spec, Duration leaseDuration, int attempt,
                                          RoutingPolicies.CompiledPolicy policyOverride) {
        RoutingPolicies.CompiledPolicy activePolicy = policyOverride != null
                ? policyOverride : posterPolicy;
        RoutingOffer routingOffer = RoutingOffers.fromSpec(spec, leaseDuration, attempt);
        List<WorkerCandidate> candidates = new ArrayList<>();
        List<String> diagnostics = new ArrayList<>();
        for (Session session : publication.state().sessions.values()) {
            if (!session.admitted || !session.connected) {
                continue;
            }
            List<ModelProfile> available = workerProfiles(session);
            if (available.isEmpty()) {
                diagnostics.add(session.workerId + ": registered no model profiles");
                continue;
            }
            RoutingEvaluator.Evaluation eval = RoutingEvaluator.evaluate(
                    activePolicy, routingOffer, available);
            if (eval.eligible().isEmpty()) {
                diagnostics.add(session.workerId + " (" + eval.refusalSummary() + ")");
                continue;
            }
            List<String> allowedIds = eval.allowedProfileIds();
            for (RoutingEvaluator.RankedProfile ranked : eval.eligible()) {
                candidates.add(new WorkerCandidate(
                        session.workerId, session, ranked, allowedIds));
            }
        }
        if (candidates.isEmpty()) {
            String detail = diagnostics.isEmpty()
                    ? "no connected workers are admitted"
                    : diagnostics.stream().collect(Collectors.joining("; "));
            throw new IllegalArgumentException(
                    "no connected worker satisfies routing policy: " + detail);
        }
        candidates.sort(CANDIDATE_ORDER);
        WorkerCandidate winner = candidates.getFirst();
        return new SelectedTarget(
                winner.session(),
                winner.workerId(),
                winner.ranked().profile().getProfileId(),
                winner.workerAllowedProfileIds());
    }

    /**
     * Checks a worker's acceptance against the policy its offer was made under: the per-call
     * policy recorded on the offer, otherwise the coordinator policy. Throws when the bid is
     * not one the offer allows, the worker does not register it, or that policy refuses it.
     */
    void verifyAcceptance(Session session, TaskRuntime task, TaskAccept accept) {
        String bidProfileId = accept.getProfileId();
        List<String> offerAllowed = task.offer.getAllowedProfileIdsList();
        if (!bidProfileId.isEmpty() && !offerAllowed.isEmpty()
                && !offerAllowed.contains(bidProfileId)) {
            throw new IllegalArgumentException("profile '" + bidProfileId
                    + "' is not among the offer's allowed profiles " + offerAllowed);
        }
        if (bidProfileId.isEmpty() && !offerAllowed.isEmpty()) {
            throw new IllegalArgumentException(
                    "acceptance must name one of the offer's allowed profiles " + offerAllowed);
        }
        RoutingPolicies.CompiledPolicy activePolicy = task.offer.hasRoutingPolicy()
                ? RoutingPolicies.compile(task.offer.getRoutingPolicy()) : posterPolicy;
        boolean mustCheckPolicy = !activePolicy.rules().isEmpty() || !bidProfileId.isEmpty();
        if (!mustCheckPolicy) {
            return;
        }
        List<ModelProfile> available = workerProfiles(session);
        if (!bidProfileId.isEmpty()
                && available.stream().noneMatch(p -> p.getProfileId().equals(bidProfileId))) {
            throw new IllegalArgumentException("worker '" + session.workerId
                    + "' did not register profile '" + bidProfileId + "'");
        }
        if (available.isEmpty()) {
            throw new IllegalArgumentException("poster routing policy requires a registered "
                    + "ModelProfile on worker '" + session.workerId + "'");
        }
        RoutingOffer routingOffer = RoutingOffers.fromOffer(task.offer);
        RoutingEvaluator.Evaluation eval = RoutingEvaluator.evaluate(
                activePolicy, routingOffer, available);
        if (!bidProfileId.isEmpty()) {
            if (!eval.allows(bidProfileId)) {
                throw new IllegalArgumentException("poster routing policy rejected profile '"
                        + bidProfileId + "': " + eval.refusalSummary());
            }
        } else if (eval.eligible().isEmpty()) {
            throw new IllegalArgumentException("poster routing policy rejected worker '"
                    + session.workerId + "': " + eval.refusalSummary());
        }
    }

    void syncPersistedProfiles() {
        cachedVersion = -1L;
        ProfileScorecards.Projection projected = currentProjection();
        for (ModelProfile updated : projected.profiles().values()) {
            profileStore.save(updated);
        }
    }

    private void invalidateAndSync() {
        syncPersistedProfiles();
    }

    private ProfileScorecards.Projection currentProjection() {
        DelegationCoordinatorState state = publication.state();
        if (cachedVersion == state.transcriptVersion) {
            return cachedProjection;
        }
        cachedProjection = ProfileScorecards.project(
                state.transcriptBuilder().build(), catalog.values());
        cachedVersion = state.transcriptVersion;
        return cachedProjection;
    }
}
