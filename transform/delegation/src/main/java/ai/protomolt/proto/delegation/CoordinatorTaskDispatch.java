package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.InitialOffer;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.RoutedOffer;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.contract.RoutingEvaluator;
import ai.protomolt.proto.delegation.contract.RoutingPolicies;
import ai.protomolt.proto.delegation.contract.RoutingRuleException;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.Cancellation;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.util.JsonFormat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Coordinator-initiated task dispatch and contract queries: offering new or resumed task
 * attempts, idempotent start-bound {@code offerOnce} admission, attempt cancellation,
 * non-transitioning coordinator task messages, and deliverable contract type inspection.
 */
final class CoordinatorTaskDispatch {

    private static final System.Logger LOG =
            System.getLogger(InProcessDelegationCoordinator.class.getName());
    private static final int MAX_WORKER_ID_LENGTH = 128;
    private static final int CANONICAL_UUID_LENGTH = 36;

    private final CoordinatorPublication publication;
    private final CoordinatorLeaseSchedule leaseSchedule;
    private final CoordinatorRoutingRuntime routing;

    CoordinatorTaskDispatch(CoordinatorPublication publication,
            CoordinatorLeaseSchedule leaseSchedule,
            CoordinatorRoutingRuntime routing) {
        this.publication = Objects.requireNonNull(publication, "publication");
        this.leaseSchedule = Objects.requireNonNull(leaseSchedule, "leaseSchedule");
        this.routing = Objects.requireNonNull(routing, "routing");
    }

    /** Terms of a policy-routed offer across connected workers. */
    record RouteRequest(String taskId, TaskSpec spec, Duration leaseDuration,
                        CheckpointReference resumeFrom, RoutingPolicy policyOverride) {
        RouteRequest {
            Objects.requireNonNull(taskId, "taskId");
            Objects.requireNonNull(spec, "spec");
            Objects.requireNonNull(leaseDuration, "leaseDuration");
        }
    }

    /** Envelope carrying the payload of one coordinator-to-worker task message. */
    record OutboundMessage(String taskId, TaskMessageKind kind, String text,
            String replyTo, List<ArtifactReference> artifacts) {
        OutboundMessage {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(text, "text");
            Objects.requireNonNull(artifacts, "artifacts");
        }
    }

    private record OfferTarget(Session session, String workerId, String taskId,
            TaskRuntime existing, int attempt) {
    }

    private record OfferTerms(TaskSpec spec, Duration leaseDuration,
            CheckpointReference resumeFrom, String startBindingSha256,
            Predicate<TaskOffer> matchesStartBinding, RoutingPolicy routingPolicy) {
    }

    private record ProfileSelection(String selectedProfileId, List<String> allowedProfileIds) {
        static final ProfileSelection NONE = new ProfileSelection("", List.of());
    }

    /** Offers a new task attempt with an optional checkpoint from a prior attempt. */
    TaskOffer offer(String workerId, String taskId, TaskSpec spec,
            Duration leaseDuration, CheckpointReference resumeFrom) {
        Objects.requireNonNull(spec, "spec");
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("leaseDuration must be positive");
        }
        // A contract is linked here rather than at the first candidate: an offer naming a
        // type its own descriptor set does not declare is refused while the caller is still
        // holding it, and the schema every worker reads is rendered onto the offered spec.
        TaskSpec offeredSpec = DeliverableContracts.rendered(spec);
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            Session session = state.requireAdmittedSession(workerId);
            TaskRuntime existing = state.tasks.get(taskId);
            if (existing != null && !existing.attemptTerminal()) {
                throw new IllegalStateException("task already has an open attempt");
            }
            int attempt = existing == null ? 1 : existing.attempt + 1;
            List<String> allowedProfiles = routing.evaluateAllowedProfilesForWorker(
                    session, offeredSpec, leaseDuration, attempt);
            return commitOffer(
                    new OfferTarget(session, workerId, taskId, existing, attempt),
                    new OfferTerms(offeredSpec, leaseDuration, resumeFrom, "", null, null),
                    new ProfileSelection("", allowedProfiles));
        } finally {
            publication.lock().unlock();
        }
    }

    /** Selects the best connected worker and profile by routing policy and emits the offer. */
    RoutedOffer routeOffer(RouteRequest request) {
        if (request.leaseDuration().isZero() || request.leaseDuration().isNegative()) {
            throw new IllegalArgumentException("leaseDuration must be positive");
        }
        RoutingPolicies.CompiledPolicy override = request.policyOverride() == null
                ? null
                : RoutingPolicies.compile(request.policyOverride());
        TaskSpec offeredSpec = DeliverableContracts.rendered(request.spec());
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            TaskRuntime existing = state.tasks.get(request.taskId());
            if (existing != null && !existing.attemptTerminal()) {
                throw new IllegalStateException("task already has an open attempt");
            }
            int attempt = existing == null ? 1 : existing.attempt + 1;
            CoordinatorRoutingRuntime.SelectedTarget selected = routing.selectWorkerAndProfile(
                    offeredSpec, request.leaseDuration(), attempt, override);
            TaskOffer emitted = commitOffer(
                    new OfferTarget(selected.session(), selected.workerId(),
                            request.taskId(), existing, attempt),
                    new OfferTerms(offeredSpec, request.leaseDuration(),
                            request.resumeFrom(), "", null, request.policyOverride()),
                    new ProfileSelection(
                            selected.selectedProfileId(), selected.allowedProfileIds()));
            return new RoutedOffer(selected.workerId(), selected.selectedProfileId(), emitted);
        } finally {
            publication.lock().unlock();
        }
    }

    /** Creates or replays the single start-bound first offer for a caller-persisted task UUID. */
    TaskOffer offerOnce(String workerId, String taskId,
            Predicate<TaskOffer> matchesCommitted, Supplier<InitialOffer> newOffer) {
        if (workerId == null || workerId.length() > MAX_WORKER_ID_LENGTH
                || !Formats.isSlug(workerId)) {
            throw new IllegalArgumentException("workerId must be a lowercase slug");
        }
        if (taskId == null || !Formats.isUuid(taskId) || !isLowercaseUuidAlphabet(taskId)) {
            throw new IllegalArgumentException("taskId must be a canonical lowercase UUID");
        }
        Objects.requireNonNull(matchesCommitted, "matchesCommitted");
        Objects.requireNonNull(newOffer, "newOffer");
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            TranscriptEntry firstOffer = findFirstOffer(state, taskId);
            if (firstOffer != null) {
                TaskOffer committed = firstOffer.getCoordinatorFrame().getOffer();
                if (!firstOffer.getWorkerId().equals(workerId) || committed.getAttempt() != 1
                        || !Formats.isSha256Hex(committed.getStartBindingSha256())
                        || !matchesCommitted.test(committed)) {
                    throw new TaskStartConflictException(
                            "task UUID already has a different first offer");
                }
                return committed;
            }
            // A task with no first offer is not an unused UUID. In particular, do
            // not adopt a generic or otherwise malformed historical task record.
            if (isTaskIdInUse(state, taskId)) {
                throw new TaskStartConflictException("task UUID is already in use");
            }
            Session session;
            try {
                session = state.requireAdmittedSession(workerId);
            } catch (IllegalStateException unavailable) {
                throw new TaskStartAdmissionException(
                        "worker is not currently admitted and connected", unavailable);
            }
            InitialOffer initial = Objects.requireNonNull(newOffer.get(),
                    "newOffer returned null");
            if (initial.leaseDuration().isZero() || initial.leaseDuration().isNegative()) {
                throw new IllegalArgumentException("leaseDuration must be positive");
            }
            if (!Formats.isSha256Hex(initial.startBindingSha256())) {
                throw new IllegalArgumentException(
                        "start binding must be a lowercase SHA-256 digest");
            }
            TaskSpec rendered = DeliverableContracts.rendered(initial.spec());
            DelegationValidation.validate(rendered);
            return commitOffer(
                    new OfferTarget(session, workerId, taskId, null, 1),
                    new OfferTerms(rendered, initial.leaseDuration(), null,
                            initial.startBindingSha256(), matchesCommitted, null),
                    ProfileSelection.NONE);
        } finally {
            publication.lock().unlock();
        }
    }

    /**
     * Re-offers a task whose lease just expired, from the latest checkpoint the expired
     * attempt recorded. Logs why when the task stays expired for good: the attempt's
     * latest resume token was reported by an earlier attempt of the task (no new
     * progress, INFO), or the next attempt would pass
     * {@link DelegationValidation#MAX_ATTEMPT} (WARNING). An attempt that recorded no
     * checkpoint stays expired without a log line. Otherwise see {@link #reoffer}.
     * Callers hold the coordinator monitor.
     */
    void reofferExpiredAttempt(TaskRuntime task) {
        if (task.phase != DelegationReducer.Phase.EXPIRED) {
            return;
        }
        CheckpointReference resume = newProgress(task, true);
        if (resume != null) {
            reoffer(task, resume);
        }
    }

    /**
     * Re-offers each of one worker's expired attempts that recorded new progress, when the
     * worker's stream comes up. A task that stays expired for good is skipped without
     * another log line: its reason was logged when its lease expired. Each task is decided
     * on its own, so one task's expected refusal neither fails the worker's session nor
     * holds back its other tasks. Callers hold the coordinator monitor.
     */
    void reofferExpiredAttempts(Session session) {
        List<PendingReoffer> pending = new ArrayList<>();
        for (TaskRuntime task : publication.state().tasks.values()) {
            if (session.workerId.equals(task.workerId)
                    && task.phase == DelegationReducer.Phase.EXPIRED) {
                CheckpointReference resume = newProgress(task, false);
                if (resume != null) {
                    pending.add(new PendingReoffer(task, resume));
                }
            }
        }
        for (PendingReoffer reoffer : pending) {
            reoffer(reoffer.task(), reoffer.resume());
        }
    }

    private record PendingReoffer(TaskRuntime task, CheckpointReference resume) {
    }

    /**
     * The expired attempt's latest checkpoint when it is new progress the task may be
     * re-offered from, otherwise null. Reads the checkpoint index, never the transcript.
     */
    private CheckpointReference newProgress(TaskRuntime task, boolean log) {
        CheckpointIndex checkpoints = publication.state().checkpoints;
        CheckpointReference latest = checkpoints.latest(task.taskId, task.attempt);
        if (latest == null) {
            return null;
        }
        if (checkpoints.reportedBefore(task.taskId, latest)) {
            if (log) {
                LOG.log(System.Logger.Level.INFO, "Task " + task.taskId
                        + " stays expired after attempt " + task.attempt
                        + ": its latest resume token " + latest.getResumeToken()
                        + " was already reported by an earlier attempt, so it made no new"
                        + " progress to resume from");
            }
            return null;
        }
        if (task.attempt >= DelegationValidation.MAX_ATTEMPT) {
            if (log) {
                LOG.log(System.Logger.Level.WARNING, "Task " + task.taskId
                        + " stays expired after attempt " + task.attempt
                        + ": a re-offer would pass the attempt limit of "
                        + DelegationValidation.MAX_ATTEMPT);
            }
            return null;
        }
        return latest;
    }

    /**
     * Offers an expired task's next attempt to the same worker, resuming from
     * {@code resume}, under the routing the task was offered under: the poster's per-call
     * policy recorded on the offer, otherwise the coordinator policy, evaluated again for
     * the next attempt. A routed task gets the worker's top-ranked profile again, and only
     * from profiles the worker registers in its hello by id or inline; a match by provider
     * and model alone does not count. The task stays expired, with a WARNING, when the
     * policy admits none of the worker's profiles for the next attempt, one of its rules
     * cannot be evaluated for that attempt, or a routed task's worker registers no profile,
     * and silently while the worker's stream is down: its next hello tries again. Any other
     * failure propagates. Callers hold the coordinator monitor.
     */
    private void reoffer(TaskRuntime task, CheckpointReference resume) {
        DelegationCoordinatorState state = publication.state();
        Session session = state.sessions.get(task.workerId);
        if (session == null || !session.admitted || !session.connected) {
            return;
        }
        state.requireOpen();
        TaskOffer expired = task.offer;
        TaskSpec spec = expired.getSpec();
        Duration lease = Duration.ofSeconds(expired.getLeaseDuration().getSeconds(),
                expired.getLeaseDuration().getNanos());
        int attempt = task.attempt + 1;
        boolean routed = !expired.getSelectedProfileId().isEmpty();
        RoutingPolicy recorded = expired.hasRoutingPolicy() ? expired.getRoutingPolicy() : null;
        RoutingEvaluator.Evaluation evaluation;
        try {
            evaluation = routing.evaluateWorker(session, spec, lease, attempt,
                    recorded == null ? null : RoutingPolicies.compile(recorded), routed);
        } catch (RoutingRuleException ruleFailure) {
            LOG.log(System.Logger.Level.WARNING, "Task " + task.taskId
                    + " stays expired after attempt " + task.attempt
                    + ": a routing rule could not be evaluated for attempt " + attempt,
                    ruleFailure);
            return;
        }
        ProfileSelection selection = ProfileSelection.NONE;
        if (evaluation != null) {
            if (evaluation.eligible().isEmpty()) {
                LOG.log(System.Logger.Level.WARNING, "Task " + task.taskId
                        + " stays expired after attempt " + task.attempt
                        + ": the routing policy admits no profile of worker " + task.workerId
                        + " for attempt " + attempt + ": " + evaluation.refusalSummary());
                return;
            }
            String selected = routed ? evaluation.winner().orElseThrow().getProfileId() : "";
            selection = new ProfileSelection(selected, evaluation.allowedProfileIds());
        } else if (routed) {
            LOG.log(System.Logger.Level.WARNING, "Task " + task.taskId
                    + " stays expired after attempt " + task.attempt
                    + ": it was routed to a profile, and worker " + task.workerId
                    + " now registers no profile to route attempt " + attempt + " to");
            return;
        }
        commitOffer(new OfferTarget(session, task.workerId, task.taskId, task, attempt),
                new OfferTerms(spec, lease, resume, "", null, recorded),
                selection);
    }

    /** Sends a non-transitioning task message from the coordinator to an admitted worker. */
    TaskMessage sendMessage(String workerId, OutboundMessage content) {
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            Session session = state.requireAdmittedWorker(workerId);
            state.requireTask(content.taskId());
            TaskMessage message = TaskMessage.newBuilder()
                    .setMessageId(UUID.randomUUID().toString())
                    .setSender(DelegationValidation.COORDINATOR)
                    .setRecipient(workerId)
                    .setTaskId(content.taskId())
                    .setKind(content.kind())
                    .setReplyTo(content.replyTo() == null ? "" : content.replyTo())
                    .setText(content.text())
                    .addAllArtifacts(content.artifacts())
                    .setSentAt(DelegationTimes.toTimestamp(publication.clock().instant()))
                    .build();
            // Messages sequence in the task's attempt-0 scope on both lanes.
            publication.emit(session, content.taskId(), 0,
                    DelegateResponse.newBuilder().setTaskMessage(message));
            return message;
        } finally {
            publication.lock().unlock();
        }
    }

    /** Cancels the current offer, lease, or candidate attempt. */
    void cancel(String taskId, String reason) {
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            TaskRuntime task = state.requireTask(taskId);
            if (task.phase != DelegationReducer.Phase.OFFERED
                    && task.phase != DelegationReducer.Phase.LEASED
                    && task.phase != DelegationReducer.Phase.CANDIDATE) {
                throw new IllegalStateException("task has no open attempt to cancel");
            }
            Cancellation cancellation = Cancellation.newBuilder()
                    .setAttempt(task.attempt)
                    .setReason(reason)
                    .build();
            publication.emit(state.requireAdmittedWorker(task.workerId), task.taskId,
                    task.attempt,
                    DelegateResponse.newBuilder().setCancellation(cancellation), () -> {
                        task.phase = DelegationReducer.Phase.CANCELLED;
                        task.leaseGeneration++;
                    });
        } finally {
            publication.lock().unlock();
        }
    }

    /** Builds a proto3 JSON type registry over every distinct offered deliverable type. */
    JsonFormat.TypeRegistry deliverableTypes() {
        List<Descriptor> types = new ArrayList<>();
        Set<String> named = new HashSet<>();
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            for (TaskRuntime task : state.tasks.values()) {
                if (task.offer == null || !task.offer.getSpec().hasContract()) {
                    continue;
                }
                try {
                    Descriptor type = DeliverableContracts
                            .compile(task.offer.getSpec().getContract()).descriptor();
                    if (named.add(type.getFullName())) {
                        types.add(type);
                    }
                } catch (IllegalArgumentException e) {
                    // A contract that does not link names no resolvable type.
                }
            }
        } finally {
            publication.lock().unlock();
        }
        return JsonFormat.TypeRegistry.newBuilder().add(types).build();
    }

    /** Returns the current offer's deliverable contract for one task, when declared. */
    Optional<DeliverableContract> deliverableContract(String taskId) {
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            TaskRuntime task = state.tasks.get(taskId);
            if (task == null || task.offer == null || !task.offer.getSpec().hasContract()) {
                return Optional.empty();
            }
            return Optional.of(task.offer.getSpec().getContract());
        } finally {
            publication.lock().unlock();
        }
    }

    private TaskOffer commitOffer(OfferTarget target, OfferTerms terms,
                                  ProfileSelection selection) {
        Instant expiry = publication.clock().instant().plus(terms.leaseDuration());
        TaskOffer.Builder offerBuilder = TaskOffer.newBuilder()
                .setAttempt(target.attempt())
                .setSpec(terms.spec())
                .setLeaseDuration(DelegationTimes.toProtoDuration(terms.leaseDuration()))
                .setExpiresAt(DelegationTimes.toTimestamp(expiry));
        if (terms.resumeFrom() != null) {
            offerBuilder.setResumeFrom(terms.resumeFrom());
        }
        if (!terms.startBindingSha256().isEmpty()) {
            offerBuilder.setStartBindingSha256(terms.startBindingSha256());
        }
        if (!selection.selectedProfileId().isEmpty()) {
            offerBuilder.setSelectedProfileId(selection.selectedProfileId());
        }
        if (!selection.allowedProfileIds().isEmpty()) {
            offerBuilder.addAllAllowedProfileIds(selection.allowedProfileIds());
        }
        if (terms.routingPolicy() != null) {
            offerBuilder.setRoutingPolicy(terms.routingPolicy());
        }
        TaskOffer offer = offerBuilder.build();
        DelegationValidation.validate(offer);
        if (terms.matchesStartBinding() != null && !terms.matchesStartBinding().test(offer)) {
            throw new IllegalArgumentException("new offer does not match its start binding");
        }
        TaskRuntime task = target.existing() == null
                ? new TaskRuntime(target.taskId())
                : target.existing();
        publication.emit(target.session(), target.taskId(), target.attempt(),
                DelegateResponse.newBuilder().setOffer(offer), () -> {
                    task.workerId = target.workerId();
                    task.attempt = target.attempt();
                    task.offer = offer;
                    task.acceptedProfileId = selection.selectedProfileId();
                    task.latestModelUsed = "";
                    task.phase = DelegationReducer.Phase.OFFERED;
                    task.expiry = expiry;
                    task.leaseGeneration++;
                    publication.state().tasks.put(target.taskId(), task);
                });
        leaseSchedule.scheduleExpiry(target.taskId(), target.attempt(),
                task.leaseGeneration, expiry);
        return offer;
    }

    private static TranscriptEntry findFirstOffer(DelegationCoordinatorState state,
            String taskId) {
        for (TranscriptEntry entry : state.entries) {
            if (entry.hasCoordinatorFrame()
                    && entry.getCoordinatorFrame().getTaskId().equals(taskId)
                    && entry.getCoordinatorFrame().hasOffer()) {
                return entry;
            }
        }
        return null;
    }

    private static boolean isTaskIdInUse(DelegationCoordinatorState state, String taskId) {
        return state.tasks.containsKey(taskId) || state.entries.stream().anyMatch(entry ->
                (entry.hasCoordinatorFrame()
                        && entry.getCoordinatorFrame().getTaskId().equals(taskId))
                || (entry.hasWorkerFrame()
                        && entry.getWorkerFrame().getTaskId().equals(taskId)));
    }

    /**
     * Checks lowercase hex or dash characters with the canonical dashed-UUID length. Combined
     * with {@link Formats#isUuid} (whose hex alphabet is case-insensitive) this enforces the
     * canonical lowercase dashed representation.
     */
    private static boolean isLowercaseUuidAlphabet(String value) {
        if (value.length() != CANONICAL_UUID_LENGTH) {
            return false;
        }
        for (int i = 0; i < CANONICAL_UUID_LENGTH; i++) {
            char c = value.charAt(i);
            if ((c < '0' || c > '9') && (c < 'a' || c > 'f') && c != '-') {
                return false;
            }
        }
        return true;
    }
}
