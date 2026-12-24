package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.InitialOffer;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.RoutedOffer;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.contract.RoutingPolicies;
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
                        CheckpointReference resumeFrom, RoutingPolicy policyOverride,
                        String startBindingSha256) {
        RouteRequest {
            Objects.requireNonNull(taskId, "taskId");
            Objects.requireNonNull(spec, "spec");
            Objects.requireNonNull(leaseDuration, "leaseDuration");
            startBindingSha256 = startBindingSha256 == null ? "" : startBindingSha256;
        }

        RouteRequest(String taskId, TaskSpec spec, Duration leaseDuration,
                     CheckpointReference resumeFrom, RoutingPolicy policyOverride) {
            this(taskId, spec, leaseDuration, resumeFrom, policyOverride, "");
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
            Predicate<TaskOffer> matchesStartBinding, RoutingPolicy routingPolicyOverride) {
    }

    private record ProfileSelection(String selectedProfileId, List<String> allowedProfileIds) {
        static final ProfileSelection NONE = new ProfileSelection("", List.of());
    }

    /** Offers a new task attempt with an optional checkpoint from a prior attempt. */
    TaskOffer offer(String workerId, String taskId, TaskSpec spec,
            Duration leaseDuration, CheckpointReference resumeFrom) {
        return offer(workerId, taskId, spec, leaseDuration, resumeFrom, "");
    }

    /**
     * Offers a new task attempt with an optional start binding recorded atomically inside the
     * authoritative {@code TaskOffer} transcript entry. When {@code startBindingSha256} is
     * non-empty and {@code resumeFrom} is null, a matching committed first offer for
     * {@code taskId} is replayed without creating a duplicate task, while a mismatched first
     * offer fails closed with {@link TaskStartConflictException}.
     */
    TaskOffer offer(String workerId, String taskId, TaskSpec spec,
            Duration leaseDuration, CheckpointReference resumeFrom, String startBindingSha256) {
        Objects.requireNonNull(spec, "spec");
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("leaseDuration must be positive");
        }
        String binding = startBindingSha256 == null ? "" : startBindingSha256;
        if (!binding.isEmpty() && !Formats.isSha256Hex(binding)) {
            throw new IllegalArgumentException(
                    "start binding must be a lowercase SHA-256 digest");
        }
        // A contract is linked here rather than at the first candidate: an offer naming a
        // type its own descriptor set does not declare is refused while the caller is still
        // holding it, and the schema every worker reads is rendered onto the offered spec.
        TaskSpec offeredSpec = DeliverableContracts.rendered(spec);
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            if (!binding.isEmpty() && resumeFrom == null) {
                TranscriptEntry firstOffer = findFirstOffer(state, taskId);
                if (firstOffer != null) {
                    TaskOffer committed = firstOffer.getCoordinatorFrame().getOffer();
                    if (firstOffer.getWorkerId().equals(workerId)
                            && committed.getAttempt() == 1
                            && committed.getStartBindingSha256().equals(binding)) {
                        return committed;
                    }
                    throw new TaskStartConflictException(
                            "task UUID already has a different committed offer");
                }
            }
            TaskRuntime existing = state.tasks.get(taskId);
            requireNoOpenAttempt(existing);
            if (resumeFrom != null) {
                state.requireRecorded(taskId, resumeFrom);
            }
            Session session = state.requireAdmittedSession(workerId);
            int attempt = existing == null ? 1 : existing.attempt + 1;
            List<String> allowedProfiles = routing.evaluateAllowedProfilesForWorker(
                    session, offeredSpec, leaseDuration, attempt);
            return commitOffer(
                    new OfferTarget(session, workerId, taskId, existing, attempt),
                    new OfferTerms(offeredSpec, leaseDuration, resumeFrom, binding, null, null),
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
        String binding = request.startBindingSha256();
        if (!binding.isEmpty() && !Formats.isSha256Hex(binding)) {
            throw new IllegalArgumentException(
                    "start binding must be a lowercase SHA-256 digest");
        }
        RoutingPolicies.CompiledPolicy override = request.policyOverride() == null
                ? null
                : RoutingPolicies.compile(request.policyOverride());
        TaskSpec offeredSpec = DeliverableContracts.rendered(request.spec());
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            if (!binding.isEmpty() && request.resumeFrom() == null) {
                TranscriptEntry firstOffer = findFirstOffer(state, request.taskId());
                if (firstOffer != null) {
                    TaskOffer committed = firstOffer.getCoordinatorFrame().getOffer();
                    if (committed.getAttempt() == 1
                            && committed.getStartBindingSha256().equals(binding)) {
                        return new RoutedOffer(firstOffer.getWorkerId(),
                                committed.getSelectedProfileId(), committed);
                    }
                    throw new TaskStartConflictException(
                            "task UUID already has a different committed routed offer");
                }
            }
            TaskRuntime existing = state.tasks.get(request.taskId());
            requireNoOpenAttempt(existing);
            if (request.resumeFrom() != null) {
                state.requireRecorded(request.taskId(), request.resumeFrom());
            }
            int attempt = existing == null ? 1 : existing.attempt + 1;
            CoordinatorRoutingRuntime.SelectedTarget selected = routing.selectWorkerAndProfile(
                    offeredSpec, request.leaseDuration(), attempt, override);
            TaskOffer emitted = commitOffer(
                    new OfferTarget(selected.session(), selected.workerId(),
                            request.taskId(), existing, attempt),
                    new OfferTerms(offeredSpec, request.leaseDuration(),
                            request.resumeFrom(), binding, null, request.policyOverride()),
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

    /** Sends a non-transitioning task message from the coordinator to the task's worker. */
    TaskMessage sendMessage(String workerId, OutboundMessage content) {
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            // A worker that lost the task can also be refused admission. Losing the task lasts.
            state.requireTask(content.taskId()).requireAssignedTo(workerId);
            Session session = state.requireAdmittedWorker(workerId);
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

    /**
     * Refuses an offer that lost to the attempt already open, or that comes after the task was
     * accepted. The first offer committed under the coordinator lock wins, whether a poster or the
     * automatic re-offer committed it, and the refusal names that attempt. It does not depend on
     * the offer's worker, so it comes before any check of that worker.
     */
    private static void requireNoOpenAttempt(TaskRuntime existing) {
        if (existing == null || existing.attemptTerminal()) {
            return;
        }
        throw new TaskMovedOnException(existing.phase == DelegationReducer.Phase.ACCEPTED
                ? "task is accepted: attempt " + existing.attempt + " of worker '"
                        + existing.workerId + "'"
                : "task already has an open attempt: attempt " + existing.attempt
                        + " with worker '" + existing.workerId + "'");
    }

    /**
     * Cancels the current offer, lease, or candidate attempt. An expired
     * attempt can also be cancelled: that holds the task so an automatic
     * re-offer never resumes it, until a poster offers it explicitly.
     */
    void cancel(String taskId, String reason) {
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            TaskRuntime task = state.requireTask(taskId);
            if (task.phase != DelegationReducer.Phase.OFFERED
                    && task.phase != DelegationReducer.Phase.LEASED
                    && task.phase != DelegationReducer.Phase.CANDIDATE
                    && task.phase != DelegationReducer.Phase.EXPIRED) {
                throw new TaskMovedOnException("task has no open attempt to cancel: it is "
                        + task.phase + " on attempt " + task.attempt);
            }
            Cancellation cancellation = Cancellation.newBuilder()
                    .setAttempt(task.attempt)
                    .setReason(reason)
                    .build();
            publication.emit(state.workerOf(task), task.taskId, task.attempt,
                    DelegateResponse.newBuilder().setCancellation(cancellation), () -> {
                        task.phase = DelegationReducer.Phase.CANCELLED;
                        task.leaseGeneration++;
                    });
            leaseSchedule.wakeTimers();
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
            if (state.closed) {
                throw new IllegalStateException("coordinator is closed");
            }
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

    /**
     * Automatically re-offers an expired task attempt from its latest valid checkpoint while
     * the caller already holds the coordinator monitor.
     */
    TaskOffer reofferFromCheckpoint(TaskRuntime existing, Session targetSession,
                                    Duration leaseDuration, CheckpointReference resumeFrom,
                                    String selectedProfileId, List<String> allowedProfileIds) {
        int nextAttempt = existing.attempt + 1;
        RoutingPolicy persistedPolicy = existing.offer.hasRoutingPolicy()
                ? existing.offer.getRoutingPolicy() : null;
        return commitOffer(
                new OfferTarget(targetSession, targetSession.workerId,
                        existing.taskId, existing, nextAttempt),
                new OfferTerms(existing.offer.getSpec(), leaseDuration, resumeFrom, "", null,
                        persistedPolicy),
                new ProfileSelection(selectedProfileId, allowedProfileIds));
    }

    private TaskOffer commitOffer(OfferTarget target, OfferTerms terms,
                                  ProfileSelection selection) {
        Instant expiry = DelegationTimes.recordable(
                publication.clock().instant().plus(terms.leaseDuration()));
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
        if (terms.routingPolicyOverride() != null) {
            offerBuilder.setRoutingPolicy(terms.routingPolicyOverride());
        }
        TaskOffer offer = offerBuilder.build();
        InvalidContentsException.check(() -> DelegationValidation.validate(offer));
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
                    task.latestCheckpoint = null;
                    task.acceptedProfileId = selection.selectedProfileId();
                    task.latestModelUsed = "";
                    task.phase = DelegationReducer.Phase.OFFERED;
                    task.expiry = expiry;
                    task.leaseGeneration++;
                    publication.state().tasks.put(target.taskId(), task);
                });
        leaseSchedule.scheduleExpiry(task);
        leaseSchedule.wakeTimers();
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
