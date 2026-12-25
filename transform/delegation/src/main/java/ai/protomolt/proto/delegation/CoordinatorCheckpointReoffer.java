package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.contract.RoutingPolicies;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.CheckpointReference;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.Objects;
import java.util.Optional;

/**
 * Automatic re-offer of expired task attempts from their latest valid worker checkpoint.
 *
 * <p>Only a task whose spec opts in with {@link AutoReofferPolicy} is re-offered. When such an
 * attempt expires (live or upon recovery after a coordinator restart) with a checkpoint
 * recorded for it, the task is re-offered as the next attempt carrying {@code resume_from}
 * pointing to that checkpoint as soon as an eligible admitted worker stream is connected, as
 * long as the next attempt stays within the policy's {@code max_attempt} and the clock is
 * still inside its {@code resume_window} after the lease deadline. The re-offer goes to the
 * expired attempt's own worker unless the policy allows other workers. Every other expired
 * attempt stays {@code EXPIRED} until someone offers it explicitly.</p>
 *
 * <p>When routing refuses every connected worker the re-offer may go to, the attempt also
 * stays {@code EXPIRED}, and one warning per expired attempt names the task and the refused
 * attempt number. Later sweeps try again without repeating the warning.</p>
 */
final class CoordinatorCheckpointReoffer {

    private static final System.Logger LOG =
            System.getLogger(InProcessDelegationCoordinator.class.getName());

    private final CoordinatorPublication publication;
    private final CoordinatorTaskDispatch taskDispatch;
    private final CoordinatorRoutingRuntime routing;

    CoordinatorCheckpointReoffer(CoordinatorPublication publication,
                                 CoordinatorTaskDispatch taskDispatch,
                                 CoordinatorRoutingRuntime routing) {
        this.publication = Objects.requireNonNull(publication, "publication");
        this.taskDispatch = Objects.requireNonNull(taskDispatch, "taskDispatch");
        this.routing = Objects.requireNonNull(routing, "routing");
    }

    /**
     * Re-offers {@code task} from its latest valid checkpoint when it is expired, carries a
     * checkpoint for the expired attempt, and an eligible worker stream is currently connected.
     * Callers hold the coordinator monitor.
     *
     * @param now the time that decides whether the resume window is still open
     */
    boolean reofferIfEligible(TaskRuntime task, Instant now) {
        if (!canAutoReoffer(task, now)) {
            return false;
        }
        var recordedLease = task.offer.getLeaseDuration();
        Duration leaseDuration = Duration.ofSeconds(recordedLease.getSeconds(), recordedLease.getNanos());
        int nextAttempt = task.attempt + 1;
        RoutingPolicies.CompiledPolicy taskPolicy = task.offer.hasRoutingPolicy()
                ? RoutingPolicies.compile(task.offer.getRoutingPolicy()) : null;
        List<RuntimeException> refusals = new ArrayList<>();
        Session target = selectEligibleWorker(
                task, leaseDuration, nextAttempt, taskPolicy, refusals);
        if (target == null) {
            warnRefusedOnce(task, nextAttempt, refusals);
            return false;
        }
        CheckpointReference resumeFrom = task.latestCheckpoint;
        List<String> allowedProfiles = routing.evaluateAllowedProfilesForWorker(
                target, task.offer.getSpec(), leaseDuration, nextAttempt, taskPolicy);
        String selectedProfile = task.acceptedProfileId != null
                && allowedProfiles.contains(task.acceptedProfileId)
                ? task.acceptedProfileId
                : (allowedProfiles.isEmpty() ? "" : allowedProfiles.getFirst());
        taskDispatch.reofferFromCheckpoint(
                task, target, leaseDuration, resumeFrom, selectedProfile, allowedProfiles);
        return true;
    }

    /**
     * Sweeps expired tasks carrying valid checkpoints after a worker connects or reconnects,
     * automatically re-offering any that can now be placed on an eligible connected worker.
     * Callers hold the coordinator monitor.
     */
    int reofferPendingForConnectedWorker(Session connectedSession) {
        if (connectedSession == null || !connectedSession.admitted || !connectedSession.connected) {
            return 0;
        }
        int reoffered = 0;
        for (TaskRuntime task : publication.state().tasks.values()) {
            if (reofferIfEligible(task, publication.clock().instant())) {
                reoffered++;
            }
        }
        return reoffered;
    }

    /**
     * The last moment at which any coordinator can offer {@code task} again automatically, or
     * empty when none can.
     */
    static Optional<Instant> lastAutoReoffer(TaskRuntime task) {
        if (task == null
                || task.phase != DelegationReducer.Phase.EXPIRED
                || task.offer == null
                || !task.offer.getSpec().hasAutoReoffer()
                || task.latestCheckpoint == null
                || task.latestCheckpoint.getAttempt() != task.attempt
                || task.expiry == null) {
            return Optional.empty();
        }
        AutoReofferPolicy policy = task.offer.getSpec().getAutoReoffer();
        if (task.attempt + 1 > policy.getMaxAttempt()) {
            return Optional.empty();
        }
        return Optional.of(task.expiry.plus(Duration.ofSeconds(
                policy.getResumeWindow().getSeconds(), policy.getResumeWindow().getNanos())));
    }

    /**
     * Whether any coordinator can still offer {@code task} again automatically at {@code now}. It
     * says nothing about whether a worker for it is connected here.
     */
    static boolean canAutoReoffer(TaskRuntime task, Instant now) {
        return lastAutoReoffer(task).filter(last -> !now.isAfter(last)).isPresent();
    }

    private Session selectEligibleWorker(TaskRuntime task, Duration leaseDuration,
                                         int nextAttempt,
                                         RoutingPolicies.CompiledPolicy taskPolicy,
                                         List<RuntimeException> refusals) {
        DelegationCoordinatorState state = publication.state();
        Session original = state.sessions.get(task.workerId);
        if (isSessionEligible(original, task, leaseDuration, nextAttempt, taskPolicy, refusals)) {
            return original;
        }
        if (!task.offer.getSpec().getAutoReoffer().getAllowOtherWorkers()) {
            // The checkpoint's resume token names the original worker's workspace.
            return null;
        }
        for (Session candidate : state.sessions.values()) {
            if (candidate != original
                    && isSessionEligible(candidate, task, leaseDuration, nextAttempt, taskPolicy,
                            refusals)) {
                return candidate;
            }
        }
        return null;
    }

    private boolean isSessionEligible(Session session, TaskRuntime task,
                                      Duration leaseDuration, int nextAttempt,
                                      RoutingPolicies.CompiledPolicy taskPolicy,
                                      List<RuntimeException> refusals) {
        if (session == null || !session.admitted || !session.connected) {
            return false;
        }
        try {
            routing.evaluateAllowedProfilesForWorker(
                    session, task.offer.getSpec(), leaseDuration, nextAttempt, taskPolicy);
            return true;
        } catch (IllegalArgumentException | IllegalStateException refused) {
            refusals.add(refused);
            return false;
        }
    }

    /**
     * Warns once per expired attempt that routing refused its re-offer. Nothing is logged while
     * no worker was connected to ask. An ordinary refusal leaves out the policy's own text. A
     * rule that could not be evaluated is named, because the poster has to fix it. Routing stops
     * at the first such rule of a worker, as every offer does, so a sweep meets at most one per
     * worker; each gets its own warning the first time a sweep of the attempt meets it.
     */
    private static void warnRefusedOnce(TaskRuntime task, int nextAttempt,
                                        List<RuntimeException> refusals) {
        if (refusals.isEmpty()) {
            return;
        }
        if (task.warnedReofferAttempt != nextAttempt) {
            task.warnedReofferAttempt = nextAttempt;
            task.warnedReofferReasons = new HashSet<>();
        }
        Set<String> reasons = new LinkedHashSet<>();
        for (RuntimeException refusal : refusals) {
            if (refusal instanceof IllegalStateException) {
                reasons.add(refusal.getMessage());
            }
        }
        if (reasons.isEmpty() && task.warnedReofferReasons.isEmpty()) {
            reasons.add("routing admits none of the connected workers it may go to");
        }
        for (String reason : reasons) {
            if (task.warnedReofferReasons.add(reason)) {
                LOG.log(System.Logger.Level.WARNING,
                        "automatic re-offer of task " + task.taskId + " as attempt " + nextAttempt
                                + " was refused, so it stays expired: " + reason);
            }
        }
    }
}
