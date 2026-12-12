package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.contract.RoutingPolicies;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.CheckpointReference;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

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
 */
final class CoordinatorCheckpointReoffer {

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
     */
    boolean reofferIfEligible(TaskRuntime task) {
        if (!isEligibleForAutoReoffer(task)) {
            return false;
        }
        var recordedLease = task.offer.getLeaseDuration();
        Duration leaseDuration = Duration.ofSeconds(recordedLease.getSeconds(), recordedLease.getNanos());
        int nextAttempt = task.attempt + 1;
        RoutingPolicies.CompiledPolicy taskPolicy = task.offer.hasRoutingPolicy()
                ? RoutingPolicies.compile(task.offer.getRoutingPolicy()) : null;
        Session target = selectEligibleWorker(task, leaseDuration, nextAttempt, taskPolicy);
        if (target == null) {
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
            if (reofferIfEligible(task)) {
                reoffered++;
            }
        }
        return reoffered;
    }

    private boolean isEligibleForAutoReoffer(TaskRuntime task) {
        if (task == null
                || task.phase != DelegationReducer.Phase.EXPIRED
                || task.offer == null
                || !task.offer.getSpec().hasAutoReoffer()
                || task.latestCheckpoint == null
                || task.latestCheckpoint.getAttempt() != task.attempt
                || task.expiry == null) {
            return false;
        }
        AutoReofferPolicy policy = task.offer.getSpec().getAutoReoffer();
        if (task.attempt + 1 > policy.getMaxAttempt()) {
            return false;
        }
        Instant lastResume = task.expiry.plus(Duration.ofSeconds(
                policy.getResumeWindow().getSeconds(), policy.getResumeWindow().getNanos()));
        return !publication.clock().instant().isAfter(lastResume);
    }

    private Session selectEligibleWorker(TaskRuntime task, Duration leaseDuration,
                                         int nextAttempt,
                                         RoutingPolicies.CompiledPolicy taskPolicy) {
        DelegationCoordinatorState state = publication.state();
        Session original = state.sessions.get(task.workerId);
        if (isSessionEligible(original, task, leaseDuration, nextAttempt, taskPolicy)) {
            return original;
        }
        if (!task.offer.getSpec().getAutoReoffer().getAllowOtherWorkers()) {
            // The checkpoint's resume token names the original worker's workspace.
            return null;
        }
        for (Session candidate : state.sessions.values()) {
            if (candidate != original
                    && isSessionEligible(candidate, task, leaseDuration, nextAttempt, taskPolicy)) {
                return candidate;
            }
        }
        return null;
    }

    private boolean isSessionEligible(Session session, TaskRuntime task,
                                      Duration leaseDuration, int nextAttempt,
                                      RoutingPolicies.CompiledPolicy taskPolicy) {
        if (session == null || !session.admitted || !session.connected) {
            return false;
        }
        try {
            routing.evaluateAllowedProfilesForWorker(
                    session, task.offer.getSpec(), leaseDuration, nextAttempt, taskPolicy);
            return true;
        } catch (IllegalArgumentException | IllegalStateException excluded) {
            return false;
        }
    }
}
