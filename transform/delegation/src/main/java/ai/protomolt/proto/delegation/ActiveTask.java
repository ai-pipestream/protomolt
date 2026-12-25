package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.DelegateRequest.PayloadCase;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.OpenTask;
import ai.protomolt.proto.delegation.v1.TaskOffer;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import java.util.function.Supplier;

/** One attempt that the coordinator has given to this worker. Guarded by the lock of the {@link DelegationWorker}. */
final class ActiveTask {
    final String taskId;
    final TaskOffer offer;
    /** Whether the attempt is over, for the coordinator or because the worker was closed. */
    volatile boolean ended;
    /** The last report of each kind that could not be sent yet. */
    final Map<PayloadCase, Report> waiting = new EnumMap<>(PayloadCase.class);
    /** Number of the last progress event sent. */
    int progress;
    /** Number of the last checkpoint sent. */
    int checkpoints;
    /** The end of the lease, if the coordinator gets every heartbeat that was sent. */
    Instant leaseEnd;
    /** Whether the attempt has sent a result and waits for its review, which has no deadline. */
    boolean inReview;

    ActiveTask(String taskId, TaskOffer offer) {
        this.taskId = taskId;
        this.offer = offer;
        leaseEnd = DelegationTimes.toInstant(offer.getExpiresAt());
    }

    /** How long a lease is at first, and how much each heartbeat adds to it. */
    Duration leaseLength() {
        return Duration.ofSeconds(offer.getLeaseDuration().getSeconds(), offer.getLeaseDuration().getNanos());
    }

    /** The answer to a heartbeat can be under way, so a lease never gets shorter here. */
    void leaseLastsUntil(Instant end) {
        leaseEnd = end.isAfter(leaseEnd) ? end : leaseEnd;
    }

    /** Whether the coordinator has this very attempt among the open ones. */
    boolean isOpen(Map<String, OpenTask> open) {
        OpenTask task = open.get(taskId);
        return task != null && task.getAttempt() == offer.getAttempt();
    }

    /** Whether the lease has ended for certain at a time on the clock of the coordinator. */
    boolean leaseHasEnded(Instant now) {
        return !inReview && !leaseEnd.isAfter(now);
    }

    /**
     * A report of a running task.
     *
     * @param payload builds the payload, with the event number that it carries, if any
     * @param sent runs once the report has passed the checks, to take that event number
     */
    record Report(Supplier<DelegateRequest.Builder> payload, Runnable sent) {
    }
}
