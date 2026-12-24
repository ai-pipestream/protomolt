package ai.protomolt.proto.delegation;

/**
 * The task is not at the point that the request is for, and the request must not wait for it. The
 * attempt or the candidate it names has ended, or is not the one that is open, or it needs a task
 * without an open attempt and somebody else has offered the task. An attempt never opens again.
 */
final class TaskMovedOnException extends IllegalStateException implements StateRefusal {
    TaskMovedOnException(String message) {
        super(message);
    }
}
