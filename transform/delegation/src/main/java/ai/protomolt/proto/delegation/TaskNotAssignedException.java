package ai.protomolt.proto.delegation;

/**
 * A frame names a task that belongs to another worker. Sending the same frame again does not help:
 * the task has to be offered to that worker again first.
 */
public final class TaskNotAssignedException extends IllegalArgumentException implements StateRefusal {
    public TaskNotAssignedException(String message) {
        super(message);
    }
}
