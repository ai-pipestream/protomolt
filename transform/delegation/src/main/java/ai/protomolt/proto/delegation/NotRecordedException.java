package ai.protomolt.proto.delegation;

/**
 * The request names a task or a checkpoint that the transcript does not hold. The event feed shows
 * only what the transcript holds, so the caller has not learned of it here.
 */
final class NotRecordedException extends IllegalArgumentException implements StateRefusal {
    NotRecordedException(String message) {
        super(message);
    }
}
