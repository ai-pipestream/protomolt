package ai.protomolt.proto.delegation;

/**
 * A refusal for what the transcript shows, or does not show, of a task. Its sender does not send the
 * request again. A coordinator can be behind the stored transcript, so it reads that before it gives
 * such an answer, see {@link InProcessDelegationCoordinator#confirmRefusal}.
 */
sealed interface StateRefusal permits NotRecordedException, TaskMovedOnException, TaskNotAssignedException {

    /** Whether {@code failure} is such a refusal, or the answer of a verb that was made from one. */
    static boolean is(Exception failure) {
        return failure instanceof StateRefusal || failure.getCause() instanceof StateRefusal;
    }
}
