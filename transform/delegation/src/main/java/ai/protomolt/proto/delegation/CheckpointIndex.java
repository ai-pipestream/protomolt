package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;

import java.util.HashMap;
import java.util.Map;

/**
 * Per-task index of recorded checkpoints, kept by {@link DelegationCoordinatorState} as
 * entries are recorded, both live and during replay, so a restart rebuilds it from the
 * transcript. It answers, without scanning the transcript, which checkpoint an attempt
 * recorded last and which attempt first reported a resume token.
 *
 * <p>Only recorded entries reach the index. Each passed the reducer, so an attempt's
 * checkpoint sequences only advance, attempts only advance, and every {@code resume_from}
 * names a checkpoint an earlier attempt of the task recorded. Like the rest of the
 * projection, it is read and written only under the coordinator monitor.
 */
final class CheckpointIndex {

    private final Map<String, TaskCheckpoints> tasks = new HashMap<>();

    /** Indexes one recorded entry; entries that carry no checkpoint change nothing. */
    void record(TranscriptEntry entry) {
        if (entry.getLane() != Lane.LANE_WORKER || !entry.getWorkerFrame().hasCheckpoint()) {
            return;
        }
        String taskId = entry.getWorkerFrame().getTaskId();
        tasks.computeIfAbsent(taskId, ignored -> new TaskCheckpoints())
                .record(entry.getWorkerFrame().getCheckpoint());
    }

    /**
     * The last checkpoint the task recorded on {@code attempt}, or null when that attempt
     * recorded none.
     */
    CheckpointReference latest(String taskId, int attempt) {
        TaskCheckpoints task = tasks.get(taskId);
        if (task == null || task.latest == null || task.latest.getAttempt() != attempt) {
            return null;
        }
        return CheckpointReference.newBuilder()
                .setAttempt(task.latest.getAttempt())
                .setCheckpointSeq(task.latest.getCheckpointSeq())
                .setResumeToken(task.latest.getResumeToken())
                .build();
    }

    /**
     * Whether an attempt before {@code checkpoint}'s own reported its resume token. Every
     * earlier resume point of the task is such a token, so a checkpoint for which this is
     * false names a point the task has never been resumed from or reported before.
     */
    boolean reportedBefore(String taskId, CheckpointReference checkpoint) {
        TaskCheckpoints task = tasks.get(taskId);
        Integer first = task == null ? null
                : task.firstAttemptByToken.get(checkpoint.getResumeToken());
        return first != null && first < checkpoint.getAttempt();
    }

    private static final class TaskCheckpoints {
        private final Map<String, Integer> firstAttemptByToken = new HashMap<>();
        private Checkpoint latest;

        private void record(Checkpoint checkpoint) {
            firstAttemptByToken.putIfAbsent(checkpoint.getResumeToken(),
                    checkpoint.getAttempt());
            if (latest == null || checkpoint.getAttempt() > latest.getAttempt()
                    || (checkpoint.getAttempt() == latest.getAttempt()
                            && checkpoint.getCheckpointSeq() > latest.getCheckpointSeq())) {
                latest = checkpoint;
            }
        }
    }
}
