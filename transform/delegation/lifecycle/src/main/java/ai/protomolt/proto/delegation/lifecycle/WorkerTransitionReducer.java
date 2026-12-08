package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.lifecycle.DelegationReductionState.Session;
import ai.protomolt.proto.delegation.lifecycle.DelegationReductionState.TaskTrack;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DeliverableContract;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Applies worker-lane session, progress, checkpoint, terminal report, and completion
 * candidate frames to {@link DelegationReductionState}.
 */
final class WorkerTransitionReducer {

    private WorkerTransitionReducer() {
    }

    static void reduceWorker(String workerId, DelegateRequest frame, TaskTrack task,
                             DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        if (frame.getPayloadCase() == DelegateRequest.PayloadCase.HELLO) {
            if (!frame.getHello().getWorkerId().equals(workerId)) {
                state.addFinding("", frameId, DelegationReductionState.KIND_SESSION,
                        "hello advertises worker '" + frame.getHello().getWorkerId()
                                + "' but the stream belongs to '" + workerId + "'");
                return;
            }
            // A repeat hello is a reconnect: the session re-keys and requires a
            // fresh admission before any task frame.
            state.sessions.put(workerId, new Session());
            return;
        }
        if (!state.isAdmitted(workerId)) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_SESSION,
                    "worker '" + workerId + "' sent a task frame before being"
                            + " admitted");
            return;
        }
        if (task == null) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "frame names a task that was never offered");
            return;
        }
        reduceWorkerTask(workerId, frame, task, state);
    }

    private static void reduceWorkerTask(String workerId, DelegateRequest frame,
                                         TaskTrack task, DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        // Task messages never move the lifecycle, so they stay legal after the
        // task is settled: the end-of-task token note is sent after acceptance.
        if (task.phase == Phase.ACCEPTED && !frame.hasTaskMessage()) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TERMINAL,
                    "the task is accepted; no worker frame may follow");
            return;
        }
        switch (frame.getPayloadCase()) {
            case ACCEPT -> reduceAccept(workerId, frame, task, state);
            case REJECT -> reduceReject(workerId, frame, task, state);
            case HEARTBEAT -> reduceHeartbeat(workerId, frame, task, state);
            case PROGRESS -> reduceProgress(workerId, frame, task, state);
            case CHECKPOINT -> reduceCheckpoint(workerId, frame, task, state);
            case BLOCKED -> reduceBlocked(workerId, frame, task, state);
            case FAILED -> reduceFailed(workerId, frame, task, state);
            case CANCELLED -> reduceCancelledNotice(frame, task, state);
            case COMPLETION -> reduceCompletion(workerId, frame, task, state);
            case TASK_MESSAGE -> reduceTaskMessage(workerId, frame, state);
            default -> state.addFinding(taskId, frameId,
                    DelegationReductionState.KIND_TRANSITION,
                    "unexpected worker payload " + frame.getPayloadCase());
        }
    }

    private static void reduceAccept(String workerId, DelegateRequest frame,
                                     TaskTrack task, DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        int attempt = frame.getAccept().getAttempt();
        if (task.phase != Phase.OFFERED || attempt != task.attempt) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "accept of attempt " + attempt + " but the task is "
                            + task.phase + " on attempt " + task.attempt);
            return;
        }
        if (!workerId.equals(task.offeree)) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    "worker '" + workerId + "' accepted an offer addressed to '"
                            + task.offeree + "'");
            return;
        }
        task.phase = Phase.LEASED;
        task.holder = workerId;
        task.expectedRevision = 1;
        task.candidateRevision = 0;
        task.lastProgressSeq = 0;
        task.lastCheckpointSeq = 0;
    }

    private static void reduceReject(String workerId, DelegateRequest frame,
                                     TaskTrack task, DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        int attempt = frame.getReject().getAttempt();
        if (task.phase != Phase.OFFERED || attempt != task.attempt) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "reject of attempt " + attempt + " but the task is "
                            + task.phase + " on attempt " + task.attempt);
            return;
        }
        if (!workerId.equals(task.offeree)) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    "worker '" + workerId + "' rejected an offer addressed to '"
                            + task.offeree + "'");
            return;
        }
        task.phase = Phase.REJECTED;
    }

    private static void reduceHeartbeat(String workerId, DelegateRequest frame,
                                        TaskTrack task, DelegationReductionState state) {
        int attempt = frame.getHeartbeat().getAttempt();
        if (!task.leasedTo(workerId, attempt)) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_LEASE,
                    task.leaseProblem(workerId, attempt, "heartbeat"));
        }
    }

    private static void reduceProgress(String workerId, DelegateRequest frame,
                                       TaskTrack task, DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        int attempt = frame.getProgress().getAttempt();
        if (!task.leasedTo(workerId, attempt)) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    task.leaseProblem(workerId, attempt, "progress"));
            return;
        }
        if (task.phase != Phase.LEASED) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "progress while the task is " + task.phase
                            + "; the worker is not actively working");
            return;
        }
        int seq = frame.getProgress().getProgressSeq();
        if (seq <= task.lastProgressSeq) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_PROGRESS,
                    "progress_seq " + seq + " does not advance past "
                            + task.lastProgressSeq + "; progress is monotonic");
        } else if (seq > task.lastProgressSeq + 1) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_PROGRESS,
                    "progress_seq " + seq + " skips "
                            + (task.lastProgressSeq + 1));
        }
        task.lastProgressSeq = Math.max(task.lastProgressSeq, seq);
    }

    private static void reduceCheckpoint(String workerId, DelegateRequest frame,
                                         TaskTrack task, DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        Checkpoint checkpoint = frame.getCheckpoint();
        if (!task.leasedTo(workerId, checkpoint.getAttempt())) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    task.leaseProblem(workerId, checkpoint.getAttempt(), "checkpoint"));
            return;
        }
        if (task.phase != Phase.LEASED) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "checkpoint while the task is " + task.phase);
            return;
        }
        int seq = checkpoint.getCheckpointSeq();
        if (seq <= task.lastCheckpointSeq) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_CHECKPOINT,
                    "checkpoint_seq " + seq + " regresses from "
                            + task.lastCheckpointSeq
                            + "; checkpoints never rewind");
            return;
        }
        if (seq > task.lastCheckpointSeq + 1) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_CHECKPOINT,
                    "checkpoint_seq " + seq + " skips "
                            + (task.lastCheckpointSeq + 1));
        }
        task.lastCheckpointSeq = seq;
        task.recordCheckpoint(checkpoint.getAttempt(), seq, checkpoint.getResumeToken());
    }

    private static void reduceBlocked(String workerId, DelegateRequest frame,
                                      TaskTrack task, DelegationReductionState state) {
        int attempt = frame.getBlocked().getAttempt();
        if (!task.leasedTo(workerId, attempt) || task.phase != Phase.LEASED) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_TRANSITION,
                    "blocked report of attempt " + attempt
                            + " but the task is " + task.phase
                            + " on attempt " + task.attempt + " held by '"
                            + task.holder + "'");
            return;
        }
        task.phase = Phase.BLOCKED;
    }

    private static void reduceFailed(String workerId, DelegateRequest frame,
                                     TaskTrack task, DelegationReductionState state) {
        int attempt = frame.getFailed().getAttempt();
        if (!task.leasedTo(workerId, attempt)
                || (task.phase != Phase.LEASED && task.phase != Phase.CANDIDATE)) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_TRANSITION,
                    "failure report of attempt " + attempt
                            + " but the task is " + task.phase
                            + " on attempt " + task.attempt + " held by '"
                            + task.holder + "'");
            return;
        }
        task.phase = Phase.FAILED;
    }

    private static void reduceCancelledNotice(DelegateRequest frame, TaskTrack task,
                                              DelegationReductionState state) {
        int attempt = frame.getCancelled().getAttempt();
        if (task.phase != Phase.CANCELLED || attempt != task.attempt) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_TRANSITION,
                    "cancelled notice of attempt " + attempt
                            + " but no cancellation of that attempt is in"
                            + " flight (task is " + task.phase + ")");
        }
    }

    private static void reduceTaskMessage(String workerId, DelegateRequest frame,
                                          DelegationReductionState state) {
        // Non-transitioning by contract: recorded and sequenced like any
        // frame, but it never moves the lifecycle. The named sender must
        // be the worker whose stream carried the frame.
        if (!frame.getTaskMessage().getSender().equals(workerId)) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_SESSION,
                    "task message names sender '"
                            + frame.getTaskMessage().getSender()
                            + "' but the stream belongs to '" + workerId + "'");
        }
    }

    private static void reduceCompletion(String workerId, DelegateRequest frame,
                                         TaskTrack task, DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        CompletionCandidate candidate = frame.getCompletion();
        if (task.phase == Phase.CANCELLED) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TERMINAL,
                    "completion candidate arrived after the coordinator cancelled"
                            + " attempt " + task.attempt
                            + "; the candidate races the cancellation and loses");
            return;
        }
        if (task.attemptTerminal()) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TERMINAL,
                    "completion candidate but attempt " + task.attempt + " is already "
                            + task.phase);
            return;
        }
        if (task.phase != Phase.LEASED) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "completion candidate while the task is " + task.phase
                            + "; only a leased worker can submit one");
            return;
        }
        if (!workerId.equals(task.holder)) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    "completion candidate from worker '" + workerId
                            + "' but the lease is held by '" + task.holder + "'");
            return;
        }
        if (candidate.getAttempt() != task.attempt) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    "completion candidate for stale attempt "
                            + candidate.getAttempt() + "; the current attempt is "
                            + task.attempt);
            return;
        }
        if (candidate.getRevision() != task.expectedRevision) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_REVISION,
                    "candidate revision " + candidate.getRevision()
                            + " but the coordinator awaits revision "
                            + task.expectedRevision
                            + "; stale or skipped revisions are not reviewable");
            return;
        }
        boolean evidenceHolds = verifyEvidence(candidate, task, frameId, state);
        boolean deliverableHolds = verifyDeliverable(candidate, task, frameId, state);
        if (!evidenceHolds || !deliverableHolds) {
            return;
        }
        task.phase = Phase.CANDIDATE;
        task.candidateRevision = candidate.getRevision();
    }

    private static boolean verifyEvidence(CompletionCandidate candidate, TaskTrack task,
                                          String frameId, DelegationReductionState state) {
        int initialFindings = state.findings.size();
        Set<String> required = new LinkedHashSet<>();
        if (task.spec != null) {
            task.spec.getRequiredChecksList()
                    .forEach(check -> required.add(check.getName()));
        }
        Set<String> evidenced = new LinkedHashSet<>();
        for (CheckEvidence evidence : candidate.getEvidenceList()) {
            evidenced.add(evidence.getCheckName());
            if (!required.contains(evidence.getCheckName())) {
                state.addFinding(task.taskId, frameId,
                        DelegationReductionState.KIND_EVIDENCE,
                        "evidence names check '" + evidence.getCheckName()
                                + "' which the offer's spec does not require");
            }
            if (evidence.getVerdict() != CheckVerdict.CHECK_VERDICT_PASSED) {
                state.addFinding(task.taskId, frameId,
                        DelegationReductionState.KIND_EVIDENCE,
                        "evidence for check '" + evidence.getCheckName()
                                + "' reports " + evidence.getVerdict()
                                + "; a candidate must prove passing checks");
            }
        }
        Set<String> missing = new LinkedHashSet<>(required);
        missing.removeAll(evidenced);
        if (!missing.isEmpty()) {
            state.addFinding(task.taskId, frameId,
                    DelegationReductionState.KIND_EVIDENCE,
                    "the candidate carries no evidence for required checks "
                            + missing + "; every required check must be proven");
        }
        return state.findings.size() == initialFindings;
    }

    /**
     * Judges the candidate's typed deliverable against the contract the offer's spec
     * declared. A task without a contract is unaffected; a task with one is refused unless
     * the candidate carries a result of the named type that satisfies every rule the
     * contract's own descriptor set declares. A result on a task that declared no contract
     * is refused too: nothing states what it is, so nothing can check it.
     */
    private static boolean verifyDeliverable(CompletionCandidate candidate, TaskTrack task,
                                             String frameId, DelegationReductionState state) {
        boolean declared = task.spec != null && task.spec.hasContract();
        if (!declared) {
            if (!candidate.hasResult()) {
                return true;
            }
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_CONTRACT,
                    "the candidate carries a deliverable of type "
                            + DeliverableContracts.typeName(
                                    candidate.getResult().getTypeUrl())
                            + " but the offer's spec declares no deliverable contract;"
                            + " an unstated deliverable cannot be checked");
            return false;
        }
        DeliverableContract contract = task.spec.getContract();
        if (!candidate.hasResult()) {
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_CONTRACT,
                    "the offer's spec declares a deliverable contract for "
                            + contract.getTypeName()
                            + " and the candidate carries no result");
            return false;
        }
        List<String> problems =
                DeliverableContracts.check(contract, candidate.getResult());
        problems.forEach(problem -> state.addFinding(
                task.taskId, frameId, DelegationReductionState.KIND_CONTRACT, problem));
        return problems.isEmpty();
    }
}
