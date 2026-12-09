package ai.protomolt.proto.delegation.receipt;

import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.CompletionAccepted;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import ai.protomolt.proto.receipt.Completeness;
import ai.protomolt.proto.receipt.CompletenessStatus;
import ai.protomolt.proto.receipt.RecordStep;
import ai.protomolt.proto.receipt.StepOutcome;
import ai.protomolt.proto.receipt.WorkRecords;
import com.google.protobuf.Timestamp;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Package-private milestone step accumulator for {@link DelegationRecordProjector}.
 *
 * <p>Walks deduplicated task {@link TranscriptEntry} items in recorded order, emitting
 * canonical {@link RecordStep} milestones, tracking attempt and session coordinates,
 * and resolving terminal {@link Completeness}.
 */
final class DelegationMilestoneAccumulator {

    private static final int MAX_SUMMARY = 4096;
    private static final int MAX_METHOD = 512;

    /** Admitted worker session identity and model metadata active when a frame was recorded. */
    record WorkerEpoch(String sessionId, String model, String modelVersion) {
        static final WorkerEpoch EMPTY = new WorkerEpoch("", "", "");
    }

    private final boolean hideInternal;
    private final List<RecordStep> steps = new ArrayList<>();
    private final List<ArtifactReference> checkpointArtifacts = new ArrayList<>();
    private TaskSpec spec;
    private String workerId = "";
    private int currentAttempt;
    private boolean coordinatorCancelledAttempt;
    private CompletionCandidate open;
    private CompletionCandidate accepted;
    private Completeness.Builder completeness;

    DelegationMilestoneAccumulator(boolean hideInternal) {
        this.hideInternal = hideInternal;
    }

    void accept(TranscriptEntry entry, WorkerEpoch epoch) {
        if (entry.hasCoordinatorFrame()) {
            acceptCoordinator(entry, entry.getCoordinatorFrame(), epoch);
        } else if (entry.hasWorkerFrame()) {
            acceptWorker(entry.getWorkerFrame(), epoch);
        }
    }

    TaskSpec spec() {
        return spec;
    }

    String workerId() {
        return workerId;
    }

    CompletionCandidate acceptedCandidate() {
        return accepted;
    }

    Completeness.Builder completeness() {
        return completeness;
    }

    List<RecordStep> steps() {
        return steps;
    }

    List<ArtifactReference> checkpointArtifacts() {
        return checkpointArtifacts;
    }

    private void acceptCoordinator(TranscriptEntry entry, DelegateResponse frame,
                                   WorkerEpoch epoch) {
        Timestamp at = frame.hasSentAt() ? frame.getSentAt() : null;
        boolean structured = !frame.getFrameId().isEmpty();
        switch (frame.getPayloadCase()) {
            case OFFER -> {
                TaskOffer offer = frame.getOffer();
                completeness = null;
                accepted = null;
                open = null;
                coordinatorCancelledAttempt = false;
                currentAttempt = offer.getAttempt();
                spec = offer.getSpec();
                workerId = entry.getWorkerId();
                String name = currentAttempt <= 1 ? "offer" : "offer-attempt-" + currentAttempt;
                String method = structured ? offerMethod(offer, epoch) : "";
                steps.add(coordinatorStep(name, method, StepOutcome.STEP_OUTCOME_SUCCEEDED,
                        at, cleanSummary(spec.getObjective(), hideInternal)));
            }
            case REVISION_REQUESTED -> {
                RevisionRequested rev = frame.getRevisionRequested();
                int attempt = rev.getAttempt() > 0 ? rev.getAttempt() : currentAttempt;
                String name = attempt <= 1
                        ? "revision-r" + rev.getRevision()
                        : "revision-a" + attempt + "-r" + rev.getRevision();
                String method = structured ? revisionMethod(attempt, rev) : "";
                steps.add(coordinatorStep(name, method, StepOutcome.STEP_OUTCOME_FAILED,
                        at, cleanSummary(rev.getFeedback(), hideInternal)));
                open = null;
            }
            case ACCEPTED -> {
                CompletionAccepted acc = frame.getAccepted();
                int attempt = acc.getAttempt() > 0 ? acc.getAttempt() : currentAttempt;
                String method = structured ? acceptedMethod(attempt, acc) : "";
                steps.add(coordinatorStep("accepted", method, StepOutcome.STEP_OUTCOME_SUCCEEDED,
                        at, cleanSummary(acc.getVerdict(), hideInternal)));
                accepted = open;
                completeness = terminal(CompletenessStatus.COMPLETENESS_STATUS_COMPLETE, "");
            }
            case CANCELLATION -> {
                int attempt = frame.getCancellation().getAttempt() > 0
                        ? frame.getCancellation().getAttempt() : currentAttempt;
                coordinatorCancelledAttempt = true;
                String name = attempt <= 1 ? "cancelled" : "cancelled-attempt-" + attempt;
                String method = structured ? "delegation/cancelled;attempt=" + attempt : "";
                steps.add(coordinatorStep(name, method, StepOutcome.STEP_OUTCOME_CANCELLED,
                        at, cleanSummary(frame.getCancellation().getReason(), hideInternal)));
                completeness = terminal(CompletenessStatus.COMPLETENESS_STATUS_PARTIAL,
                        "the task was cancelled before acceptance");
            }
            case EXPIRED -> {
                int attempt = frame.getExpired().getAttempt() > 0
                        ? frame.getExpired().getAttempt() : currentAttempt;
                String name = attempt <= 1 ? "expired" : "expired-attempt-" + attempt;
                String method = structured ? "delegation/expired;attempt=" + attempt : "";
                steps.add(coordinatorStep(name, method, StepOutcome.STEP_OUTCOME_FAILED,
                        at, cleanSummary(frame.getExpired().getReason(), hideInternal)));
                completeness = terminal(CompletenessStatus.COMPLETENESS_STATUS_PARTIAL,
                        "the lease expired before acceptance");
            }
            default -> {
                // Review lifecycle telemetry, lease renewals, and messages stay in
                // the content-addressed transcript artifact.
            }
        }
    }

    private void acceptWorker(DelegateRequest frame, WorkerEpoch epoch) {
        Timestamp at = frame.hasSentAt() ? frame.getSentAt() : null;
        boolean structured = !frame.getFrameId().isEmpty();
        WorkerEpoch modelInfo = hideInternal ? WorkerEpoch.EMPTY : epoch;
        FrameContext ctx = new FrameContext(at, modelInfo, structured);
        switch (frame.getPayloadCase()) {
            case ACCEPT -> {
                int attempt = frame.getAccept().getAttempt() > 0
                        ? frame.getAccept().getAttempt() : Math.max(1, currentAttempt);
                String method = structured ? acceptMethod(attempt, epoch) : "";
                steps.add(workerStep("accept-attempt-" + attempt, method,
                        StepOutcome.STEP_OUTCOME_SUCCEEDED, ctx, ""));
            }
            case CHECKPOINT -> recordCheckpoint(frame.getCheckpoint(), ctx);
            case COMPLETION -> recordCompletion(frame.getCompletion(), ctx);
            case FAILED -> recordWorkerFailure(frame, ctx);
            case REJECT -> recordWorkerRejection(frame, ctx);
            case BLOCKED -> recordWorkerBlocker(frame, ctx);
            case CANCELLED -> recordWorkerCancellation(frame, ctx);
            default -> {
                // Heartbeats, progress events, and non-transitioning task messages
                // never emit raw conversation payloads into the work record.
            }
        }
    }

    private void recordCheckpoint(Checkpoint cp, FrameContext ctx) {
        int attempt = cp.getAttempt() > 0 ? cp.getAttempt() : currentAttempt;
        String name = attempt <= 1
                ? "checkpoint-c" + cp.getCheckpointSeq()
                : "checkpoint-a" + attempt + "-c" + cp.getCheckpointSeq();
        String tokenSha = WorkRecords.sha256Hex(
                cp.getResumeToken().getBytes(StandardCharsets.UTF_8));
        String method = "delegation/checkpoint;attempt=" + Math.max(1, attempt)
                + ";seq=" + cp.getCheckpointSeq()
                + ";token_sha256=" + tokenSha;
        if (cp.hasState()) {
            checkpointArtifacts.add(cp.getState());
        }
        steps.add(workerStep(name, method, StepOutcome.STEP_OUTCOME_SUCCEEDED, ctx, ""));
    }

    private void recordCompletion(CompletionCandidate candidate, FrameContext ctx) {
        open = candidate;
        int attempt = candidate.getAttempt() > 0 ? candidate.getAttempt() : currentAttempt;
        String name = attempt <= 1
                ? "candidate-r" + candidate.getRevision()
                : "candidate-a" + attempt + "-r" + candidate.getRevision();
        String method = ctx.structured() ? candidateMethod(attempt, candidate) : "";
        steps.add(workerStep(name, method, StepOutcome.STEP_OUTCOME_SUCCEEDED,
                ctx, cleanSummary(candidate.getSummary(), hideInternal)));
    }

    private void recordWorkerFailure(DelegateRequest frame, FrameContext ctx) {
        int attempt = frame.getFailed().getAttempt() > 0
                ? frame.getFailed().getAttempt() : currentAttempt;
        String name = attempt <= 1 ? "failed" : "failed-attempt-" + attempt;
        String method = ctx.structured() ? "delegation/failed;attempt=" + attempt : "";
        steps.add(workerStep(name, method, StepOutcome.STEP_OUTCOME_FAILED,
                ctx, cleanSummary(frame.getFailed().getError(), hideInternal)));
        completeness = terminal(CompletenessStatus.COMPLETENESS_STATUS_PARTIAL,
                "the worker reported failure before acceptance");
    }

    private void recordWorkerRejection(DelegateRequest frame, FrameContext ctx) {
        int attempt = frame.getReject().getAttempt() > 0
                ? frame.getReject().getAttempt() : currentAttempt;
        String name = attempt <= 1 ? "rejected" : "rejected-attempt-" + attempt;
        String method = ctx.structured() ? "delegation/rejected;attempt=" + attempt : "";
        steps.add(workerStep(name, method, StepOutcome.STEP_OUTCOME_FAILED,
                ctx, cleanSummary(frame.getReject().getReason(), hideInternal)));
        completeness = terminal(CompletenessStatus.COMPLETENESS_STATUS_PARTIAL,
                "the worker rejected the offer before acceptance");
    }

    private void recordWorkerBlocker(DelegateRequest frame, FrameContext ctx) {
        int attempt = frame.getBlocked().getAttempt() > 0
                ? frame.getBlocked().getAttempt() : currentAttempt;
        String name = attempt <= 1 ? "blocked" : "blocked-attempt-" + attempt;
        String method = ctx.structured() ? "delegation/blocked;attempt=" + attempt : "";
        steps.add(workerStep(name, method, StepOutcome.STEP_OUTCOME_FAILED,
                ctx, cleanSummary(frame.getBlocked().getReason(), hideInternal)));
        completeness = terminal(CompletenessStatus.COMPLETENESS_STATUS_PARTIAL,
                "the worker reported a blocker before acceptance");
    }

    private void recordWorkerCancellation(DelegateRequest frame, FrameContext ctx) {
        int attempt = frame.getCancelled().getAttempt() > 0
                ? frame.getCancelled().getAttempt() : currentAttempt;
        String note = cleanSummary(frame.getCancelled().getNote(), hideInternal);
        if (coordinatorCancelledAttempt) {
            String ackName = attempt <= 1 ? "cancelled-ack" : "cancelled-ack-attempt-" + attempt;
            String method = ctx.structured() ? "delegation/cancelled-ack;attempt=" + attempt : "";
            steps.add(workerStep(ackName, method, StepOutcome.STEP_OUTCOME_CANCELLED, ctx, note));
            return;
        }
        String name = attempt <= 1 ? "cancelled" : "cancelled-attempt-" + attempt;
        String method = ctx.structured() ? "delegation/cancelled;attempt=" + attempt : "";
        steps.add(workerStep(name, method, StepOutcome.STEP_OUTCOME_CANCELLED, ctx, note));
        completeness = terminal(CompletenessStatus.COMPLETENESS_STATUS_PARTIAL,
                "the worker withdrew before acceptance");
    }

    private static Completeness.Builder terminal(CompletenessStatus status, String reason) {
        Completeness.Builder builder = Completeness.newBuilder()
                .setPolicyId(DelegationRecordProjector.POLICY_ID)
                .setPolicyVersion(DelegationRecordProjector.POLICY_VERSION)
                .setPolicySha256(DelegationRecordProjector.policySha256())
                .setStatus(status);
        if (!reason.isEmpty()) {
            builder.addMissingReasons(reason);
        }
        return builder;
    }

    private static String cleanSummary(String raw, boolean hideInternal) {
        if (hideInternal || raw == null || raw.isEmpty()) {
            return "";
        }
        return ReceiptSecretHygiene.boundedCodePoints(
                ReceiptSecretHygiene.scrub(raw), MAX_SUMMARY);
    }

    private static String offerMethod(TaskOffer offer, WorkerEpoch epoch) {
        StringBuilder sb = new StringBuilder("delegation/offer;attempt=")
                .append(Math.max(1, offer.getAttempt()));
        if (!epoch.sessionId().isEmpty()) {
            sb.append(";session=").append(epoch.sessionId());
        }
        if (offer.hasResumeFrom()) {
            CheckpointReference resume = offer.getResumeFrom();
            sb.append(";resume=a").append(resume.getAttempt())
                    .append(":c").append(resume.getCheckpointSeq());
        }
        if (offer.getSpec().hasContract()) {
            sb.append(";contract=").append(offer.getSpec().getContract().getTypeName());
        }
        return ReceiptSecretHygiene.boundedCodePoints(sb.toString(), MAX_METHOD);
    }

    private static String acceptMethod(int attempt, WorkerEpoch epoch) {
        StringBuilder sb = new StringBuilder("delegation/accept;attempt=").append(attempt);
        if (!epoch.sessionId().isEmpty()) {
            sb.append(";session=").append(epoch.sessionId());
        }
        return ReceiptSecretHygiene.boundedCodePoints(sb.toString(), MAX_METHOD);
    }

    private static String candidateMethod(int attempt, CompletionCandidate candidate) {
        StringBuilder sb = new StringBuilder("delegation/candidate;attempt=")
                .append(Math.max(1, attempt))
                .append(";revision=").append(candidate.getRevision())
                .append(";checks=").append(candidate.getEvidenceCount())
                .append(";commits=").append(candidate.getCommitsCount());
        if (candidate.hasResult()) {
            String resultSha = WorkRecords.sha256Hex(
                    WorkRecords.deterministicBytes(candidate.getResult()));
            sb.append(";result_sha256=").append(resultSha);
        }
        return ReceiptSecretHygiene.boundedCodePoints(sb.toString(), MAX_METHOD);
    }

    private static String revisionMethod(int attempt, RevisionRequested rev) {
        StringBuilder sb = new StringBuilder("delegation/revision-requested;attempt=")
                .append(Math.max(1, attempt))
                .append(";revision=").append(rev.getRevision());
        if (!rev.getReviewInvocationId().isEmpty()) {
            sb.append(";invocation=").append(rev.getReviewInvocationId());
        }
        if (rev.getFailedChecksCount() > 0) {
            sb.append(";failed_checks=").append(String.join(",", rev.getFailedChecksList()));
        }
        return ReceiptSecretHygiene.boundedCodePoints(sb.toString(), MAX_METHOD);
    }

    private static String acceptedMethod(int attempt, CompletionAccepted acc) {
        StringBuilder sb = new StringBuilder("delegation/accepted;attempt=")
                .append(Math.max(1, attempt))
                .append(";revision=").append(acc.getRevision());
        if (!acc.getReviewInvocationId().isEmpty()) {
            sb.append(";invocation=").append(acc.getReviewInvocationId());
        }
        return ReceiptSecretHygiene.boundedCodePoints(sb.toString(), MAX_METHOD);
    }

    private record FrameContext(Timestamp timestamp, WorkerEpoch modelInfo, boolean structured) {
    }

    private static RecordStep coordinatorStep(String name, String method, StepOutcome outcome,
                                              Timestamp timestamp, String summary) {
        return workerStep(name, method, outcome,
                new FrameContext(timestamp, WorkerEpoch.EMPTY, false), summary);
    }

    private static RecordStep workerStep(String name, String method, StepOutcome outcome,
                                         FrameContext ctx, String summary) {
        RecordStep.Builder builder = RecordStep.newBuilder()
                .setName(name)
                .setOutcome(outcome);
        if (!method.isEmpty()) {
            builder.setMethod(method);
        }
        if (ctx.timestamp() != null) {
            builder.setStartedAt(ctx.timestamp()).setCompletedAt(ctx.timestamp());
        }
        if (!ctx.modelInfo().model().isEmpty()) {
            builder.setModel(ReceiptSecretHygiene.boundedCodePoints(
                    ctx.modelInfo().model(), 256));
        }
        if (!ctx.modelInfo().modelVersion().isEmpty()) {
            builder.setModelVersion(ReceiptSecretHygiene.boundedCodePoints(
                    ctx.modelInfo().modelVersion(), 512));
        }
        if (!summary.isEmpty()) {
            builder.setSummary(summary);
        }
        return builder.build();
    }
}
