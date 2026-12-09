package ai.protomolt.proto.delegation.receipt;

import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.receipt.DelegationMilestoneAccumulator.WorkerEpoch;
import ai.protomolt.proto.delegation.receipt.DelegationTranscriptDisclosure.DisclosedTask;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import ai.protomolt.proto.receipt.RecordArtifact;
import ai.protomolt.proto.receipt.RecordSubject;
import ai.protomolt.proto.receipt.WorkRecord;
import ai.protomolt.proto.receipt.WorkRecords;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Projects a task's delegation transcript into a work-record manifest: the
 * receipt a delegation hands over, the way a workflow run hands over its
 * evidence. The projector adds nothing the transcript did not record.
 *
 * <p>The record's steps are the task's lifecycle milestones (offer,
 * acceptance, verified checkpoints, each candidate with its review outcome,
 * and the terminal settlement) with the scrubbed recorded words as their
 * summaries. Full fidelity rides as an artifact: the task transcript's own
 * deterministic bytes are referenced by digest, so a relying party holding the
 * transcript can check it against the record, and one holding only the record
 * knows exactly which transcript it attests.
 */
public final class DelegationRecordProjector {

    /** The evidence policy's identity. */
    public static final String POLICY_ID = "delegation-task-evidence";

    /** The evidence policy's version. */
    public static final String POLICY_VERSION = "1";

    /**
     * The evidence policy: the denominator every completeness claim on a
     * delegation-task record is evaluated against. The policy digest signed
     * into each record is the SHA-256 of exactly this text.
     */
    public static final String POLICY = """
            A complete delegation-task record carries: the task, worker, and \
            offered-spec identity; one step per lifecycle milestone (offer, \
            acceptance, each completion candidate with its review outcome, \
            and the terminal fact) with the recorded words as summaries; the \
            accepted candidate's referenced artifacts by digest; and the \
            transcript's own deterministic bytes by digest. A record is \
            partial when the task ended without acceptance, and its missing \
            reasons say what the evidence cannot show.""";

    /**
     * The transcript artifact's media type. The manifest's media-type rule
     * admits no parameters, so which message the bytes decode as is stated by
     * the policy text rather than a type parameter.
     */
    static final String TRANSCRIPT_MEDIA_TYPE = "application/x-protobuf";

    private DelegationRecordProjector() {
    }

    /** SHA-256 of {@link #POLICY}; the digest each record signs. */
    public static String policySha256() {
        return WorkRecords.sha256Hex(POLICY.getBytes(StandardCharsets.UTF_8));
    }

    /** The identity a record is issued under; matches the workflow projector's shape. */
    public record Issuance(String recordId, String issuer, String keyId,
                           Timestamp issuedAt, String priorManifestSha256) {
        public Issuance {
            Objects.requireNonNull(recordId, "recordId");
            Objects.requireNonNull(issuer, "issuer");
            Objects.requireNonNull(keyId, "keyId");
            Objects.requireNonNull(issuedAt, "issuedAt");
            Objects.requireNonNull(priorManifestSha256, "priorManifestSha256");
        }
    }

    /**
     * Complete output of projecting or disclosing a task's reduced delegation transcript:
     * the canonical {@link WorkRecord} manifest, the deduplicated (and optionally masked)
     * task {@link Transcript} referenced by the manifest's transcript artifact, and any
     * schema field paths removed by a disclosure policy.
     */
    public record Projection(WorkRecord manifest, Transcript taskTranscript,
                             List<String> maskedPaths) {
        public Projection {
            Objects.requireNonNull(manifest, "manifest");
            Objects.requireNonNull(taskTranscript, "taskTranscript");
            maskedPaths = List.copyOf(Objects.requireNonNull(maskedPaths, "maskedPaths"));
        }
    }

    /**
     * Validates and reduces an authoritative {@link Transcript} through
     * {@link DelegationReducer} and projects {@code taskId} into a canonical
     * {@link WorkRecord} manifest.
     */
    public static WorkRecord project(Transcript transcript, String taskId, Issuance issuance) {
        return projectDetailed(transcript, taskId, issuance).manifest();
    }

    /**
     * Validates and reduces an authoritative {@link Transcript} through
     * {@link DelegationReducer} and returns both the canonical {@link WorkRecord}
     * manifest and the deduplicated task {@link Transcript} artifact it attests.
     */
    public static Projection projectDetailed(Transcript transcript, String taskId,
                                             Issuance issuance) {
        VerifiedTask verified = verifyAndExtract(transcript, taskId);
        WorkRecord manifest = buildManifest(new ManifestInput(
                taskId, verified.taskEntries(), verified.sessionsByEntry(),
                issuance, null));
        Transcript taskTranscript = Transcript.newBuilder()
                .addAllEntries(verified.taskEntries())
                .build();
        return new Projection(manifest, taskTranscript, List.of());
    }

    /**
     * Validates and reduces {@code transcript}, applies sensitivity masking for
     * {@code maskClasses} prior to projection, and emits a whole {@link WorkRecord}
     * linked to {@code discloseOf} via {@link ai.protomolt.proto.receipt.Disclosure}.
     */
    public static Projection disclose(Transcript transcript, String taskId, Issuance issuance,
                                      List<String> maskClasses, String discloseOf) {
        VerifiedTask verified = verifyAndExtract(transcript, taskId);
        DisclosedTask disclosed = DelegationTranscriptDisclosure.apply(
                verified.taskEntries(), verified.sessionsByEntry(), maskClasses, discloseOf);
        WorkRecord manifest = buildManifest(new ManifestInput(
                taskId,
                disclosed.taskTranscript().getEntriesList(),
                disclosed.epochs(),
                issuance,
                disclosed));
        return new Projection(manifest, disclosed.taskTranscript(), disclosed.maskedPaths());
    }

    /**
     * Extracts the deduplicated, reduced {@link Transcript} slice for {@code taskId}
     * after verifying that {@code transcript} reduces cleanly with zero findings.
     */
    public static Transcript canonicalTaskTranscript(Transcript transcript, String taskId) {
        VerifiedTask verified = verifyAndExtract(transcript, taskId);
        return Transcript.newBuilder().addAllEntries(verified.taskEntries()).build();
    }

    /**
     * Derives a deterministic issuance timestamp from the task's latest recorded frame
     * in {@code transcript} so replays and restarts produce identical record digests.
     */
    public static Timestamp deterministicIssuedAt(Transcript transcript, String taskId) {
        VerifiedTask verified = verifyAndExtract(transcript, taskId);
        for (int i = verified.taskEntries().size() - 1; i >= 0; i--) {
            Timestamp sentAt = entryTimestamp(verified.taskEntries().get(i));
            if (sentAt != null) {
                return sentAt;
            }
        }
        return Timestamp.getDefaultInstance();
    }

    /**
     * Projects one task's transcript entries into a manifest. A task still in
     * flight is refused because a record claims what a delegation produced and a
     * live task is still producing; a cancelled, failed, rejected, blocked, or
     * expired task projects as a partial record with reasons.
     *
     * @param taskId the task the entries record
     * @param entries the task's transcript entries, in recorded order
     * @param issuance issuance identity and timestamp metadata
     * @return canonical work-record manifest
     */
    public static WorkRecord project(String taskId, List<TranscriptEntry> entries,
                                     Issuance issuance) {
        Objects.requireNonNull(taskId, "taskId");
        Objects.requireNonNull(entries, "entries");
        Objects.requireNonNull(issuance, "issuance");
        List<TranscriptEntry> deduplicated = new ArrayList<>(entries.size());
        List<WorkerEpoch> epochs = new ArrayList<>(entries.size());
        Map<String, ByteString> seenFrames = new HashMap<>();
        Map<String, WorkerEpoch> activeWorkerEpochs = new HashMap<>();

        for (TranscriptEntry entry : entries) {
            Objects.requireNonNull(entry, "entry");
            if (!acceptDeduplicated(entry, seenFrames)) {
                continue;
            }
            if (isSessionFrame(entry)) {
                updateWorkerEpoch(entry, activeWorkerEpochs);
                continue;
            }
            String entryTask = entryTaskId(entry);
            if (!entryTask.isEmpty() && !entryTask.equals(taskId)) {
                continue;
            }
            deduplicated.add(entry);
            epochs.add(activeWorkerEpochs.getOrDefault(entry.getWorkerId(), WorkerEpoch.EMPTY));
        }
        return buildManifest(new ManifestInput(
                taskId, deduplicated, epochs, issuance, null));
    }

    private static VerifiedTask verifyAndExtract(Transcript transcript, String taskId) {
        Objects.requireNonNull(transcript, "transcript");
        Objects.requireNonNull(taskId, "taskId");
        if (!Formats.isUuid(taskId)) {
            throw new IllegalArgumentException("taskId must be a UUID: " + taskId);
        }
        try {
            DelegationValidation.validate(transcript);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(
                    "transcript failed structural validation: "
                            + ReceiptSecretHygiene.scrub(invalid.getMessage()),
                    invalid);
        }
        DelegationReducer.Result reduced = new DelegationReducer().reduce(transcript);
        if (!reduced.clean()) {
            DelegationReducer.Finding first = reduced.findings().getFirst();
            throw new IllegalArgumentException(
                    "transcript failed lifecycle reduction (" + first.kind()
                            + " at frame '" + first.frameId() + "'): "
                            + ReceiptSecretHygiene.scrub(first.error()));
        }
        DelegationReducer.TaskState state = reduced.tasks().get(taskId);
        if (state == null) {
            throw new IllegalArgumentException("task '" + taskId
                    + "' has no recorded offer; there is no contract to attest");
        }
        if (!isTerminalPhase(state.phase())) {
            throw new IllegalArgumentException(
                    "only a terminal task projects into a work record; task '" + taskId
                            + "' is still in flight (" + state.phase() + ")");
        }

        List<TranscriptEntry> taskEntries = new ArrayList<>();
        List<WorkerEpoch> epochs = new ArrayList<>();
        Map<String, ByteString> seenFrames = new HashMap<>();
        Map<String, WorkerEpoch> activeEpochs = new HashMap<>();
        for (TranscriptEntry entry : transcript.getEntriesList()) {
            if (!acceptDeduplicated(entry, seenFrames)) {
                continue;
            }
            if (isSessionFrame(entry)) {
                updateWorkerEpoch(entry, activeEpochs);
                continue;
            }
            if (taskId.equals(entryTaskId(entry))) {
                taskEntries.add(entry);
                epochs.add(activeEpochs.getOrDefault(entry.getWorkerId(), WorkerEpoch.EMPTY));
            }
        }
        return new VerifiedTask(taskEntries, epochs);
    }

    private record ManifestInput(
            String taskId,
            List<TranscriptEntry> entries,
            List<WorkerEpoch> epochs,
            Issuance issuance,
            DisclosedTask disclosed) {
    }

    private static WorkRecord buildManifest(ManifestInput input) {
        Objects.requireNonNull(input.issuance(), "issuance");
        boolean hideInternal = input.disclosed() != null && input.disclosed().stripInternalProse();
        DelegationMilestoneAccumulator acc = new DelegationMilestoneAccumulator(hideInternal);

        for (int i = 0; i < input.entries().size(); i++) {
            TranscriptEntry entry = input.entries().get(i);
            WorkerEpoch epoch = i < input.epochs().size() ? input.epochs().get(i) : WorkerEpoch.EMPTY;
            acc.accept(entry, epoch);
        }
        if (acc.spec() == null) {
            throw new IllegalArgumentException("task '" + input.taskId()
                    + "' has no recorded offer; there is no contract to attest");
        }
        if (acc.completeness() == null) {
            throw new IllegalArgumentException(
                    "only a terminal task projects into a work record; task '" + input.taskId()
                            + "' is still in flight");
        }

        String specDigest = input.disclosed() != null && !input.disclosed().specSha256().isEmpty()
                ? input.disclosed().specSha256()
                : WorkRecords.fingerprint(acc.spec());

        Issuance issuance = input.issuance();
        WorkRecord.Builder manifest = WorkRecord.newBuilder()
                .setManifestVersion(WorkRecords.MANIFEST_VERSION)
                .setRecordId(issuance.recordId())
                .setIssuer(issuance.issuer())
                .setKeyId(issuance.keyId())
                .setIssuedAt(issuance.issuedAt())
                .setPriorManifestSha256(issuance.priorManifestSha256())
                .setSubject(RecordSubject.newBuilder()
                        .setKind(WorkRecords.SUBJECT_KIND_DELEGATION_TASK)
                        .setTaskId(input.taskId())
                        .setWorkerId(acc.workerId())
                        .setSpecSha256(specDigest))
                .addAllSteps(acc.steps())
                .setCompleteness(acc.completeness().build());

        if (input.disclosed() != null) {
            manifest.setDisclosure(input.disclosed().disclosure());
        }

        Map<String, RecordArtifact> orderedArtifacts = new LinkedHashMap<>();
        CompletionCandidate accepted = acc.acceptedCandidate();
        if (accepted != null) {
            for (ArtifactReference reference : accepted.getArtifactsList()) {
                putArtifact(orderedArtifacts, reference);
            }
            List<CheckEvidence> sortedChecks = new ArrayList<>(accepted.getEvidenceList());
            sortedChecks.sort(Comparator.comparing(CheckEvidence::getCheckName));
            for (CheckEvidence evidence : sortedChecks) {
                for (ArtifactReference reference : evidence.getArtifactsList()) {
                    putArtifact(orderedArtifacts, reference);
                }
            }
        }
        for (ArtifactReference checkpointState : acc.checkpointArtifacts()) {
            putArtifact(orderedArtifacts, checkpointState);
        }
        manifest.addAllArtifacts(orderedArtifacts.values());

        byte[] transcriptBytes = WorkRecords.deterministicBytes(
                Transcript.newBuilder().addAllEntries(input.entries()).build());
        manifest.addArtifacts(RecordArtifact.newBuilder()
                .setSha256(WorkRecords.sha256Hex(transcriptBytes))
                .setMediaType(TRANSCRIPT_MEDIA_TYPE)
                .setSizeBytes(transcriptBytes.length)
                .setRedacted(input.disclosed() != null)
                .build());
        return manifest.build();
    }

    private static void putArtifact(Map<String, RecordArtifact> sink,
                                    ArtifactReference reference) {
        sink.putIfAbsent(reference.getSha256(), RecordArtifact.newBuilder()
                .setSha256(reference.getSha256())
                .setMediaType(reference.getMediaType())
                .setSizeBytes(reference.getSizeBytes())
                .setRedacted(reference.getRedacted())
                .build());
    }

    private static boolean isTerminalPhase(DelegationReducer.Phase phase) {
        return phase == DelegationReducer.Phase.ACCEPTED
                || phase == DelegationReducer.Phase.CANCELLED
                || phase == DelegationReducer.Phase.EXPIRED
                || phase == DelegationReducer.Phase.FAILED
                || phase == DelegationReducer.Phase.REJECTED
                || phase == DelegationReducer.Phase.BLOCKED;
    }

    private static boolean acceptDeduplicated(TranscriptEntry entry,
                                              Map<String, ByteString> seenFrames) {
        String id = frameId(entry);
        if (id.isEmpty()) {
            return true;
        }
        ByteString encoded = entry.toByteString();
        ByteString prior = seenFrames.putIfAbsent(id, encoded);
        if (prior == null) {
            return true;
        }
        if (!prior.equals(encoded)) {
            throw new IllegalArgumentException(
                    "conflicting duplicate frame_id '" + id + "' in delegation transcript");
        }
        return false;
    }

    private static void updateWorkerEpoch(TranscriptEntry entry,
                                          Map<String, WorkerEpoch> activeEpochs) {
        String worker = entry.getWorkerId();
        WorkerEpoch current = activeEpochs.getOrDefault(worker, WorkerEpoch.EMPTY);
        if (entry.getLane() == Lane.LANE_WORKER && entry.getWorkerFrame().hasHello()) {
            WorkerHello hello = entry.getWorkerFrame().getHello();
            activeEpochs.put(worker, new WorkerEpoch(
                    "", hello.getModel(), hello.getModelVersion()));
        } else if (entry.getLane() == Lane.LANE_COORDINATOR
                && entry.getCoordinatorFrame().hasAdmission()) {
            String sessionId = entry.getCoordinatorFrame().getAdmission().getAdmitted()
                    ? entry.getCoordinatorFrame().getAdmission().getSessionId()
                    : "";
            activeEpochs.put(worker, new WorkerEpoch(
                    sessionId, current.model(), current.modelVersion()));
        }
    }

    private static boolean isSessionFrame(TranscriptEntry entry) {
        if (entry.hasWorkerFrame()) {
            return entry.getWorkerFrame().hasHello();
        }
        return entry.hasCoordinatorFrame() && entry.getCoordinatorFrame().hasAdmission();
    }

    private static String frameId(TranscriptEntry entry) {
        if (entry.hasWorkerFrame()) {
            return entry.getWorkerFrame().getFrameId();
        }
        return entry.hasCoordinatorFrame() ? entry.getCoordinatorFrame().getFrameId() : "";
    }

    private static String entryTaskId(TranscriptEntry entry) {
        if (entry.hasWorkerFrame()) {
            return entry.getWorkerFrame().getTaskId();
        }
        return entry.hasCoordinatorFrame() ? entry.getCoordinatorFrame().getTaskId() : "";
    }

    private static Timestamp entryTimestamp(TranscriptEntry entry) {
        if (entry.hasWorkerFrame() && entry.getWorkerFrame().hasSentAt()) {
            return entry.getWorkerFrame().getSentAt();
        }
        if (entry.hasCoordinatorFrame() && entry.getCoordinatorFrame().hasSentAt()) {
            return entry.getCoordinatorFrame().getSentAt();
        }
        return null;
    }

    private record VerifiedTask(List<TranscriptEntry> taskEntries,
                                List<WorkerEpoch> sessionsByEntry) {
    }
}
