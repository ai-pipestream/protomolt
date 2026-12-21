package ai.protomolt.proto.delegation.receipt;

import ai.protomolt.proto.delegation.lifecycle.DelegationWorkerView;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.receipt.DelegationRecordProjector.Issuance;
import ai.protomolt.proto.delegation.receipt.DelegationRecordProjector.Projection;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordRequest;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordResponse;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.receipt.RecordSigner;
import ai.protomolt.proto.receipt.SignedWorkRecord;
import ai.protomolt.proto.receipt.WorkRecordLog;
import ai.protomolt.proto.receipt.WorkRecordLogEntry;
import ai.protomolt.proto.receipt.WorkRecords;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Timestamp;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Projects authoritative delegation transcripts from a {@link TranscriptRepository}
 * through {@link DelegationRecordProjector}, signs canonical {@link SignedWorkRecord}
 * containers with {@link RecordSigner}, and appends idempotently to an optional
 * {@link WorkRecordLogSink}.
 *
 * <p>Re-projecting an unchanged terminal transcript state across restarts or duplicate
 * replays derives the exact same deterministic issuance timestamp and canonical manifest
 * bytes, returning the identical {@code manifest_digest} without appending a duplicate
 * transparency-log entry. Attempting to reuse an existing {@code record_id} for a
 * different manifest digest fails closed to prevent transparency equivocation.
 */
public final class DelegationReceiptPipeline {

    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    private final TranscriptRepository transcripts;
    private final String issuer;
    private final RecordSigner signer;
    private final WorkRecordLogSink transparencyLog;
    private final ReentrantLock publicationLock = new ReentrantLock();

    /**
     * Creates a receipt pipeline without a transparency-log sink.
     *
     * @param transcripts authoritative delegation transcript repository
     * @param issuer issuing party slug signed into every manifest
     * @param signer Ed25519 record signer
     */
    public DelegationReceiptPipeline(TranscriptRepository transcripts, String issuer,
                                     RecordSigner signer) {
        this(transcripts, issuer, signer, null);
    }

    /**
     * Creates a receipt pipeline with optional idempotent transparency-log publication.
     *
     * @param transcripts authoritative delegation transcript repository
     * @param issuer issuing party slug signed into every manifest
     * @param signer Ed25519 record signer
     * @param transparencyLog optional {@code work-records} transparency log sink
     */
    public DelegationReceiptPipeline(TranscriptRepository transcripts, String issuer,
                                     RecordSigner signer, WorkRecordLogSink transparencyLog) {
        this.transcripts = Objects.requireNonNull(transcripts, "transcripts");
        this.issuer = Objects.requireNonNull(issuer, "issuer");
        this.signer = Objects.requireNonNull(signer, "signer");
        this.transparencyLog = transparencyLog;
    }

    /**
     * Projects (or discloses), signs, and idempotently logs one terminal delegated task's
     * work record.
     *
     * @param request validated export request
     * @return signed container, canonical task transcript bytes, manifest digest, and log status
     */
    public ExportDelegationWorkRecordResponse export(ExportDelegationWorkRecordRequest request) {
        Objects.requireNonNull(request, "request");
        validateRequest(request);

        Transcript transcript;
        try {
            transcript = transcripts.load().orElseThrow(() -> new IllegalArgumentException(
                    "task '" + request.getTaskId()
                            + "' has no recorded offer; there is no contract to attest"));
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "delegation transcript read failed: "
                            + ReceiptSecretHygiene.scrub(e.getMessage()),
                    e);
        }

        String recordId = request.getRecordId().isEmpty()
                ? "record-" + request.getTaskId()
                : request.getRecordId();
        Timestamp issuedAt = DelegationRecordProjector.deterministicIssuedAt(
                transcript, request.getTaskId());
        Issuance issuance = new Issuance(
                recordId, issuer, signer.keyId(), issuedAt, request.getPriorManifestSha256());

        Projection projection = DelegationRecordProjector.projectDetailed(
                transcript, request.getTaskId(), issuance);
        String unmaskedDigest = WorkRecords.sha256Hex(WorkRecords.canonicalBytes(projection.manifest()));
        boolean privateFields = projection.taskTranscript().getEntriesList().stream()
                .anyMatch(DelegationWorkerView::hasPrivateFields);
        var classes = new ArrayList<>(request.getMaskClassesList());
        if (privateFields && !classes.contains(DelegationTranscriptDisclosure.CLASS_COORDINATOR)) {
            classes.add(DelegationTranscriptDisclosure.CLASS_COORDINATOR);
        }
        if (request.getMaskClassesCount() > 0) {
            verifySource(transcript, request, issuance, privateFields, classes);
        }
        if (!classes.isEmpty()) {
            String source = request.getMaskClassesCount() > 0 ? request.getDiscloseOf()
                    : unmaskedDigest;
            projection = DelegationRecordProjector.disclose(
                    transcript, request.getTaskId(), issuance, classes, source);
        }

        SignedWorkRecord signed = signer.sign(projection.manifest());
        String manifestDigest = WorkRecords.sha256Hex(signed.getManifest().toByteArray());
        boolean appended = publishToTransparencyLog(
                recordId, manifestDigest, request, classes, unmaskedDigest);

        byte[] transcriptBytes = WorkRecords.deterministicBytes(projection.taskTranscript());
        Base64.Encoder encoder = Base64.getEncoder();
        return ExportDelegationWorkRecordResponse.newBuilder()
                .setRecordBase64(encoder.encodeToString(signed.toByteArray()))
                .setTranscriptBase64(encoder.encodeToString(transcriptBytes))
                .setManifestDigest(manifestDigest)
                .setRecordId(recordId)
                .addAllMaskedPaths(projection.maskedPaths())
                .setLogAppended(appended)
                .build();
    }

    /**
     * A digest in the log identifies issuance parameters, not a task. Rebuild the
     * source from the current task before trusting the link or signing a child.
     */
    private void verifySource(Transcript transcript, ExportDelegationWorkRecordRequest request,
                              Issuance child, boolean privateFields, List<String> masks) {
        String digest = request.getDiscloseOf();
        String taskId = request.getTaskId();
        WorkRecordLogEntry entry = transparencyLog == null ? null : transparencyLog.load().stream()
                .flatMap(log -> log.getEntriesList().stream())
                .filter(item -> issuer.equals(item.getIssuer()) && digest.equals(item.getManifestSha256()))
                .findFirst().orElseThrow(() -> new IllegalArgumentException(
                        "disclose_of is not published by this issuer"));
        // Without a log, the original task export has a deterministic default identity.
        Issuance source = new Issuance(entry == null ? "record-" + taskId : entry.getRecordId(),
                issuer, entry == null || entry.getSigningKeyId().isEmpty() ? signer.keyId() : entry.getSigningKeyId(),
                child.issuedAt(), entry == null ? "" : entry.getPriorManifestSha256());
        Projection original = DelegationRecordProjector.projectDetailed(transcript, taskId, source);
        String originalDigest = WorkRecords.sha256Hex(WorkRecords.canonicalBytes(original.manifest()));
        if (digest.equals(originalDigest)) {
            return;
        }
        Projection projected;
        if (entry != null && !entry.getDisclosureSourceSha256().isEmpty()) {
            if (!originalDigest.equals(entry.getUnmaskedManifestSha256())) {
                throw new IllegalArgumentException("disclose_of refers to a different task projection");
            }
            var inherited = entry.getDisclosureMaskClassesList();
            if (!masks.containsAll(inherited)) {
                throw new IllegalArgumentException("disclose_of requires retaining all source masks");
            }
            projected = DelegationRecordProjector.disclose(transcript, taskId, source, inherited,
                    entry.getDisclosureSourceSha256());
        } else if (privateFields) {
            projected = DelegationRecordProjector.disclose(transcript, taskId, source,
                    List.of(DelegationTranscriptDisclosure.CLASS_COORDINATOR), originalDigest);
        } else {
            throw new IllegalArgumentException("disclose_of does not identify this task's source manifest");
        }
        if (!digest.equals(WorkRecords.sha256Hex(WorkRecords.canonicalBytes(projected.manifest())))) {
            throw new IllegalArgumentException("disclose_of does not identify this task's source manifest");
        }
    }

    private boolean publishToTransparencyLog(String recordId, String manifestDigest,
                                             ExportDelegationWorkRecordRequest request, List<String> classes,
                                             String unmaskedDigest) {
        String priorManifestSha256 = request.getPriorManifestSha256();
        if (transparencyLog == null) {
            return false;
        }
        publicationLock.lock();
        try {
            WorkRecordLog current = transparencyLog.load()
                    .orElse(WorkRecordLog.getDefaultInstance());
            for (WorkRecordLogEntry existing : current.getEntriesList()) {
                if (existing.getIssuer().equals(issuer)
                        && existing.getRecordId().equals(recordId)) {
                    if (existing.getManifestSha256().equals(manifestDigest)
                            && existing.getPriorManifestSha256().equals(priorManifestSha256)) {
                        return false;
                    }
                    throw new IllegalStateException(
                            "record_id '" + recordId + "' is already published under issuer '"
                                    + issuer + "' with digest " + existing.getManifestSha256()
                                    + "; supply a distinct record_id and prior_manifest_sha256"
                                    + " to re-issue");
                }
            }
            var entry = WorkRecordLogEntry.newBuilder().setRecordId(recordId).setIssuer(issuer)
                    .setSigningKeyId(signer.keyId())
                    .setManifestSha256(manifestDigest).setPriorManifestSha256(priorManifestSha256);
            if (!request.getDiscloseOf().isEmpty()) {
                entry.setDisclosureSourceSha256(request.getDiscloseOf()).addAllDisclosureMaskClasses(classes)
                        .setUnmaskedManifestSha256(unmaskedDigest);
            }
            WorkRecordLog updated = current.toBuilder().addEntries(entry).build();
            ValidationResult validated = VALIDATOR.validate(updated);
            if (!validated.valid()) {
                throw new IllegalArgumentException(
                        "work-record transparency log entry violates rules: "
                                + validated.violations());
            }
            transparencyLog.save(updated);
            return true;
        } finally {
            publicationLock.unlock();
        }
    }

    private static void validateRequest(ExportDelegationWorkRecordRequest request) {
        ValidationResult result = VALIDATOR.validate(request);
        if (!result.valid()) {
            ValidationResult.Violation first = result.violations().getFirst();
            throw new IllegalArgumentException(
                    first.path() + ": " + first.message());
        }
    }
}
