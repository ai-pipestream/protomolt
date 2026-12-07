package ai.protomolt.proto.repo.admission;

import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;

/**
 * Reads validated concept occurrences from a complete retained CORE or PARSED fragment.
 * <p>
 * Authorization and exact-revision manifest association belong to the caller. This reader
 * verifies fragment manifest identity and delegates retained schema and occurrence replay to
 * {@link DocumentRetainedDefinitions#replayFragment}, without querying a live schema registry
 * or re-evaluating concept scheme membership against the current concept scheme catalog.
 * <p>
 * The supplied {@link DocumentRetainedDefinitions.Reader} returns already-buffered bytes;
 * the host must bound artifact reads before allocation. Reservations passed here cover the
 * retained schema cache and candidate admission lifetime.
 */
public final class DocumentRetainedConcepts {
    private final DocumentRetainedDefinitions.Reader artifacts;
    private final DocumentSchemaAdmission.Limits limits;
    private final DocumentAdmissionReservations reservations;
    private final Runnable control;

    /**
     * Creates a retained concept reader.
     *
     * @param artifacts retained artifact reader; never returns null
     * @param limits host byte and binding bounds enforced before and during decoding
     * @param reservations host memory reservation sink for retained schemas and admission
     * @param control cooperative cancellation / deadline callback invoked across work steps
     * @throws NullPointerException when any argument is null
     */
    public DocumentRetainedConcepts(
            DocumentRetainedDefinitions.Reader artifacts,
            DocumentSchemaAdmission.Limits limits,
            DocumentAdmissionReservations reservations,
            Runnable control) {
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.reservations = Objects.requireNonNull(reservations, "reservations");
        this.control = Objects.requireNonNull(control, "control");
    }

    /**
     * Decodes one complete CORE or PARSED fragment under the validation record of its exact revision.
     *
     * @param docId expected non-blank document ID
     * @param data complete single-frame {@link PartData} ({@code offset == 0}, {@code last == true})
     * @param entry matching {@code PART_STATE_PRESENT} manifest entry for the part
     * @param validation exact-revision validation record with content status and bindings
     * @param evaluatedAt timestamp of the revision commit used for rule evaluation
     * @return validated concept tags held by the fragment in field order
     * @throws IllegalArgumentException when inputs are malformed, incomplete, or carry unknown fields
     * @throws CancellationException when the thread is interrupted or {@code control} cancels execution
     * @throws DocumentCandidateAdmission.BudgetExhausted when fragment, evidence, retained byte,
     *         binding, wire, or decoded payload limits are exceeded
     * @throws DocumentSchemaAdmission.DataLoss when fragment digests, retained schemas, rules,
     *         or typed/opaque occurrence records are missing, corrupt, or inconsistent
     */
    public List<DocumentConcepts.Tag> read(
            String docId,
            PartData data,
            PartManifestEntry entry,
            RevisionValidation validation,
            Instant evaluatedAt) {
        active();
        validateInputs(docId, data, entry, validation, evaluatedAt);
        var decoded = DocumentRetainedDefinitions.replayFragment(
                new DocumentRetainedDefinitions.FragmentReplay(
                        docId, data.getSelector(), data.getData(), validation, evaluatedAt),
                artifacts,
                limits,
                reservations,
                this::active);
        return decoded.partConcepts().stream().map(DocumentCandidateAdmission.PartConcept::tag).toList();
    }

    /** Bind the complete ordered manifest to its authorized admission record. */
    public DocumentRetainedDefinitions.Verdict verdict(List<PartManifestEntry> parts, RevisionValidation validation) {
        active();
        return new DocumentRetainedDefinitions.Verdict(parts, validation, limits, this::active);
    }

    /** Project a complete frame against evidence verified for the revision being read. */
    public List<DocumentConcepts.Tag> read(String docId, PartData data, DocumentRetainedDefinitions.Verdict verdict) {
        active();
        requireFrame(data);
        var decoded = verdict.replay(docId, data.getSelector(), data.getData(), artifacts, limits, reservations, this::active);
        return decoded.partConcepts().stream().map(DocumentCandidateAdmission.PartConcept::tag).toList();
    }

    private void active() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("retained concept read interrupted");
        }
        control.run();
    }

    private void requireFrame(PartData data) {
        DocumentSchemaAssetBinding.rejectUnknownFields(data, this::active, "Unknown fields in retained frame");
        var selector = data.getSelector();
        if (data.getOffset() != 0 || !data.getLast() || !selector.hasPart()
                || (selector.getPart() != DocumentPart.DOCUMENT_PART_CORE
                && selector.getPart() != DocumentPart.DOCUMENT_PART_PARSED)) {
            throw new IllegalArgumentException("A complete CORE or PARSED fragment is required");
        }
        if (data.getData().size() > limits.maxFragmentBytes()) {
            throw new DocumentCandidateAdmission.BudgetExhausted("Retained fragment exceeds byte limit", null);
        }
    }

    private void validateInputs(
            String docId,
            PartData data,
            PartManifestEntry entry,
            RevisionValidation validation,
            Instant evaluatedAt) {
        if (docId == null || docId.isBlank()) {
            throw new IllegalArgumentException("Document identity required");
        }
        Objects.requireNonNull(data, "retained fragment data");
        Objects.requireNonNull(entry, "retained manifest entry");
        Objects.requireNonNull(validation, "retained validation record");
        Objects.requireNonNull(evaluatedAt, "evaluation timestamp");
        requireEvidenceWithinLimit(validation);
        DocumentSchemaAssetBinding.rejectUnknownFields(entry, this::active, "Unknown fields in retained entry");
        DocumentSchemaAssetBinding.rejectUnknownFields(validation, this::active, "Unknown fields in retained validation");

        requireFrame(data);
        var selector = data.getSelector();
        if (validation.getStatus() != ValidationStatus.VALIDATION_STATUS_TYPED_VALID
                && validation.getStatus() != ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED) {
            throw new DocumentSchemaAdmission.DataLoss(
                    "Expected validated or accepted opaque content, got status: " + validation.getStatus());
        }
        boolean hasOpaque = validation.getOpaqueOccurrencesCount() != 0;
        if ((validation.getStatus() == ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED) != hasOpaque) {
            throw new DocumentSchemaAdmission.DataLoss("Validation status disagrees with retained opaque occurrences");
        }
        boolean partHasOpaque = validation.getOpaqueOccurrencesList().stream()
                .anyMatch(o -> o.getOccurrence().getPart().equals(selector));
        if (entry.getOpaque() != partHasOpaque) {
            throw new DocumentSchemaAdmission.DataLoss("Manifest opaque flag disagrees with retained occurrences");
        }
        if (!entry.getSelector().equals(selector)
                || entry.getState() != PartState.PART_STATE_PRESENT
                || entry.getSizeBytes() != data.getData().size()
                || !entry.getSha256().equals(DocumentSchemaOccurrences.sha256(data.getData(), this::active))) {
            throw new DocumentSchemaAdmission.DataLoss("Fragment differs from retained manifest identity");
        }
    }

    /**
     * Checks the evidence budget before snapshot validation and RDF serialization.
     *
     * @param validation exact-revision evidence supplied to the projection
     * @throws DocumentCandidateAdmission.BudgetExhausted when the record exceeds the host's limit
     */
    public void requireEvidenceWithinLimit(RevisionValidation validation) {
        if (validation.getSerializedSize() > limits.maxEvidenceBytes()) {
            throw new DocumentCandidateAdmission.BudgetExhausted(
                    "Retained validation exceeds evidence byte limit", null);
        }
    }
}
