package ai.protomolt.proto.repo.admission;

import ai.protomolt.proto.descriptors.ClosedDescriptorSet;
import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.OccurrenceLocator;
import ai.protomolt.proto.repo.v2.OpaqueOccurrence;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ResolvedOccurrence;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;

/**
 * Reads validated concept occurrences from a complete retained CORE or PARSED fragment.
 * <p>
 * Authorization and exact-revision manifest association belong to the caller. This reader
 * verifies retained artifact digests and every typed and opaque occurrence under the
 * revision's stored schemas without querying a live schema registry or re-evaluating
 * concept scheme membership against live mounts.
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
     * @param data complete single-frame {@link PartData} (`offset == 0`, `last == true`)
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
        var selector = data.getSelector();
        var records = extractPartRecords(selector, validation);

        var leases = new ArrayList<DocumentAdmissionReservations.Lease>();
        var once = createTrackedReader(leases);
        Throwable primaryFailure = null;
        try {
            var schemas = loadSchemas(records, once);
            var part = toV1Part(selector.getPart());
            var attested = attestedOpaque(part, records.opaque());
            var request = new DocumentCandidateAdmission.Request(
                    docId,
                    List.of(new DocumentCandidateAdmission.Fragment(part, data.getData())),
                    schemas.container(),
                    attested);
            try (var result = DocumentCandidateAdmission.check(
                    request,
                    selection -> schemas.byType().get(selection.typeUrl()),
                    limits,
                    reservations,
                    evaluatedAt,
                    this::active,
                    DocumentSchemaAdmission.ADMITTED_VALIDATOR)) {
                return verifyResult(result, selector, part, records);
            }
        } catch (DocumentRetainedSchemaAssets.LimitExceeded
                 | ClosedDescriptorSet.LimitExceededException budget) {
            var wrapped = new DocumentCandidateAdmission.BudgetExhausted(
                    "Retained schema limit exceeded: " + budget.getMessage(), budget);
            primaryFailure = wrapped;
            throw wrapped;
        } catch (InvalidProtocolBufferException
                 | DocumentCandidateAdmission.SchemaMissing
                 | DocumentCandidateAdmission.InvalidPayload
                 | DocumentCandidateAdmission.ContentRefused
                 | DocumentCandidateAdmission.OpaqueMismatch
                 | DocumentCandidateAdmission.HostFailure failure) {
            var wrapped = new DocumentSchemaAdmission.DataLoss(
                    "Stored fragment cannot be read with retained schemas", failure);
            primaryFailure = wrapped;
            throw wrapped;
        } catch (RuntimeException | Error failure) {
            primaryFailure = failure;
            throw failure;
        } finally {
            closeLeases(leases, primaryFailure);
        }
    }

    private void active() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("retained concept read interrupted");
        }
        control.run();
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
        requireKnownFields(data);
        requireKnownFields(entry);
        requireKnownFields(validation);

        var selector = data.getSelector();
        if (data.getOffset() != 0 || !data.getLast() || !selector.hasPart()
                || (selector.getPart() != DocumentPart.DOCUMENT_PART_CORE
                && selector.getPart() != DocumentPart.DOCUMENT_PART_PARSED)) {
            throw new IllegalArgumentException("A complete CORE or PARSED fragment is required");
        }
        if (data.getData().size() > limits.maxFragmentBytes()) {
            throw new DocumentCandidateAdmission.BudgetExhausted("Retained fragment exceeds byte limit", null);
        }
        if (validation.getSerializedSize() > limits.maxEvidenceBytes()) {
            throw new DocumentCandidateAdmission.BudgetExhausted(
                    "Retained validation exceeds evidence byte limit", null);
        }
        if (validation.getStatus() != ValidationStatus.VALIDATION_STATUS_TYPED_VALID
                && validation.getStatus() != ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED) {
            throw new DocumentSchemaAdmission.DataLoss(
                    "Retained validation status is not content-admitted: " + validation.getStatus());
        }
        if (validation.getStatus() == ValidationStatus.VALIDATION_STATUS_TYPED_VALID
                && !validation.getOpaqueOccurrencesList().isEmpty()) {
            throw new DocumentSchemaAdmission.DataLoss(
                    "Typed-valid revision cannot retain opaque occurrences");
        }
        if (!entry.getSelector().equals(selector)
                || entry.getState() != PartState.PART_STATE_PRESENT
                || entry.getSizeBytes() != data.getData().size()
                || !entry.getSha256().equals(DocumentSchemaOccurrences.sha256(data.getData(), this::active))) {
            throw new DocumentSchemaAdmission.DataLoss("Fragment differs from retained manifest identity");
        }
    }

    private static void requireKnownFields(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException(
                    "Unknown fields in " + message.getDescriptorForType().getFullName());
        }
    }

    private static PartRecords extractPartRecords(PartSelector selector, RevisionValidation validation) {
        var bindings = validation.getPartSchemasList().stream()
                .filter(binding -> binding.getPart().equals(selector))
                .toList();
        if (bindings.size() != 1) {
            throw new DocumentSchemaAdmission.DataLoss("Part needs exactly one retained schema binding");
        }
        var recorded = validation.getResolvedOccurrencesList().stream()
                .filter(occurrence -> occurrence.getOccurrence().getPart().equals(selector))
                .toList();
        var opaque = validation.getOpaqueOccurrencesList().stream()
                .filter(occurrence -> occurrence.getOccurrence().getPart().equals(selector))
                .toList();
        var locations = new HashSet<OccurrenceLocator>();
        for (var occurrence : recorded) {
            if (!locations.add(occurrence.getOccurrence())) {
                throw new DocumentSchemaAdmission.DataLoss("Duplicate retained occurrence");
            }
        }
        for (var occurrence : opaque) {
            if (!locations.add(occurrence.getOccurrence())) {
                throw new DocumentSchemaAdmission.DataLoss(
                        "Duplicate or both typed and opaque retained occurrence");
            }
        }
        return new PartRecords(bindings.getFirst(), recorded, opaque);
    }

    private DocumentRetainedDefinitions.Reader createTrackedReader(
            List<DocumentAdmissionReservations.Lease> leases) {
        var cached = new HashMap<String, Optional<ByteString>>();
        long[] retainedBytes = {0};
        return hash -> {
            active();
            return cached.computeIfAbsent(hash, key -> {
                var bytes = Objects.requireNonNull(artifacts.read(key), "retained artifact reader result");
                bytes.ifPresent(value -> {
                    if (value.size() > limits.maxRetainedBytes() - retainedBytes[0]) {
                        throw new DocumentCandidateAdmission.BudgetExhausted(
                                "Retained artifact union exceeds limit", null);
                    }
                    leases.add(Objects.requireNonNull(reservations.reserve(value.size()), "reservation lease"));
                    retainedBytes[0] += value.size();
                });
                return bytes;
            });
        };
    }

    private LoadedSchemas loadSchemas(PartRecords records, DocumentRetainedDefinitions.Reader once) {
        var container = DocumentRetainedDefinitions.definition(records.binding().getFragmentSchema(), once);
        var byReference = new HashMap<RepositorySchemaAssetReference, DocumentSchemaAdmission.Definition>();
        var byType = new HashMap<String, DocumentSchemaAdmission.Definition>();
        for (var occurrence : records.recorded()) {
            active();
            if (!byReference.containsKey(occurrence.getSchema())
                    && byReference.size() + 1 >= limits.maxBindings()) {
                throw new DocumentCandidateAdmission.BudgetExhausted(
                        "Retained schema binding count exceeds limit", null);
            }
            var definition = byReference.computeIfAbsent(
                    occurrence.getSchema(), ref -> DocumentRetainedDefinitions.definition(ref, once));
            var previous = byType.putIfAbsent(occurrence.getSchema().getTypeUrl(), definition);
            if (previous != null && !previous.equals(definition)) {
                throw new DocumentSchemaAdmission.DataLoss(
                        "Revision retains conflicting schemas for one type URL");
            }
        }
        return new LoadedSchemas(container, byType);
    }

    private static ai.protomolt.proto.repo.v1.DocumentPart toV1Part(DocumentPart part) {
        return part == DocumentPart.DOCUMENT_PART_CORE
                ? ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE
                : ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_PARSED;
    }

    private static HashSet<DocumentCandidateAdmission.AttestedOpaque> attestedOpaque(
            ai.protomolt.proto.repo.v1.DocumentPart part,
            List<OpaqueOccurrence> opaque) {
        var attested = new HashSet<DocumentCandidateAdmission.AttestedOpaque>();
        for (var occurrence : opaque) {
            attested.add(new DocumentCandidateAdmission.AttestedOpaque(
                    part, occurrence.getOccurrence().getStepsList(), occurrence.getTypeUrl()));
        }
        return attested;
    }

    private static List<DocumentConcepts.Tag> verifyResult(
            DocumentCandidateAdmission.Result result,
            PartSelector selector,
            ai.protomolt.proto.repo.v1.DocumentPart part,
            PartRecords records) {
        if (result instanceof DocumentCandidateAdmission.Rejected rejected) {
            throw new DocumentSchemaAdmission.DataLoss(
                    "Stored fragment fails retained rules: " + rejected.violations().getFirst().message());
        }
        var accepted = (DocumentCandidateAdmission.Accepted) result;
        var found = new HashSet<ResolvedOccurrence>();
        for (var occurrence : accepted.occurrences()) {
            found.add(ResolvedOccurrence.newBuilder()
                    .setOccurrence(OccurrenceLocator.newBuilder().setPart(selector).addAllSteps(occurrence.steps()))
                    .setSchema(occurrence.schema())
                    .setPayloadSha256(occurrence.payloadSha256())
                    .setPayloadLength(occurrence.payloadLength())
                    .build());
        }
        if (!found.equals(new HashSet<>(records.recorded()))) {
            throw new DocumentSchemaAdmission.DataLoss("Typed occurrences differ from retained record");
        }
        var expectedOpaque = new HashSet<DocumentCandidateAdmission.OpaqueFound>();
        for (var occurrence : records.opaque()) {
            expectedOpaque.add(new DocumentCandidateAdmission.OpaqueFound(
                    part,
                    occurrence.getOccurrence().getStepsList(),
                    occurrence.getTypeUrl(),
                    occurrence.getSha256(),
                    occurrence.getLength()));
        }
        if (!expectedOpaque.equals(new HashSet<>(accepted.opaque()))) {
            throw new DocumentSchemaAdmission.DataLoss("Opaque occurrences differ from retained record");
        }
        return accepted.partConcepts().stream().map(DocumentCandidateAdmission.PartConcept::tag).toList();
    }

    private static void closeLeases(
            List<DocumentAdmissionReservations.Lease> leases,
            Throwable primaryFailure) {
        Throwable closeFailure = null;
        for (var lease : leases) {
            try {
                lease.close();
            } catch (RuntimeException | Error failure) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(failure);
                } else if (closeFailure == null) {
                    closeFailure = failure;
                } else {
                    closeFailure.addSuppressed(failure);
                }
            }
        }
        if (closeFailure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (closeFailure instanceof Error error) {
            throw error;
        }
    }

    private record PartRecords(
            PartSchemaBinding binding,
            List<ResolvedOccurrence> recorded,
            List<OpaqueOccurrence> opaque) {}

    private record LoadedSchemas(
            DocumentSchemaAdmission.Definition container,
            Map<String, DocumentSchemaAdmission.Definition> byType) {}
}
