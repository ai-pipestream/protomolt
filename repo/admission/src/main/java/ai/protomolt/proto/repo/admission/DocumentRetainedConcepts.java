package ai.protomolt.proto.repo.admission;

import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.OccurrenceLocator;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ResolvedOccurrence;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Reads concept occurrences from a complete retained CORE or PARSED fragment.
 * Authorization and the exact-revision manifest association belong to the caller. This reader
 * verifies retained artifact hashes and every typed/opaque occurrence, never
 * resolves current schemas or re-evaluates concept membership against live mounts.
 * The artifact Reader returns already-buffered bytes: its host must bound those
 * reads before allocation. Reservations here account for the retained cache and
 * admission lifetime, not an upstream store's initial allocation.
 */
public final class DocumentRetainedConcepts {
    private final DocumentRetainedDefinitions.Reader artifacts;
    private final DocumentSchemaAdmission.Limits limits;
    private final DocumentAdmissionReservations reservations;
    private final Runnable control;

    /** Retained artifact reader, explicit host budgets and cooperative cancellation. */
    public DocumentRetainedConcepts(DocumentRetainedDefinitions.Reader artifacts,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Runnable control) {
        this.artifacts = Objects.requireNonNull(artifacts);
        this.limits = Objects.requireNonNull(limits);
        this.reservations = Objects.requireNonNull(reservations);
        this.control = Objects.requireNonNull(control);
    }

    /** Decode one complete fragment under the validation record of its exact revision. */
    public List<DocumentConcepts.Tag> read(String docId, PartData data, PartManifestEntry entry,
            RevisionValidation validation, Instant evaluatedAt) {
        control.run();
        var selector = data.getSelector();
        if (data.getOffset() != 0 || !data.getLast() || !selector.hasPart()
                || (selector.getPart() != DocumentPart.DOCUMENT_PART_CORE
                && selector.getPart() != DocumentPart.DOCUMENT_PART_PARSED))
            throw new IllegalArgumentException("A complete CORE or PARSED fragment is required");
        if (data.getData().size() > limits.maxFragmentBytes())
            throw new DocumentCandidateAdmission.BudgetExhausted("Retained fragment exceeds byte limit", null);
        if (validation.getSerializedSize() > limits.maxEvidenceBytes())
            throw new DocumentCandidateAdmission.BudgetExhausted("Retained validation exceeds evidence byte limit", null);
        if (!entry.getSelector().equals(selector) || entry.getState() != PartState.PART_STATE_PRESENT
                || entry.getSizeBytes() != data.getData().size()
                || !entry.getSha256().equals(DocumentSchemaOccurrences.sha256(data.getData(), control)))
            throw new DocumentSchemaAdmission.DataLoss("Fragment differs from retained manifest identity");
        var bindings = validation.getPartSchemasList().stream().filter(b -> b.getPart().equals(selector)).toList();
        if (bindings.size() != 1) throw new DocumentSchemaAdmission.DataLoss("Part needs exactly one retained schema binding");
        var recorded = validation.getResolvedOccurrencesList().stream()
                .filter(o -> o.getOccurrence().getPart().equals(selector)).toList();
        var opaque = validation.getOpaqueOccurrencesList().stream()
                .filter(o -> o.getOccurrence().getPart().equals(selector)).toList();
        var locations = new HashSet<OccurrenceLocator>();
        for (var occurrence : recorded)
            if (!locations.add(occurrence.getOccurrence()))
                throw new DocumentSchemaAdmission.DataLoss("Duplicate retained occurrence");
        for (var occurrence : opaque)
            if (!locations.add(occurrence.getOccurrence()))
                throw new DocumentSchemaAdmission.DataLoss("Duplicate or both typed and opaque retained occurrence");
        var cached = new HashMap<String, Optional<ByteString>>();
        var leases = new ArrayList<DocumentAdmissionReservations.Lease>();
        long[] retainedBytes = {0};
        DocumentRetainedDefinitions.Reader once = hash -> {
            control.run();
            return cached.computeIfAbsent(hash, key -> {
                var bytes = artifacts.read(key);
                bytes.ifPresent(value -> {
                    if (value.size() > limits.maxRetainedBytes() - retainedBytes[0])
                        throw new DocumentCandidateAdmission.BudgetExhausted("Retained artifact union exceeds limit", null);
                    leases.add(Objects.requireNonNull(reservations.reserve(value.size()), "reservation lease"));
                    retainedBytes[0] += value.size();
                });
                return bytes;
            });
        };
        try {
            var container = DocumentRetainedDefinitions.definition(bindings.getFirst().getFragmentSchema(), once);
            var byReference = new HashMap<RepositorySchemaAssetReference, DocumentSchemaAdmission.Definition>();
            var byType = new HashMap<String, DocumentSchemaAdmission.Definition>();
            for (var occurrence : recorded) {
                control.run();
                if (!byReference.containsKey(occurrence.getSchema()) && byReference.size() + 1 >= limits.maxBindings())
                    throw new DocumentCandidateAdmission.BudgetExhausted("Retained schema binding count exceeds limit", null);
                var definition = byReference.computeIfAbsent(occurrence.getSchema(),
                        ref -> DocumentRetainedDefinitions.definition(ref, once));
                var previous = byType.putIfAbsent(occurrence.getSchema().getTypeUrl(), definition);
                if (previous != null && !previous.equals(definition))
                    throw new DocumentSchemaAdmission.DataLoss("Revision retains conflicting schemas for one type URL");
            }
            var part = selector.getPart() == DocumentPart.DOCUMENT_PART_CORE
                    ? ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE
                    : ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_PARSED;
            var attested = new HashSet<DocumentCandidateAdmission.AttestedOpaque>();
            for (var occurrence : opaque)
                attested.add(new DocumentCandidateAdmission.AttestedOpaque(part,
                        occurrence.getOccurrence().getStepsList(), occurrence.getTypeUrl()));
            var request = new DocumentCandidateAdmission.Request(docId,
                    List.of(new DocumentCandidateAdmission.Fragment(part, data.getData())), container, attested);
            try (var result = DocumentCandidateAdmission.check(request, selection -> byType.get(selection.typeUrl()),
                    limits, reservations, evaluatedAt, control, DocumentSchemaAdmission.ADMITTED_VALIDATOR)) {
                if (result instanceof DocumentCandidateAdmission.Rejected rejected)
                    throw new DocumentSchemaAdmission.DataLoss("Stored fragment fails retained rules: "
                            + rejected.violations().getFirst().message());
                var accepted = (DocumentCandidateAdmission.Accepted) result;
                var found = new HashSet<ResolvedOccurrence>();
                for (var occurrence : accepted.occurrences())
                    found.add(ResolvedOccurrence.newBuilder().setOccurrence(OccurrenceLocator.newBuilder()
                                    .setPart(selector).addAllSteps(occurrence.steps())).setSchema(occurrence.schema())
                            .setPayloadSha256(occurrence.payloadSha256()).setPayloadLength(occurrence.payloadLength()).build());
                if (!found.equals(new HashSet<>(recorded)))
                    throw new DocumentSchemaAdmission.DataLoss("Typed occurrences differ from retained record");
                var expectedOpaque = new HashSet<DocumentCandidateAdmission.OpaqueFound>();
                for (var occurrence : opaque)
                    expectedOpaque.add(new DocumentCandidateAdmission.OpaqueFound(part,
                            occurrence.getOccurrence().getStepsList(), occurrence.getTypeUrl(),
                            occurrence.getSha256(), occurrence.getLength()));
                if (!expectedOpaque.equals(new HashSet<>(accepted.opaque())))
                    throw new DocumentSchemaAdmission.DataLoss("Opaque occurrences differ from retained record");
                return accepted.partConcepts().stream().map(DocumentCandidateAdmission.PartConcept::tag).toList();
            }
        } catch (InvalidProtocolBufferException | DocumentCandidateAdmission.SchemaMissing
                | DocumentCandidateAdmission.InvalidPayload | DocumentCandidateAdmission.ContentRefused
                | DocumentCandidateAdmission.OpaqueMismatch | DocumentCandidateAdmission.HostFailure failure) {
            throw new DocumentSchemaAdmission.DataLoss("Stored fragment cannot be read with retained schemas", failure);
        } finally {
            leases.forEach(DocumentAdmissionReservations.Lease::close);
        }
    }
}
