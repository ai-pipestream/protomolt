package ai.protomolt.proto.repo.admission;

import ai.protomolt.proto.descriptors.ClosedDescriptorSet;
import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.OccurrenceLocator;
import ai.protomolt.proto.repo.v2.OpaqueOccurrence;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.ResolvedOccurrence;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.CandidateDigestInput;
import ai.protomolt.proto.repo.v2.CandidatePart;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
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
 * Rebuilds schema definitions and replays stored document fragments from the
 * artifacts a revision retained. There is no registry,
 * latest-version lookup or compiler fallback: each reference's canonical metadata,
 * descriptor closure and optional source are read from the retained store and
 * checked against their recorded digests, and every resolved or opaque Any
 * occurrence in a replayed fragment must match the revision's validation record.
 */
public final class DocumentRetainedDefinitions {
    private static final int MIB = 1024 * 1024;
    private static final int MAX_RETAINED_ARTIFACTS = 64;

    /** The largest retained descriptor set a revision can reference: the closure byte limit admission applies. */
    public static final int MAX_DESCRIPTOR_BYTES = 16 * MIB;

    private DocumentRetainedDefinitions() {}

    /** SHA-256 of the ordered part identities recorded at save, independent of read selection. */
    public static String candidateDigest(List<PartManifestEntry> entries, Runnable control) {
        var digest = CandidateDigestInput.newBuilder().setEncodingVersion(1);
        for (var entry : entries) {
            control.run();
            digest.addParts(CandidatePart.newBuilder().setSelector(entry.getSelector()).setState(entry.getState())
                    .setSha256(entry.getSha256()).setLength(entry.getSizeBytes()));
        }
        return DocumentSchemaOccurrences.sha256(digest.build().toByteString(), control);
    }

    /**
     * Admission evidence for one authorized revision. The caller establishes the provenance
     * of the manifest and validation record. A digest alone confers no authority.
     */
    public static final class Verdict {
        private static final ProtoValidator STRUCTURE_ONLY = ProtoValidator.create(List.of());
        private final Map<PartSelector, PartManifestEntry> entries;
        private final RevisionValidation validation;

        public Verdict(List<PartManifestEntry> parts, RevisionValidation validation,
                DocumentSchemaAdmission.Limits limits, Runnable control) {
            if (validation.getSerializedSize() > limits.maxEvidenceBytes())
                throw new DocumentCandidateAdmission.BudgetExhausted("Retained evidence exceeds byte limit", null);
            DocumentSchemaAssetBinding.rejectUnknownFields(validation, control, "Unknown retained validation fields");
            boolean opaque = validation.getOpaqueOccurrencesCount() != 0;
            var expected = opaque ? ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED
                    : ValidationStatus.VALIDATION_STATUS_TYPED_VALID;
            if (validation.getStatus() != expected || (!opaque && validation.getRuleResultsCount() != 0)
                    || !DocumentCandidateAdmission.PROFILE.equals(validation.getValidatorProfile()))
                throw new DocumentSchemaAdmission.DataLoss("Missing or inconsistent admission verdict");
            if (parts.size() > limits.maxFragments())
                throw new DocumentCandidateAdmission.BudgetExhausted("Manifest exceeds part count limit", null);
            var bySelector = new HashMap<PartSelector, PartManifestEntry>();
            for (var entry : parts) {
                control.run();
                if (bySelector.put(entry.getSelector(), entry) != null)
                    throw new DocumentSchemaAdmission.DataLoss("Duplicate manifest selector");
            }
            var bound = new HashSet<PartSelector>();
            for (var binding : validation.getPartSchemasList()) {
                control.run();
                var entry = bySelector.get(binding.getPart());
                if (entry == null || entry.getState() != PartState.PART_STATE_PRESENT
                        || !binding.hasFragmentSchema() || !bound.add(binding.getPart()))
                    throw new DocumentSchemaAdmission.DataLoss("Invalid manifest schema binding");
            }
            for (var entry : parts) {
                if (entry.getState() == PartState.PART_STATE_PRESENT && !bound.contains(entry.getSelector()))
                    throw new DocumentSchemaAdmission.DataLoss("Missing manifest schema binding");
            }
            if (!candidateDigest(parts, control).equals(validation.getCandidateSha256()))
                throw new DocumentSchemaAdmission.DataLoss("Manifest differs from admitted candidate digest");
            this.entries = Map.copyOf(bySelector);
            this.validation = validation;
        }

        /** Verify exact part identity, confinement, schemas and occurrences before returning data. */
        public DecodedFragment replay(String docId, PartSelector selector, ByteString bytes, Reader artifacts,
                DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Runnable control) {
            if (bytes.size() > limits.maxFragmentBytes())
                throw new DocumentCandidateAdmission.BudgetExhausted("Retained fragment exceeds byte limit", null);
            var entry = entries.get(selector);
            boolean opaque = validation.getOpaqueOccurrencesList().stream()
                    .anyMatch(o -> o.getOccurrence().getPart().equals(selector));
            if (entry == null || entry.getState() != PartState.PART_STATE_PRESENT
                    || entry.getOpaque() != opaque || entry.getSizeBytes() != bytes.size()
                    || !entry.getSha256().equals(DocumentSchemaOccurrences.sha256(bytes, control)))
                throw new DocumentSchemaAdmission.DataLoss("Fragment differs from retained manifest identity");
            DocumentSchemaAssetBinding.rejectUnknownFields(entry, control, "Unknown retained manifest fields");
            // The original evaluation instant and sibling payloads need not exist on this read.
            // No schema rule consumes this timestamp. Canonical links and tags still check shape.
            return replayFragment(new FragmentReplay(docId, selector, bytes, validation, Instant.EPOCH),
                    artifacts, limits, reservations, control, STRUCTURE_ONLY);
        }
    }

    /** The retained artifact store. Empty is authoritative absence; failures to reach it propagate. */
    @FunctionalInterface
    public interface Reader {
        Optional<ByteString> read(String sha256);
    }

    /**
     * Exact-revision inputs for replaying one stored document fragment under its retained schemas.
     *
     * @param docId expected non-blank document identifier
     * @param selector part selector identifying the stored fragment
     * @param bytes complete stored fragment bytes
     * @param validation exact-revision validation record supplying part schema bindings and occurrences
     * @param evaluatedAt timestamp used when evaluating time-dependent validation rules
     */
    public record FragmentReplay(
            String docId,
            PartSelector selector,
            ByteString bytes,
            RevisionValidation validation,
            Instant evaluatedAt) {
        public FragmentReplay {
            if (docId == null || docId.isBlank()) {
                throw new IllegalArgumentException("Document identity required");
            }
            Objects.requireNonNull(selector, "selector");
            Objects.requireNonNull(bytes, "bytes");
            Objects.requireNonNull(validation, "validation");
            Objects.requireNonNull(evaluatedAt, "evaluatedAt");
        }
    }

    /**
     * Validated links and concept tags extracted from a replayed retained fragment.
     *
     * @param links links held by the fragment (CORE only; empty for other parts)
     * @param concepts CORE concept tags for catalog projection (empty outside CORE)
     * @param partConcepts all validated concept tags held by the fragment with part and selector key
     */
    public record DecodedFragment(
            List<DocumentLinks.Link> links,
            List<DocumentConcepts.Tag> concepts,
            List<DocumentCandidateAdmission.PartConcept> partConcepts) {
        public DecodedFragment {
            links = List.copyOf(links);
            concepts = List.copyOf(concepts);
            partConcepts = List.copyOf(partConcepts);
        }
    }

    /**
     * Reconstructs a schema definition from the artifacts a revision retained for it.
     *
     * @param reference the retained association recorded on a revision
     * @param reader the retained artifact store
     * @return the definition, with bytes that match every recorded digest
     * @throws DocumentSchemaAdmission.DataLoss when an artifact is absent, corrupt or inconsistent
     */
    public static DocumentSchemaAdmission.Definition definition(RepositorySchemaAssetReference reference, Reader reader) {
        Objects.requireNonNull(reference, "reference");
        Objects.requireNonNull(reader, "reader");
        var read = new HashMap<String, ByteString>();
        DocumentRetainedSchemaAssets.Reader once = hash -> {
            var cached = read.get(hash);
            if (cached != null) return Optional.of(cached);
            var bytes = reader.read(hash);
            bytes.ifPresent(value -> read.put(hash, value));
            return bytes;
        };
        var assets = new DocumentRetainedSchemaAssets(once, new DocumentRetainedSchemaAssets.Limits(1, 64L * MIB,
                new ClosedDescriptorSet.Limits(MAX_DESCRIPTOR_BYTES, 256, 4096, 64)));
        var bound = assets.resolve(new DocumentRetainedSchemaAssets.Reference(reference.getTypeUrl(),
                reference.getDescriptorSha256(), reference.getMetadataCodec(), reference.getMetadataVersion(),
                reference.getMetadataSha256(), reference.hasSourceSha256() ? Optional.of(reference.getSourceSha256())
                        : Optional.empty()), () -> {});
        var source = reference.hasSourceSha256() ? Optional.of(read.get(reference.getSourceSha256())) : Optional.<ByteString>empty();
        return new DocumentSchemaAdmission.Definition(bound.metadata(), read.get(reference.getDescriptorSha256()), source);
    }

    /**
     * Replays one stored fragment under the schemas and occurrence records retained on its revision,
     * running {@link DocumentCandidateAdmission#check} with {@link DocumentSchemaAdmission#ADMITTED_VALIDATOR}
     * so stored concept membership is not re-evaluated against the current concept scheme catalog.
     *
     * @param replay exact-revision fragment replay inputs
     * @param artifacts retained artifact reader
     * @param limits host admission and retained-schema bounds
     * @param reservations memory reservation tracker for cached artifacts and candidate admission
     * @param control cooperative cancellation / deadline callback
     * @return the decoded fragment's links and concept tags
     * @throws CancellationException when interrupted or cancelled via {@code control}
     * @throws DocumentCandidateAdmission.BudgetExhausted when fragment, retained artifact, binding, wire, or decoded limits are exceeded
     * @throws DocumentSchemaAdmission.DataLoss when bindings, artifacts, rules, or typed/opaque occurrences are missing, corrupt, or inconsistent
     */
    public static DecodedFragment replayFragment(
            FragmentReplay replay,
            Reader artifacts,
            DocumentSchemaAdmission.Limits limits,
            DocumentAdmissionReservations reservations,
            Runnable control) {
        return replayFragment(replay, artifacts, limits, reservations, control, DocumentSchemaAdmission.ADMITTED_VALIDATOR);
    }

    private static DecodedFragment replayFragment(FragmentReplay replay, Reader artifacts,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations,
            Runnable control, ProtoValidator validator) {
        Objects.requireNonNull(replay, "replay");
        Objects.requireNonNull(artifacts, "artifacts");
        Objects.requireNonNull(limits, "limits");
        Objects.requireNonNull(reservations, "reservations");
        Objects.requireNonNull(control, "control");
        Runnable active = () -> {
            if (Thread.currentThread().isInterrupted()) {
                throw new CancellationException("retained fragment replay interrupted");
            }
            control.run();
        };
        active.run();
        if (replay.bytes().size() > limits.maxFragmentBytes()) {
            throw new DocumentCandidateAdmission.BudgetExhausted("Retained fragment exceeds byte limit", null);
        }
        var records = extractPartRecords(replay.selector(), replay.validation());
        var leases = new ArrayList<DocumentAdmissionReservations.Lease>();
        var cached = new HashMap<String, ByteString>();
        var once = createTrackedReader(artifacts, limits, reservations, active, leases, cached);
        Throwable primaryFailure = null;
        try {
            var schemas = loadSchemas(records, once, limits, active);
            var fragment = toFragment(replay.selector(), replay.bytes());
            var attested = attestedOpaque(fragment.part(), records.opaque());
            var request = new DocumentCandidateAdmission.Request(
                    replay.docId(), List.of(fragment), schemas.container(), attested);
            try (var result = DocumentCandidateAdmission.check(
                    request,
                    selection -> schemas.byType().get(selection.typeUrl()),
                    limits,
                    reservations,
                    replay.evaluatedAt(),
                    active,
                    validator, cached)) {
                return verifyResult(result, replay.selector(), fragment.part(), records);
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
                    "Stored fragment cannot be read with retained schemas: " + failure.getMessage(), failure);
            primaryFailure = wrapped;
            throw wrapped;
        } catch (RuntimeException | Error failure) {
            primaryFailure = failure;
            throw failure;
        } finally {
            closeLeases(leases, primaryFailure);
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

    private static Reader createTrackedReader(
            Reader artifacts,
            DocumentSchemaAdmission.Limits limits,
            DocumentAdmissionReservations reservations,
            Runnable active,
            List<DocumentAdmissionReservations.Lease> leases,
            Map<String, ByteString> cached) {
        long[] retainedBytes = {0};
        return hash -> {
            active.run();
            return Optional.ofNullable(cached.computeIfAbsent(hash, key -> {
                var bytes = Objects.requireNonNull(artifacts.read(key), "retained artifact reader result");
                bytes.ifPresent(value -> {
                    if (cached.size() >= MAX_RETAINED_ARTIFACTS
                            || value.size() > limits.maxRetainedBytes() - retainedBytes[0]) {
                        throw new DocumentCandidateAdmission.BudgetExhausted(
                                "Retained artifact union exceeds limit", null);
                    }
                    if (!value.isEmpty()) {
                        leases.add(Objects.requireNonNull(reservations.reserve(value.size()), "reservation lease"));
                        retainedBytes[0] += value.size();
                    }
                });
                return bytes.orElse(null);
            }));
        };
    }

    private static LoadedSchemas loadSchemas(
            PartRecords records,
            Reader once,
            DocumentSchemaAdmission.Limits limits,
            Runnable active) {
        var container = definition(records.binding().getFragmentSchema(), once);
        var byReference = new HashMap<RepositorySchemaAssetReference, DocumentSchemaAdmission.Definition>();
        var byType = new HashMap<String, DocumentSchemaAdmission.Definition>();
        for (var occurrence : records.recorded()) {
            active.run();
            if (!byReference.containsKey(occurrence.getSchema())
                    && byReference.size() + 1 >= limits.maxBindings()) {
                throw new DocumentCandidateAdmission.BudgetExhausted(
                        "Retained schema binding count exceeds limit", null);
            }
            var resolved = byReference.computeIfAbsent(
                    occurrence.getSchema(), ref -> definition(ref, once));
            var previous = byType.putIfAbsent(occurrence.getSchema().getTypeUrl(), resolved);
            if (previous != null && !previous.equals(resolved)) {
                throw new DocumentSchemaAdmission.DataLoss(
                        "Revision retains conflicting schemas for " + occurrence.getSchema().getTypeUrl());
            }
        }
        return new LoadedSchemas(container, byType);
    }

    private static DocumentCandidateAdmission.Fragment toFragment(PartSelector selector, ByteString bytes) {
        try {
            return switch (selector.getSelectorCase()) {
                case PART -> new DocumentCandidateAdmission.Fragment(toV1Part(selector.getPart()), bytes);
                case SEGMENTATION_ID -> new DocumentCandidateAdmission.Fragment(
                        ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CHUNKS,
                        List.of(selector.getSegmentationId()),
                        bytes);
                case EMBEDDING_SET -> new DocumentCandidateAdmission.Fragment(
                        ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_EMBEDDINGS,
                        List.of(selector.getEmbeddingSet().getSegmentationId(),
                                selector.getEmbeddingSet().getEmbeddingSetId()),
                        bytes);
                case SELECTOR_NOT_SET -> throw new DocumentSchemaAdmission.DataLoss("Stored part has no selector");
            };
        } catch (IllegalArgumentException invalidKey) {
            throw new DocumentSchemaAdmission.DataLoss(
                    "Stored part selector is invalid: " + invalidKey.getMessage(), invalidKey);
        }
    }

    private static ai.protomolt.proto.repo.v1.DocumentPart toV1Part(DocumentPart part) {
        return switch (part) {
            case DOCUMENT_PART_CORE -> ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE;
            case DOCUMENT_PART_BLOBS -> ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_BLOBS;
            case DOCUMENT_PART_PARSED -> ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_PARSED;
            default -> throw new DocumentSchemaAdmission.DataLoss("Stored part " + part + " is not supported");
        };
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

    private static DecodedFragment verifyResult(
            DocumentCandidateAdmission.Result result,
            PartSelector selector,
            ai.protomolt.proto.repo.v1.DocumentPart part,
            PartRecords records) {
        if (result instanceof DocumentCandidateAdmission.Rejected rejected) {
            throw new DocumentSchemaAdmission.DataLoss(
                    "Stored fragment fails retained rules: " + rejected.violations().getFirst().message());
        }
        var accepted = (DocumentCandidateAdmission.Accepted) result;
        if (!accepted.container().equals(records.binding().getFragmentSchema()))
            throw new DocumentSchemaAdmission.DataLoss("Container schema differs from retained binding");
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
        return new DecodedFragment(accepted.links(), accepted.concepts(), accepted.partConcepts());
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
