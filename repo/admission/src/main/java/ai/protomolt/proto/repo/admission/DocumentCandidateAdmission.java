package ai.protomolt.proto.repo.admission;

import static ai.protomolt.proto.repo.admission.DocumentCandidatePaths.failurePath;
import static ai.protomolt.proto.repo.admission.DocumentCandidatePaths.nestedPayloads;
import static ai.protomolt.proto.repo.admission.DocumentCandidatePaths.rootOccurrence;
import static ai.protomolt.proto.repo.admission.DocumentCandidatePaths.rootPath;

import ai.protomolt.proto.descriptors.MessageWireBudget;
import ai.protomolt.proto.repo.codec.DocumentFragmentConfinement;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentPart;
import ai.protomolt.proto.repo.v1.DocumentPublicationSlot;
import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.repo.v1.RepositorySchemaOccurrenceStep;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;

/**
 * Typed admission of the parts a v2 save writes. Carried parts keep their
 * references. Rules see only the written fragments. A retained container rule
 * may also depend on a sibling part that single-fragment replay omits.
 * The semantic relationships between segmentations, their source text and
 * embedding sets are {@link DocumentSemanticAdmission}'s concern.
 * <p>
 * Runs the same engine as publication admission: strict fragment decoding and
 * confinement, the known-Any-location walk, ProtoValidator over the written
 * view, and {@link DocumentPayloadCheck} over every CORE and PARSED Any root,
 * nested Any values included. A rule violation is a {@link Rejected} result; a
 * missing schema, undecodable payload bytes or a registry outage throw distinct
 * exceptions. Nothing here authorizes, retains or commits.
 */
public final class DocumentCandidateAdmission {
    /** Identifies this entry and its rule dialects on the revision. */
    public static final String PROFILE = "protomolt-repo-candidate-admission/v1";

    private DocumentCandidateAdmission() {}

    /**
     * One written fragment, exactly as it will be stored. A CHUNKS fragment is
     * keyed by its segmentation ID and an EMBEDDINGS fragment by its segmentation
     * and embedding set IDs; CORE, BLOBS and PARSED carry no key.
     */
    public record Fragment(DocumentPart part, List<String> key, ByteString bytes) {
        public Fragment {
            Objects.requireNonNull(part); Objects.requireNonNull(bytes);
            key = List.copyOf(key);
            validatePartKey(part, key, false);
        }

        /** A fragment of a part without a key. */
        public Fragment(DocumentPart part, ByteString bytes) { this(part, List.of(), bytes); }
    }

    /**
     * One Any occurrence the caller attests as opaque. Admission matches it against the
     * actual envelope at the locator steps with an equal type URL and never resolves or
     * decodes its value.
     */
    public record AttestedOpaque(DocumentPart part, List<RepositorySchemaOccurrenceStep> steps, String typeUrl) {
        public AttestedOpaque {
            Objects.requireNonNull(part);
            steps = List.copyOf(steps);
            if (typeUrl == null || typeUrl.isBlank()) throw new IllegalArgumentException("Opaque type URL required");
        }
    }

    /** One attested Any occurrence found undecoded: type URL plus exact value digest and length. */
    public record OpaqueFound(DocumentPart part, List<RepositorySchemaOccurrenceStep> steps,
                              String typeUrl, String sha256, long length) {
        public OpaqueFound { steps = List.copyOf(steps); }
    }

    /** The written fragments of one candidate and the container definition they decode with. */
    public record Request(String docId, List<Fragment> fragments, DocumentSchemaAdmission.Definition container,
                          java.util.Set<AttestedOpaque> opaque) {
        public Request {
            if (docId == null || docId.isBlank()) throw new IllegalArgumentException("Document identity required");
            fragments = List.copyOf(fragments);
            Objects.requireNonNull(container);
            opaque = java.util.Set.copyOf(opaque);
        }

        /** A fully typed request: no attested opaque occurrences. */
        public Request(String docId, List<Fragment> fragments, DocumentSchemaAdmission.Definition container) {
            this(docId, fragments, container, java.util.Set.of());
        }
    }

    /** One Any occurrence decoded with an exact schema: root access steps, then its occurrence path. */
    public record Occurrence(DocumentPart part, List<RepositorySchemaOccurrenceStep> steps,
                             RepositorySchemaAssetReference schema, String payloadSha256, long payloadLength) {
        public Occurrence { steps = List.copyOf(steps); }
    }

    /**
     * A validated concept occurrence with its physical part and selector key.
     *
     * @param part the physical document part holding this tag
     * @param key the selector key (empty except for CHUNKS and EMBEDDINGS)
     * @param tag the validated concept tag
     */
    public record PartConcept(DocumentPart part, List<String> key, DocumentConcepts.Tag tag) {
        public PartConcept {
            Objects.requireNonNull(part, "part");
            key = List.copyOf(key);
            Objects.requireNonNull(tag, "tag");
            validatePartKey(part, key, true);
        }
    }

    /** One rule violation, attributed to the part that holds the field. */
    public record Violation(DocumentPart part, String fieldPath, String ruleId, String message) {}

    /** The admission verdict. Close it after the retained artifacts are persisted. */
    public sealed interface Result extends AutoCloseable {
        @Override void close();
    }

    /**
     * Every rule passed. {@code artifacts} maps SHA-256 to the retained schema bytes
     * (descriptor closures, metadata and sources) every reference names.
     */
    public static final class Accepted implements Result {
        private final RepositorySchemaAssetReference container;
        private final List<Occurrence> occurrences;
        private final Map<String, ByteString> artifacts;
        private final DocumentAdmissionResources resources;
        private final List<OpaqueFound> opaque;
        private final List<DocumentLinks.Link> links;
        private final List<DocumentConcepts.Tag> concepts;
        private final List<PartConcept> partConcepts;

        private Accepted(RepositorySchemaAssetReference container,
                DocumentCandidateRootAssessment.CheckState state,
                DocumentAdmissionResources resources) {
            this.container = container; this.occurrences = List.copyOf(state.occurrences);
            this.artifacts = Map.copyOf(state.definitions.artifacts); this.resources = resources;
            this.opaque = List.copyOf(state.opaqueFound); this.links = List.copyOf(state.links);
            this.concepts = List.copyOf(state.concepts); this.partConcepts = List.copyOf(state.partConcepts);
        }
        public RepositorySchemaAssetReference container() { return container; }
        public List<Occurrence> occurrences() { return occurrences; }
        public Map<String, ByteString> artifacts() { return artifacts; }
        /** Attested occurrences accepted undecoded; empty for a fully typed candidate. */
        public List<OpaqueFound> opaque() { return opaque; }
        /**
         * The links of the admitted CORE fragment (requirements §17): its own link
         * fields and those of each typed Any root it holds, structured_data among
         * them, in field order. Empty when no CORE fragment was admitted.
         */
        public List<DocumentLinks.Link> links() { return links; }
        /**
         * The concept tags of the admitted CORE fragment (requirements §17): values of
         * its concept_schemes-bound ConceptRef fields and those of each typed Any root
         * it holds, in field order. Empty when no CORE fragment was admitted.
         */
        public List<DocumentConcepts.Tag> concepts() { return concepts; }
        /** All validated concept tags, including PARSED tags, for retained derived views. */
        public List<PartConcept> partConcepts() { return partConcepts; }
        @Override public void close() { resources.close(); }
    }

    /** At least one rule failed; nothing about the candidate may be committed as valid. */
    public record Rejected(List<Violation> violations) implements Result {
        public Rejected {
            violations = List.copyOf(violations);
            if (violations.isEmpty()) throw new IllegalArgumentException("A rejection names its violations");
        }
        @Override public void close() {}
    }

    /**
     * An Any type URL has no registered schema, or a fragment carries a field the
     * container version does not know (decision 35). Distinct from an outage.
     */
    public static final class SchemaMissing extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public SchemaMissing(String typeUrl) { super("No registered schema for " + typeUrl); }
        private SchemaMissing(String message, boolean fields) { super(message); }
        /** A field unknown to the latest registered Document version, at a field path. */
        static SchemaMissing unknownField(DocumentPart part, String path) {
            return new SchemaMissing(part + " carries a field the latest registered Document version does not know"
                    + (path.isEmpty() ? "" : " under " + path), true);
        }
    }

    /** An attestation names a locator whose actual Any envelope has a different type URL. */
    public static final class OpaqueMismatch extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public OpaqueMismatch(String message) { super(message); }
    }

    /** Any value bytes do not decode as their declared type. */
    public static final class InvalidPayload extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public InvalidPayload(String message, Throwable cause) { super(message, cause); }
    }

    /** Resolver hosts throw this when the registry cannot be reached; it is never a verdict. */
    public static final class SchemaUnavailable extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public SchemaUnavailable(String message, Throwable cause) { super(message, cause); }
    }

    /**
     * The caller's content cannot be admitted: a fragment does not parse, is
     * not confined to its part, exceeds a structural bound, or places an Any
     * where the layout allows none. Recording depends on the boundary: request
     * structure checks before authorization are unrecorded; admission refusals
     * after authorization follow the recorded-outcome policy.
     */
    public static final class ContentRefused extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public ContentRefused(String message, Throwable cause) { super(message, cause); }
    }

    /**
     * A host admission budget (fragment bytes, decoded payload bytes, binding count,
     * retained artifact bytes, root/parser counts, wire traversal or descriptor closure limits) was exhausted. Not a content rejection to record
     * against the operation ID, and distinct from a corrupt resolver answer.
     */
    public static final class BudgetExhausted extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public BudgetExhausted(String message, Throwable cause) { super(message, cause); }
    }

    /**
     * The host or registry misbehaved: a resolver returned the wrong asset,
     * two definitions claim one identity, or retained bytes differ from their
     * metadata. Not the caller's fault and not an outcome to record against its
     * operation ID.
     */
    public static final class HostFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public HostFailure(String message, Throwable cause) { super(message, cause); }
    }

    /**
     * Admit the written fragments under the fixed admission validator, which mounts no
     * concept scheme, so a bound concept tag is refused. The resolver returns null for an unregistered type and
     * throws {@link SchemaUnavailable} for an outage.
     */
    public static Result check(Request request, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations,
            Instant evaluatedAt, Runnable control) throws InvalidProtocolBufferException {
        return check(request, resolver, limits, reservations, evaluatedAt, control, DocumentSchemaAdmission.VALIDATOR);
    }

    /**
     * Admit the written fragments under a content validator from
     * {@link DocumentSchemaAdmission#contentValidator}: the host's mounted concept
     * schemes for a save, {@link DocumentSchemaAdmission#ADMITTED_VALIDATOR} to
     * re-read stored content.
     */
    public static Result check(Request request, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations,
            Instant evaluatedAt, Runnable control, ProtoValidator validator) throws InvalidProtocolBufferException {
        return check(request, resolver, limits, reservations, evaluatedAt, control, validator, Map.of());
    }

    // Internal replay owns the supplied immutable artifacts until it has closed the result.
    static Result check(Request request, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations,
            Instant evaluatedAt, Runnable control, ProtoValidator validator,
            Map<String, ByteString> leasedArtifacts) throws InvalidProtocolBufferException {
        Objects.requireNonNull(validator);
        Objects.requireNonNull(request); Objects.requireNonNull(resolver); Objects.requireNonNull(limits);
        Objects.requireNonNull(reservations); Objects.requireNonNull(evaluatedAt); Objects.requireNonNull(control);
        Runnable active = () -> {
            if (Thread.currentThread().isInterrupted()) throw new CancellationException("candidate admission interrupted");
            control.run();
        };
        active.run();
        if (request.fragments().isEmpty() || request.fragments().size() > limits.maxFragments())
            throw new IllegalArgumentException("candidate fragment count outside limits");
        DocumentSchemaAdmission.Resolver strict = selection -> {
            var definition = resolver.select(selection);
            if (definition == null) throw new SchemaMissing(selection.typeUrl());
            return definition;
        };

        var resources = new DocumentAdmissionResources(reservations);
        boolean transferred = false;
        try {
            var definitions = new DocumentSchemaDefinitions(limits, resources, active);
            leasedArtifacts.forEach(definitions::borrow);
            var container = bindContainer(definitions, request.container());
            // Fragments decode with the container version, not the compiled Document: a field
            // that version does not know is SCHEMA_MISSING, never dropped (decision 35).
            var state = new DocumentCandidateRootAssessment.CheckState(
                    new DocumentCandidateRootAssessment.CandidateContext(request, container, definitions, strict, limits),
                    new DocumentCandidateRootAssessment.EvaluationContext(validator, evaluatedAt, active));
            requireLinks(state.linkSchemas, state.type, "container");
            var view = decodeFragments(request.fragments(), state);
            var violations = validateWrittenView(view, state);
            DocumentCandidateRootAssessment.assessPartRoots(request.fragments(), state, violations);
            active.run();
            if (!violations.isEmpty()) return new Rejected(violations);
            var containerKey = new DocumentPayloadCheck.SchemaKey(request.container().metadata().getTypeUrl(),
                    request.container().metadata().getArtifactSha256());
            var accepted = new Accepted(definitions.references.get(containerKey).toProto(), state, resources);
            transferred = true;
            return accepted;
        } catch (DocumentAdmissionResources.ReservationFailure failed) {
            throw failed.original;
        } finally {
            if (!transferred) resources.close();
        }
    }

    private static DocumentSchemaAssetBinding bindContainer(DocumentSchemaDefinitions definitions,
            DocumentSchemaAdmission.Definition containerDef) {
        try {
            return definitions.add(containerDef);
        } catch (DocumentRetainedSchemaAssets.LimitExceeded | ai.protomolt.proto.descriptors.ClosedDescriptorSet.LimitExceededException budget) {
            throw new BudgetExhausted("container definition: " + budget.getMessage(), budget);
        } catch (IllegalArgumentException host) {
            throw new HostFailure("container definition: " + host.getMessage(), host);
        }
    }

    private static DynamicMessage decodeFragments(List<Fragment> fragments,
            DocumentCandidateRootAssessment.CheckState state) {
        var written = DynamicMessage.newBuilder(state.type);
        long total = 0;
        var seen = new java.util.HashSet<List<Object>>();
        for (var fragment : fragments) {
            state.active.run();
            if (fragment.part() == DocumentPart.DOCUMENT_PART_UNSPECIFIED
                    || fragment.part() == DocumentPart.UNRECOGNIZED)
                throw new IllegalArgumentException("candidate admission needs a defined part");
            if (!seen.add(List.of(fragment.part(), fragment.key())))
                throw new IllegalArgumentException("duplicate candidate fragment");
            if (fragment.bytes().size() > state.limits.maxFragmentBytes() - total)
                throw new BudgetExhausted("candidate fragments exceed byte limit", null);
            total += fragment.bytes().size();
            written.mergeFrom(decodeOneFragment(fragment, state));
        }
        var view = written.build();
        try {
            DocumentSchemaAdmission.requireKnownDocument(view, "", 0, new int[1], state.active);
        } catch (IllegalArgumentException refused) {
            throw new ContentRefused(refused.getMessage(), refused);
        }
        return view;
    }

    private static DynamicMessage decodeOneFragment(Fragment fragment,
            DocumentCandidateRootAssessment.CheckState state) {
        try {
            new MessageWireBudget(state.limits.maxWireValues(), state.limits.maxWireDepth(), state.active)
                    .check(fragment.bytes(), state.type);
            var input = fragment.bytes().newCodedInput();
            input.setRecursionLimit(state.limits.maxWireDepth());
            var parsed = DynamicMessage.getDefaultInstance(state.type).getParserForType().parseFrom(input);
            input.checkLastTagWas(0);
            if (input.getTotalBytesRead() != fragment.bytes().size())
                throw new InvalidProtocolBufferException("Fragment was not completely consumed");
            requireNoUnknownFields(parsed, fragment.part(), "", 0, state.active);
            // Links are CORE content (requirements §17); a link value in any other part is refused.
            var found = DocumentLinks.extract(parsed, "", state.linkSchemas);
            if (!found.isEmpty() && fragment.part() != DocumentPart.DOCUMENT_PART_CORE)
                throw new ContentRefused(fragment.part() + " fragment holds link " + found.getFirst().fieldPath()
                        + "; links belong in CORE", null);
            state.links.addAll(found);
            // Non-CORE container tags are validated and kept on partConcepts without entering the CORE catalog.
            var tags = DocumentConcepts.extract(parsed, "", state.conceptSchemas);
            tags.forEach(tag -> state.partConcepts.add(new PartConcept(fragment.part(), fragment.key(), tag)));
            if (fragment.part() == DocumentPart.DOCUMENT_PART_CORE) state.concepts.addAll(tags);
            switch (fragment.part()) {
                case DOCUMENT_PART_CHUNKS -> DocumentFragmentConfinement.requireConfinedSegmentation(parsed,
                        fragment.key().get(0), state.docId);
                case DOCUMENT_PART_EMBEDDINGS -> DocumentFragmentConfinement.requireConfinedEmbeddingSet(parsed,
                        fragment.key().get(0), fragment.key().get(1), state.docId);
                default -> DocumentFragmentConfinement.requireConfined(parsed, fragment.part(), state.docId);
            }
            return parsed;
        } catch (MessageWireBudget.LimitExceededException budget) {
            throw new BudgetExhausted(fragment.part() + " fragment: " + budget.getMessage(), budget);
        } catch (IllegalArgumentException | InvalidProtocolBufferException refused) {
            throw new ContentRefused(fragment.part() + " fragment: " + refused.getMessage(), refused);
        }
    }

    private static List<Violation> validateWrittenView(DynamicMessage view,
            DocumentCandidateRootAssessment.CheckState state) {
        var violations = new ArrayList<Violation>();
        for (var violation : state.validator.validate(view, state.evaluatedAt).violations())
            violations.add(new Violation(partOf(violation.path()), violation.path(), violation.ruleId(), violation.message()));
        return violations;
    }

    private static void validatePartKey(DocumentPart part, List<String> key, boolean requireDefined) {
        if (requireDefined && (part == DocumentPart.DOCUMENT_PART_UNSPECIFIED || part == DocumentPart.UNRECOGNIZED))
            throw new IllegalArgumentException("candidate part must be defined, got " + part);
        int expected = switch (part) {
            case DOCUMENT_PART_CHUNKS -> 1;
            case DOCUMENT_PART_EMBEDDINGS -> 2;
            default -> 0;
        };
        if (key.size() != expected)
            throw new IllegalArgumentException(part + " fragment takes " + expected + " key values, got " + key.size());
        if (key.stream().anyMatch(value -> value == null || value.isBlank()))
            throw new IllegalArgumentException(part + " fragment key is blank");
    }

    /** Checks the link declarations reachable from a type; a broken one refuses the content. */
    static void requireLinks(DocumentLinks.SchemaChecks checks, Descriptor type, String where) {
        try {
            checks.declares(type);
        } catch (DocumentLinks.SchemaRefused refused) {
            throw new ContentRefused("link schema of " + where + ": " + refused.getMessage(), refused);
        }
    }

    /**
     * Refuses a request document that carries fields outside this server's Document
     * schema, at any depth, or an Any at a location the layout does not allow. For
     * the request-structure step, before any outcome can be recorded; the same walk
     * runs again inside {@link #check} as a backstop.
     *
     * @throws ContentRefused when the document is not entirely within the schema
     */
    public static void requireKnownFields(Document document) {
        try {
            DocumentSchemaAdmission.requireKnownDocument(document, "", 0, new int[1], () -> {});
        } catch (IllegalArgumentException refused) {
            throw new ContentRefused(refused.getMessage(), refused);
        }
    }

    /**
     * Refuses a request document whose structure is out of bounds (nesting, node
     * count) or that places an Any where the layout allows none. Unknown fields
     * are left for {@link #check}, which decodes with the latest registered
     * Document version and refuses a field it does not know as SCHEMA_MISSING.
     *
     * @throws ContentRefused when the document's structure is not admissible
     */
    public static void requireStructure(Document document) {
        try {
            DocumentSchemaAdmission.requireKnownDocument(document, "", 0, new int[1], () -> {}, true);
        } catch (IllegalArgumentException refused) {
            throw new ContentRefused(refused.getMessage(), refused);
        }
    }

    /**
     * The message type a container definition names, from its own descriptor closure.
     *
     * @throws HostFailure when the definition does not bind
     */
    public static Descriptor containerType(DocumentSchemaAdmission.Definition container) {
        try {
            return DocumentSchemaAssetBinding.bind(container.metadata(), container.descriptors(),
                    new ai.protomolt.proto.descriptors.ClosedDescriptorSet.Limits(16 * 1024 * 1024, 256, 4096, 64), () -> {})
                    .schema().type();
        } catch (IllegalArgumentException host) {
            throw new HostFailure("container definition: " + host.getMessage(), host);
        }
    }

    /** Walks a decoded fragment; any unknown field is a field no registered container version names here. */
    private static void requireNoUnknownFields(com.google.protobuf.Message message, DocumentPart part, String path,
            int depth, Runnable active) {
        active.run();
        if (depth > 64) throw new IllegalArgumentException("fragment exceeds structural depth");
        if (!message.getUnknownFields().asMap().isEmpty()) throw SchemaMissing.unknownField(part, path);
        // Any values are their payload schema's concern, checked separately.
        if (message.getDescriptorForType().getFullName().equals("google.protobuf.Any")) return;
        for (var entry : message.getAllFields().entrySet()) {
            var field = entry.getKey();
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) continue;
            String child = path.isEmpty() ? field.getName() : path + "." + field.getName();
            if (field.isRepeated()) {
                for (var element : (List<?>) entry.getValue())
                    requireNoUnknownFields((com.google.protobuf.Message) element, part, child, depth + 1, active);
            } else {
                requireNoUnknownFields((com.google.protobuf.Message) entry.getValue(), part, child, depth + 1, active);
            }
        }
    }

    /**
     * The part that owns a field path under the default Document layout:
     * anything outside the layout's part fields is CORE.
     *
     * @param path a field path, as a validator reports it or a text source names it
     * @return the owning part
     */
    public static DocumentPart partOf(String path) {
        if (path.startsWith("blob_bag")) return DocumentPart.DOCUMENT_PART_BLOBS;
        if (path.startsWith("parser_results")) return DocumentPart.DOCUMENT_PART_PARSED;
        if (path.startsWith("search_metadata.semantic_results")) return DocumentPart.DOCUMENT_PART_CHUNKS;
        if (path.startsWith("search_metadata.segmentations")) return DocumentPart.DOCUMENT_PART_CHUNKS;
        if (path.startsWith("search_metadata.embedding_sets")) return DocumentPart.DOCUMENT_PART_EMBEDDINGS;
        return DocumentPart.DOCUMENT_PART_CORE;
    }
}
