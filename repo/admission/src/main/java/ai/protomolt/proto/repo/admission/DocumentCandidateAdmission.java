package ai.protomolt.proto.repo.admission;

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
import java.util.Optional;
import java.util.concurrent.CancellationException;

/**
 * Typed admission of the parts a v2 save writes. Carried parts keep their
 * references and are not read here: document.proto declares no rule that spans
 * parts, so the written fragments are the whole candidate the rules can see.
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

    /** A validated concept occurrence with its physical part; catalog tags remain CORE-only. */
    public record PartConcept(DocumentPart part, List<String> key, DocumentConcepts.Tag tag) {
        public PartConcept { Objects.requireNonNull(part); key = List.copyOf(key); Objects.requireNonNull(tag); }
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

        private Accepted(RepositorySchemaAssetReference container, List<Occurrence> occurrences,
                Map<String, ByteString> artifacts, DocumentAdmissionResources resources, List<OpaqueFound> opaque,
                List<DocumentLinks.Link> links, List<DocumentConcepts.Tag> concepts, List<PartConcept> partConcepts) {
            this.container = container; this.occurrences = List.copyOf(occurrences);
            this.artifacts = Map.copyOf(artifacts); this.resources = resources; this.opaque = List.copyOf(opaque);
            this.links = List.copyOf(links); this.concepts = List.copyOf(concepts);
            this.partConcepts = List.copyOf(partConcepts);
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
        public OpaqueMismatch(String message) { super(message); }
    }

    /** Any value bytes do not decode as their declared type. */
    public static final class InvalidPayload extends RuntimeException {
        public InvalidPayload(String message, Throwable cause) { super(message, cause); }
    }

    /** Resolver hosts throw this when the registry cannot be reached; it is never a verdict. */
    public static final class SchemaUnavailable extends RuntimeException {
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
        public ContentRefused(String message, Throwable cause) { super(message, cause); }
    }

    /**
     * A host admission budget (fragment bytes, decoded payload bytes, binding count,
     * retained artifact bytes, root/parser counts, wire traversal or descriptor closure limits) was exhausted. Not a content rejection to record
     * against the operation ID, and distinct from a corrupt resolver answer.
     */
    public static final class BudgetExhausted extends RuntimeException {
        public BudgetExhausted(String message, Throwable cause) { super(message, cause); }
    }

    /**
     * The host or registry misbehaved: a resolver returned the wrong asset,
     * two definitions claim one identity, or retained bytes differ from their
     * metadata. Not the caller's fault and not an outcome to record against its
     * operation ID.
     */
    public static final class HostFailure extends RuntimeException {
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
            final DocumentSchemaAssetBinding container;
            try {
                container = definitions.add(request.container());
            } catch (DocumentRetainedSchemaAssets.LimitExceeded | ai.protomolt.proto.descriptors.ClosedDescriptorSet.LimitExceededException budget) {
                throw new BudgetExhausted("container definition: " + budget.getMessage(), budget);
            } catch (IllegalArgumentException host) {
                throw new HostFailure("container definition: " + host.getMessage(), host);
            }
            // Fragments decode with the container version, not the compiled Document: a field
            // that version does not know is SCHEMA_MISSING, never dropped (decision 35).
            var type = container.schema().type();
            // One set of link-schema and concept-schema checks for the whole candidate: each type is checked once.
            var linkSchemas = new DocumentLinks.SchemaChecks(active);
            var conceptSchemas = new DocumentConcepts.SchemaChecks(active);
            requireLinks(linkSchemas, type, "container");
            var links = new ArrayList<DocumentLinks.Link>();
            var concepts = new ArrayList<DocumentConcepts.Tag>();
            var partConcepts = new ArrayList<PartConcept>();
            var written = DynamicMessage.newBuilder(type);
            long total = 0;
            var seen = new java.util.HashSet<List<Object>>();
            for (var fragment : request.fragments()) {
                active.run();
                if (fragment.part() == DocumentPart.DOCUMENT_PART_UNSPECIFIED
                        || fragment.part() == DocumentPart.UNRECOGNIZED)
                    throw new IllegalArgumentException("candidate admission needs a defined part");
                if (!seen.add(List.of(fragment.part(), fragment.key())))
                    throw new IllegalArgumentException("duplicate candidate fragment");
                if (fragment.bytes().size() > limits.maxFragmentBytes() - total)
                    throw new BudgetExhausted("candidate fragments exceed byte limit", null);
                total += fragment.bytes().size();
                try {
                    new MessageWireBudget(limits.maxWireValues(), limits.maxWireDepth(), active).check(fragment.bytes(), type);
                    var input = fragment.bytes().newCodedInput();
                    input.setRecursionLimit(limits.maxWireDepth());
                    var parsed = DynamicMessage.getDefaultInstance(type).getParserForType().parseFrom(input);
                    input.checkLastTagWas(0);
                    if (input.getTotalBytesRead() != fragment.bytes().size())
                        throw new InvalidProtocolBufferException("Fragment was not completely consumed");
                    requireNoUnknownFields(parsed, fragment.part(), "", 0, active);
                    // Links are CORE content (requirements §17); a link value in any other part is refused.
                    var found = DocumentLinks.extract(parsed, "", linkSchemas);
                    if (!found.isEmpty() && fragment.part() != DocumentPart.DOCUMENT_PART_CORE)
                        throw new ContentRefused(fragment.part() + " fragment holds link " + found.getFirst().fieldPath()
                                + "; links belong in CORE", null);
                    links.addAll(found);
                    // Concept tags share the CORE-rooted occurrence identity of links. A tag in another
                    // part is checked the same way and stored with that part, but only CORE's are
                    // catalogued: mapping carries an interpretation into CORE to make it filterable.
                    // Built-in PARSED, BLOBS, CHUNKS and EMBEDDINGS container types declare no bound
                    // ConceptRef directly (parser tags arrive through the typed Any root walk below),
                    // while a registered Document container version that binds a ConceptRef on a
                    // non-CORE fragment is still validated here and by the view validator without
                    // being catalogued.
                    var tags = DocumentConcepts.extract(parsed, "", conceptSchemas);
                    tags.forEach(tag -> partConcepts.add(new PartConcept(fragment.part(), fragment.key(), tag)));
                    if (fragment.part() == DocumentPart.DOCUMENT_PART_CORE) concepts.addAll(tags);
                    switch (fragment.part()) {
                        case DOCUMENT_PART_CHUNKS -> DocumentFragmentConfinement.requireConfinedSegmentation(parsed,
                                fragment.key().get(0), request.docId());
                        case DOCUMENT_PART_EMBEDDINGS -> DocumentFragmentConfinement.requireConfinedEmbeddingSet(parsed,
                                fragment.key().get(0), fragment.key().get(1), request.docId());
                        default -> DocumentFragmentConfinement.requireConfined(parsed, fragment.part(), request.docId());
                    }
                    written.mergeFrom(parsed);
                } catch (MessageWireBudget.LimitExceededException budget) {
                    throw new BudgetExhausted(fragment.part() + " fragment: " + budget.getMessage(), budget);
                } catch (IllegalArgumentException | InvalidProtocolBufferException refused) {
                    throw new ContentRefused(fragment.part() + " fragment: " + refused.getMessage(), refused);
                }
            }
            var view = written.build();
            try {
                DocumentSchemaAdmission.requireKnownDocument(view, "", 0, new int[1], active);
            } catch (IllegalArgumentException refused) {
                throw new ContentRefused(refused.getMessage(), refused);
            }

            var violations = new ArrayList<Violation>();
            var result = validator.validate(view, evaluatedAt);
            for (var violation : result.violations())
                violations.add(new Violation(partOf(violation.path()), violation.path(), violation.ruleId(), violation.message()));
            var containerKey = new DocumentPayloadCheck.SchemaKey(request.container().metadata().getTypeUrl(),
                    request.container().metadata().getArtifactSha256());
            var occurrences = new ArrayList<Occurrence>();
            var opaqueFound = new ArrayList<OpaqueFound>();
            var attested = new java.util.HashMap<AttestedKey, AttestedOpaque>();
            for (var attestation : request.opaque())
                attested.put(new AttestedKey(attestation.part(), attestation.steps()), attestation);
            long decodedRemaining = limits.maxDecodedBytes();
            for (var fragment : request.fragments()) {
                active.run();
                // BLOBS carries no Any. Segmentations and embedding sets declare none either
                // (semantic.proto), and the known-Any-location walk above refused any that a
                // fragment smuggled in; only CORE and PARSED have Any roots to inventory.
                if (fragment.part() != DocumentPart.DOCUMENT_PART_CORE
                        && fragment.part() != DocumentPart.DOCUMENT_PART_PARSED) continue;
                var slot = DocumentPublicationSlot.newBuilder().setPart(fragment.part()).build();
                final DocumentAnyRootInventory.Result inventory;
                try {
                    inventory = DocumentAnyRootInventory.inspect(container.schema(), slot, fragment.bytes(), request.docId(),
                            new DocumentAnyRootInventory.Limits(Integer.MAX_VALUE, limits.maxWireValues(),
                                    limits.maxWireDepth(), limits.maxRoots(), limits.maxParserEntries()), active);
                } catch (DocumentAnyRootInventory.LimitExceeded | MessageWireBudget.LimitExceededException budget) {
                    throw new BudgetExhausted(fragment.part() + " roots: " + budget.getMessage(), budget);
                } catch (IllegalArgumentException refused) {
                    throw new ContentRefused(fragment.part() + " roots: " + refused.getMessage(), refused);
                }
                for (var root : inventory.roots()) {
                    active.run();
                    if (decodedRemaining < 1) throw new BudgetExhausted("candidate decoded payload budget exhausted", null);
                    var locator = DocumentSchemaRootProjection.project(inventory, root, active);
                    var envelope = root.envelope();
                    var rootAttested = attested.get(new AttestedKey(fragment.part(), locator.getAccessList()));
                    if (rootAttested != null) {
                        // Attested root: match the envelope only; never resolve or decode its value.
                        if (!rootAttested.typeUrl().equals(envelope.getTypeUrl()))
                            throw new OpaqueMismatch("Attested opaque type at " + fragment.part() + " is "
                                    + rootAttested.typeUrl() + " but the envelope is " + envelope.getTypeUrl());
                        opaqueFound.add(new OpaqueFound(fragment.part(), locator.getAccessList(), envelope.getTypeUrl(),
                                DocumentSchemaOccurrences.sha256(envelope.getValue(), active), envelope.getValue().size()));
                        continue;
                    }
                    var selected = select(definitions, strict, new DocumentSchemaAdmission.Selection(0, locator,
                            envelope.getTypeUrl(), List.of(), DocumentSchemaOccurrences.sha256(envelope.getValue(), active),
                            envelope.getValue().size()));
                    final DocumentPayloadAssessment assessment;
                    try {
                        assessment = DocumentPayloadCheck.assessContextualAssets(selected, envelope, envelope.getTypeUrl(),
                                validator,
                                new DocumentPayloadCheck.Limits((int) decodedRemaining, limits.maxWireValues(),
                                        limits.maxWireDepth(), 4096, 65536), active,
                                nested -> select(definitions, strict, new DocumentSchemaAdmission.Selection(0, locator,
                                        nested.typeUrl(), DocumentSchemaOccurrenceProjection.projectSteps(nested.prefix(),
                                                definitions.schemas, active), nested.valueSha256(), nested.valueSizeBytes())),
                                DocumentSchemaOccurrences.Limits.DEFAULT, evaluatedAt,
                                nested -> {
                                    var steps = new ArrayList<>(locator.getAccessList());
                                    steps.addAll(DocumentSchemaOccurrenceProjection.projectSteps(nested.prefix(),
                                            definitions.schemas, active));
                                    var claim = attested.get(new AttestedKey(fragment.part(), steps));
                                    if (claim == null) return false;
                                    if (!claim.typeUrl().equals(nested.typeUrl()))
                                        throw new OpaqueMismatch("Attested opaque type at " + fragment.part() + " is "
                                                + claim.typeUrl() + " but the envelope is " + nested.typeUrl());
                                    return true;
                                });
                    } catch (MessageWireBudget.LimitExceededException budget) {
                        throw new BudgetExhausted("payload at " + envelope.getTypeUrl() + ": " + budget.getMessage(), budget);
                    } catch (DocumentPayloadCheck.ByteBudgetExceeded budget) {
                        throw new BudgetExhausted("candidate decoded payload budget exhausted", budget);
                    } catch (InvalidProtocolBufferException invalid) {
                        throw new InvalidPayload("Any value does not decode as " + envelope.getTypeUrl(), invalid);
                    } catch (IllegalArgumentException refused) {
                        throw new ContentRefused("payload at " + envelope.getTypeUrl() + ": " + refused.getMessage(), refused);
                    }
                    List<DocumentSchemaOccurrences.Occurrence> found;
                    if (assessment instanceof DocumentPayloadAssessment.Accepted accepted) {
                        var payload = accepted.checked().payload();
                        found = payload.occurrences();
                        var decoded = payload.decoded();
                        requireLinks(linkSchemas, decoded.getDescriptorForType(), envelope.getTypeUrl());
                        var nestedPayloads = nestedPayloads(payload, definitions, active);
                        final List<DocumentLinks.Link> rootLinks;
                        try {
                            rootLinks = DocumentLinks.extract(decoded, rootPath(type, root.access()),
                                    rootOccurrence(found), nestedPayloads, linkSchemas);
                        } catch (DocumentLinks.SchemaRefused refused) {
                            throw new ContentRefused("link schema of " + envelope.getTypeUrl() + ": " + refused.getMessage(), refused);
                        }
                        if (!rootLinks.isEmpty() && fragment.part() != DocumentPart.DOCUMENT_PART_CORE)
                            throw new ContentRefused(fragment.part() + " payload " + envelope.getTypeUrl()
                                    + " holds link " + rootLinks.getFirst().fieldPath() + "; links belong in CORE", null);
                        links.addAll(rootLinks);
                        final List<DocumentConcepts.Tag> rootTags;
                        try {
                            rootTags = DocumentConcepts.extract(decoded, rootPath(type, root.access()),
                                    rootOccurrence(found), nestedPayloads, conceptSchemas);
                        } catch (DocumentConcepts.TagRefused refused) {
                            throw new ContentRefused("concept tags of " + envelope.getTypeUrl() + ": " + refused.getMessage(), refused);
                        }
                        if (fragment.part() == DocumentPart.DOCUMENT_PART_CORE) concepts.addAll(rootTags);
                        rootTags.forEach(tag -> partConcepts.add(new PartConcept(fragment.part(), fragment.key(), tag)));
                        decodedRemaining -= payload.decodedBytes();
                        for (var terminal : payload.opaqueTerminals()) {
                            var steps = new ArrayList<>(locator.getAccessList());
                            steps.addAll(DocumentSchemaOccurrenceProjection.projectSteps(terminal.prefix(),
                                    definitions.schemas, active));
                            opaqueFound.add(new OpaqueFound(fragment.part(), steps, terminal.typeUrl(),
                                    terminal.valueSha256(), terminal.valueSizeBytes()));
                        }
                    } else {
                        var invalid = (DocumentPayloadAssessment.Invalid) assessment;
                        found = invalid.occurrences();
                        decodedRemaining -= invalid.decodedBytes();
                        var failure = invalid.failure();
                        violations.add(new Violation(fragment.part(),
                                failurePath(type, root.access(), failure, definitions.schemas), failure.ruleId(),
                                "payload rule failed at " + failure.rulePath()));
                    }
                    for (var occurrence : found) {
                        active.run();
                        var steps = new ArrayList<>(locator.getAccessList());
                        steps.addAll(DocumentSchemaOccurrenceProjection.projectSteps(occurrence.path(), definitions.schemas, active));
                        var last = occurrence.path().getLast();
                        if (!(last instanceof DocumentSchemaOccurrences.Boundary boundary))
                            throw new IllegalStateException("occurrence path does not end at an Any boundary");
                        var reference = definitions.references.get(
                                new DocumentPayloadCheck.SchemaKey(boundary.typeUrl(), boundary.artifactSha256()));
                        if (reference == null) throw new IllegalStateException("occurrence schema was not selected");
                        occurrences.add(new Occurrence(fragment.part(), steps, reference.toProto(),
                                boundary.valueSha256(), boundary.valueSizeBytes()));
                    }
                }
            }
            active.run();
            if (!violations.isEmpty()) return new Rejected(violations);
            var accepted = new Accepted(definitions.references.get(containerKey).toProto(), occurrences,
                    definitions.artifacts, resources, opaqueFound, links, concepts, partConcepts);
            transferred = true;
            return accepted;
        } catch (DocumentAdmissionResources.ReservationFailure failed) {
            throw failed.original;
        } finally {
            if (!transferred) resources.close();
        }
    }

    /** Checks the link declarations reachable from a type; a broken one refuses the content. */
    private static void requireLinks(DocumentLinks.SchemaChecks checks, Descriptor type, String where) {
        try {
            checks.declares(type);
        } catch (DocumentLinks.SchemaRefused refused) {
            throw new ContentRefused("link schema of " + where + ": " + refused.getMessage(), refused);
        }
    }

    /** The occurrence path of an accepted root payload: its own boundary, the first step of every nested path. */
    private static List<DocumentSchemaOccurrences.Step> rootOccurrence(List<DocumentSchemaOccurrences.Occurrence> occurrences) {
        for (var occurrence : occurrences)
            if (occurrence.path().size() == 1) return occurrence.path();
        throw new IllegalStateException("accepted payload has no root occurrence");
    }

    /**
     * Supplies the already-decoded nested Any values of one root for the link and tag walks,
     * each decoded by {@link DocumentPayloadCheck} with the exact schema admission resolved
     * for that occurrence. An Any is found by its occurrence path, never by its bytes:
     * identical bytes elsewhere, typed or opaque, lend it nothing. An attested opaque
     * occurrence has no resolved schema at its path, so it is not decoded and its links and
     * tags are not read.
     */
    private static DocumentLinks.Unpacker nestedPayloads(DocumentPayloadCheck payload,
            DocumentSchemaDefinitions definitions, Runnable control) {
        record Resolved(DocumentSchemaOccurrences.Boundary boundary, DynamicMessage decoded) {}
        var resolved = new HashMap<List<DocumentSchemaOccurrences.Step>, Resolved>();
        var decodedByPath = payload.decodedOccurrences();
        for (var occurrence : payload.occurrences()) {
            var path = occurrence.path();
            if (!(path.getLast() instanceof DocumentSchemaOccurrences.Boundary boundary))
                throw new IllegalStateException("occurrence path does not end at an Any boundary");
            var schema = definitions.schemas.get(new DocumentPayloadCheck.SchemaKey(boundary.typeUrl(), boundary.artifactSha256()));
            if (schema == null) throw new IllegalStateException("occurrence schema was not selected");
            var decoded = decodedByPath.get(path);
            if (decoded == null) throw new IllegalStateException("occurrence payload was not decoded");
            resolved.put(List.copyOf(path.subList(0, path.size() - 1)), new Resolved(boundary, decoded));
        }
        return (at, typeUrl, value) -> {
            control.run();
            var found = resolved.get(at);
            if (found == null) return Optional.empty();
            var boundary = found.boundary();
            if (!boundary.typeUrl().equals(typeUrl) || boundary.valueSizeBytes() != value.size()
                    || !boundary.valueSha256().equals(DocumentSchemaOccurrences.sha256(value, control)))
                throw new IllegalStateException("An admitted Any occurrence does not match the value at its path");
            return Optional.of(new DocumentLinks.Entered(found.decoded(), boundary));
        };
    }

    /** The field path of an Any root: its access steps named against the container type. */
    static String rootPath(Descriptor container,
            List<DocumentSchemaOccurrences.Step> access) {
        var path = new StringBuilder();
        var current = container;
        FieldDescriptor field = null;
        for (var step : access) {
            switch (step) {
                case DocumentSchemaOccurrences.Field named -> {
                    field = current == null ? null : current.findFieldByNumber(named.number());
                    if (field == null) throw new IllegalStateException("Any root access names an undeclared field " + named.number());
                    if (!path.isEmpty()) path.append('.');
                    path.append(field.getName());
                    current = field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            && !field.isMapField() ? field.getMessageType() : null;
                }
                case DocumentSchemaOccurrences.Index index -> path.append('[').append(index.index()).append(']');
                case DocumentSchemaOccurrences.MapKey key -> {
                    path.append(DocumentLinks.subscript(key.value()));
                    var value = field == null ? null : field.getMessageType().findFieldByName("value");
                    current = value != null && value.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            ? value.getMessageType() : null;
                }
                case DocumentSchemaOccurrences.Boundary boundary ->
                        throw new IllegalStateException("Any root access crosses a boundary");
            }
        }
        if (path.isEmpty()) throw new IllegalStateException("Any root access is empty");
        return path.toString();
    }

    /**
     * The container-rooted field path of a payload rule failure under an Any root:
     * the root access path, any intermediate nested Any occurrence steps (entering
     * each Any boundary without a segment of its own), and the violating field path.
     */
    private static String failurePath(Descriptor container,
            List<DocumentSchemaOccurrences.Step> access,
            DocumentPayloadAssessment.Failure failure,
            Map<DocumentPayloadCheck.SchemaKey, DocumentSchemaBinding> schemas) {
        var path = new StringBuilder(rootPath(container, access));
        Descriptor current = null;
        FieldDescriptor field = null;
        for (var step : failure.occurrence()) {
            switch (step) {
                case DocumentSchemaOccurrences.Boundary boundary -> {
                    var schema = schemas.get(new DocumentPayloadCheck.SchemaKey(
                            boundary.typeUrl(), boundary.artifactSha256()));
                    current = schema == null ? null : schema.type();
                    field = null;
                }
                case DocumentSchemaOccurrences.Field named -> {
                    field = current == null ? null : current.findFieldByNumber(named.number());
                    if (field == null) throw new IllegalStateException("Any occurrence names an undeclared field " + named.number());
                    path.append('.').append(field.getName());
                    current = field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            && !field.isMapField() ? field.getMessageType() : null;
                }
                case DocumentSchemaOccurrences.Index index -> path.append('[').append(index.index()).append(']');
                case DocumentSchemaOccurrences.MapKey key -> {
                    path.append(DocumentLinks.subscript(key.value()));
                    var value = field == null ? null : field.getMessageType().findFieldByName("value");
                    current = value != null && value.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            ? value.getMessageType() : null;
                }
            }
        }
        if (!failure.fieldPath().isEmpty()) path.append('.').append(failure.fieldPath());
        return path.toString();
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

    /** A resolver's answer is host state: a bad one is a host failure, not a content refusal. */
    private static DocumentSchemaAssetBinding select(DocumentSchemaDefinitions definitions,
            DocumentSchemaAdmission.Resolver resolver, DocumentSchemaAdmission.Selection selection) {
        try {
            return definitions.select(resolver, selection);
        } catch (DocumentRetainedSchemaAssets.LimitExceeded | ai.protomolt.proto.descriptors.ClosedDescriptorSet.LimitExceededException budget) {
            throw new BudgetExhausted("schema resolution for " + selection.typeUrl() + ": " + budget.getMessage(), budget);
        } catch (IllegalArgumentException host) {
            throw new HostFailure("schema resolution for " + selection.typeUrl() + ": " + host.getMessage(), host);
        }
    }

    /** Lookup identity of one attested occurrence: its part and locator steps. */
    private record AttestedKey(DocumentPart part, List<RepositorySchemaOccurrenceStep> steps) {
        AttestedKey { steps = List.copyOf(steps); }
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
