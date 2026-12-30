package ai.protomolt.proto.graph;

import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.formats.Rfc3986;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.repo.admission.DocumentConcepts;
import ai.protomolt.proto.repo.admission.DocumentRetainedConcepts;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.ListLinksResponse;
import ai.protomolt.proto.repo.v2.OccurrenceLocator;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ResolvedLink;
import ai.protomolt.proto.repo.v2.ResolvedOccurrence;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SourceRevision;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import ai.protomolt.proto.skos.SkosConverter;
import ai.protomolt.proto.types.ConceptScheme;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.Message;
import java.nio.charset.StandardCharsets;
import ai.protomolt.proto.repo.admission.DocumentRetainedDefinitions;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.ReadWrite;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.Property;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.ResourceFactory;
import org.apache.jena.rdf.model.Statement;
import org.apache.jena.riot.system.StreamRDFLib;

/**
 * Rebuildable, trusted snapshot projection. The caller owns the Dataset and its
 * lifecycle. Use a dedicated dataset: its control graph is internal derived state,
 * not repository authority or an end-user authorization mechanism.
 */
public final class SnapshotProjector {
    /** Derived vocabulary; binary literals contain existing protobuf messages. */
    public static final String NS = "urn:protomolt:graph:v1:";
    /** Internal revision guards survive document graph deletion. */
    public static final String CONTROL_GRAPH = NS + "control";
    private static final String DCTERMS_SUBJECT = "http://purl.org/dc/terms/subject";
    private static final Property REVISION = property("revision");
    private static final Property DELETED = property("deleted");
    private static final Property VERSION = property("mappingVersion");
    private static final Property RELATION_MAPPING = property("relationMapping");
    private static final Property PREDICATE = property("predicate");
    private static final Property PRESENT_VIEW = property("view");
    private static final ProtoValidator VALIDATOR = ProtoValidator.create(List.of(new ProtomoltRuleSource()));
    private final Dataset dataset;
    private final String mappingVersion;
    private final Map<String, String> relations;
    private final Authorization authorization;

    /**
     * Trusted integration gate, invoked on every call including replays and deletes.
     * Must throw unless the source, snapshot and evidence belong to the same exact
     * authorized revision. References alone do not prove artifact retention. This
     * callback must check that association using genuine reader evidence; it must
     * not treat caller-supplied identifiers as permission. No permissive default exists.
     */
    @FunctionalInterface
    public interface Authorization {
        /**
         * Authorize and verify the supplied association, or throw with its cause.
         * Evidence is null for tombstones and concept manifest/validation records;
         * schemeOccurrence is supplied only for schemes. Concept projections authorize
         * the manifest, full validation record and each complete PartData separately.
         */
        void requireAuthorized(SourceRevision source, Message snapshot, Evidence evidence, ResolvedOccurrence schemeOccurrence);
    }

    /**
     * Retained part schema binding and resolved Any occurrences from the same revision.
     * For link and scheme projections, {@code core} is the retained CORE binding. For a
     * concept {@link PartData} authorization call, {@code binding} holds the selected CORE
     * or PARSED part binding. These are recorded as existing protobuf messages, not
     * reconstructed from type URLs. Links keep their own {@code (field_path, ordinal)}
     * identities; an Any locator is not fabricated for a link. A scheme must supply its
     * genuine resolved occurrence.
     */
    public record Evidence(PartSchemaBinding binding, List<ResolvedOccurrence> occurrences) {
        /** Require the CORE binding for links and schemes. Concept gates use binding(). */
        public PartSchemaBinding core() {
            if (binding.getPart().getPart() != DocumentPart.DOCUMENT_PART_CORE)
                throw new IllegalArgumentException("Expected CORE evidence");
            return binding;
        }

        /** Copy the evidence list to prevent mutation after authorization. */
        public Evidence {
            Objects.requireNonNull(binding, "retained part binding required");
            occurrences = List.copyOf(occurrences);
        }
    }

    /** Result distinguishes an exact replay from a committed replacement. */
    public enum Result { REPLACED, REPLAYED }

    /**
     * The snapshot views a document's derived graph is assembled from (#1106). Each view is a
     * named graph of its own under the document, so links, scheme and concepts for one exact
     * revision coexist; the document keeps a single revision guard, so a newer revision of
     * any view drops every view of the older one and a graph never mixes revisions.
     */
    public enum View {
        LINKS("links"), SCHEME("scheme"), CONCEPTS("concepts");
        private final String kind;
        View(String kind) { this.kind = kind; }
        /** The {@code kind} literal written on the view's revision root and recorded in the guard. */
        public String kind() { return kind; }
    }

    /**
     * @param dataset dedicated dataset supporting atomic abortable transactions
     * @param mappingVersion explicit immutable mapping release identifier
     * @param relations exhaustive static relation-to-absolute-URI table; no inference
     * @param authorization trusted exact-revision authorization/evidence gate
     */
    public SnapshotProjector(Dataset dataset, String mappingVersion, Map<String, String> relations,
                             Authorization authorization) {
        this.dataset = Objects.requireNonNull(dataset, "dataset");
        if (!dataset.supportsTransactions() || !dataset.supportsTransactionAbort())
            throw new IllegalArgumentException("An abortable transactional Dataset is required");
        requireText(mappingVersion, "mapping version");
        this.mappingVersion = mappingVersion;
        this.relations = Map.copyOf(Objects.requireNonNull(relations, "relations"));
        this.relations.forEach((relation, iri) -> {
            requireText(relation, "relation");
            if (!Rfc3986.isUri(iri) || iri.startsWith(NS)) throw new IllegalArgumentException("Mapping predicate must be an absolute URI");
        });
        this.authorization = Objects.requireNonNull(authorization, "authorization gate required");
    }

    /**
     * Projects links from a complete exact-revision {@link ListLinksResponse}.
     *
     * @param source positive-revision source identity
     * @param links complete links response whose revision matches {@code source}
     * @param evidence retained CORE schema binding and resolved occurrences
     * @return {@link Result#REPLACED} when the graph changed or {@link Result#REPLAYED} on equivalent replay
     * @throws IllegalArgumentException when inputs, mappings, or evidence are invalid
     * @throws IllegalStateException when the revision is stale or conflicts with an existing projection
     */
    public Result replaceLinks(SourceRevision source, ListLinksResponse links, Evidence evidence) {
        authorize(source, links, evidence, null);
        if (links.getRevision() != source.getRevision()) throw new IllegalArgumentException("Snapshot revision mismatch");
        requireEvidence(evidence);
        try (ModelScope model = new ModelScope(base(source, evidence, View.LINKS))) {
            var root = model.value.createResource(sourceIri(source));
            var context = new LinkProjection(model.value, root, source, links.toBuilder().clearLinks(), new HashSet<>());
            for (var link : links.getLinksList()) {
                projectLink(context, link);
            }
            root.addLiteral(property("snapshotSha256"), MessageFingerprints.fingerprint(context.stableLinks().build()));
            return replace(source, View.LINKS, model.value);
        }
    }

    private record LinkProjection(
            Model model,
            Resource root,
            SourceRevision source,
            ListLinksResponse.Builder stableLinks,
            Set<String> seen) {}

    private void projectLink(LinkProjection context, ResolvedLink link) {
        String occurrenceIri = sourceIri(context.source()) + ":link:"
                + encode(link.getFieldPath()) + ":" + link.getOrdinal();
        if (!context.seen().add(occurrenceIri)) throw new IllegalArgumentException("Duplicate link occurrence");
        requireText(link.getFieldPath(), "field path");
        var occurrence = context.model().createResource(occurrenceIri);
        context.root().addProperty(property("occurrence"), occurrence);
        occurrence.addLiteral(property("fieldPath"), link.getFieldPath())
                .addLiteral(property("ordinal"), link.getOrdinal())
                .addLiteral(property("relation"), link.getRelation());
        if (link.hasLabel()) occurrence.addLiteral(property("label"), link.getLabel());
        if (!link.hasStaticTarget()) {
            context.stableLinks().addLinks(link);
            binary(occurrence, "selectorProto", link.getDynamicTarget());
            return;
        }
        var target = link.getStaticTarget();
        // Deliberately exclude reader-relative availability/tombstone flags from replay identity.
        context.stableLinks().addLinks(link.toBuilder().setStaticTarget(target.toBuilder()
                .clearTargetTombstoned().clearTargetUnavailable()));
        requireAddress(target.getAddress());
        if (!target.getAddress().getAccountId().equals(context.source().getAddress().getAccountId()))
            throw new IllegalArgumentException("Cross-account link refused");
        String predicate = relations.get(link.getRelation());
        if (predicate == null) throw new IllegalArgumentException("Unmapped static relation: " + link.getRelation());
        String targetIri = target.hasPinnedRevision()
                ? sourceIri(SourceRevision.newBuilder().setAddress(target.getAddress())
                        .setRevision(target.getPinnedRevision()).build())
                : documentIri(target.getAddress());
        var targetResource = context.model().createResource(targetIri);
        context.root().addProperty(context.model().createProperty(predicate), targetResource);
        occurrence.addProperty(property("target"), targetResource)
                .addProperty(PREDICATE, context.model().createResource(predicate));
        binary(targetResource, "addressProto", target.getAddress());
        if (target.hasPinnedRevision()) targetResource.addLiteral(REVISION, target.getPinnedRevision());
    }

    /**
     * Export a typed scheme through the existing strict converter. The supplied
     * occurrence must be one of the retained evidence entries. The trusted gate
     * establishes payload/schema/source association; this method does not decode Any.
     */
    public Result replaceScheme(SourceRevision source, ConceptScheme scheme, Evidence evidence,
                                ResolvedOccurrence occurrence, SkosConverter converter) {
        authorize(source, scheme, evidence, occurrence);
        requireEvidence(evidence);
        if (!evidence.occurrences().contains(Objects.requireNonNull(occurrence, "scheme occurrence required")))
            throw new IllegalArgumentException("Scheme occurrence absent from retained evidence");
        String typeUrl = occurrence.getSchema().getTypeUrl();
        int slash = typeUrl.lastIndexOf('/');
        if (slash <= 0 || !typeUrl.substring(slash + 1).equals(ConceptScheme.getDescriptor().getFullName()))
            throw new IllegalArgumentException("Retained occurrence must name ConceptScheme");
        Objects.requireNonNull(converter, "converter");
        try (ModelScope model = new ModelScope(base(source, evidence, View.SCHEME))) {
            try (var rdf = new ModelScope(ModelFactory.createDefaultModel())) {
                converter.write(scheme, StreamRDFLib.graph(rdf.value.getGraph()));
                var triples = rdf.value.getGraph().find();
                try {
                    triples.forEachRemaining(triple -> {
                        for (var node : List.of(triple.getSubject(), triple.getPredicate(), triple.getObject()))
                            if (node.isURI() && node.getURI().startsWith(NS))
                                throw new IllegalArgumentException("SKOS IRI overlaps reserved projection namespace");
                    });
                } finally { triples.close(); }
                model.value.add(rdf.value);
            }
            binary(model.value.createResource(sourceIri(source)), "schemeOccurrenceProto", occurrence);
            // Preserve typed input identity, including ordering not represented by RDF.
            model.value.createResource(sourceIri(source)).addLiteral(property("snapshotSha256"),
                    MessageFingerprints.fingerprint(scheme));
            return replace(source, View.SCHEME, model.value);
        }
    }

    /**
     * Replace the complete concept-tag view of an authorized exact revision. All
     * PRESENT CORE/PARSED parts in its manifest must be supplied as complete frames.
     * The gate must establish that manifest and validation belong to this source;
     * the retained reader verifies fragment/artifact hashes and typed/opaque paths.
     * This snapshot replaces the document's concepts view only; the links and scheme
     * views of the same revision stay beside it (#1106).
     *
     * @param source positive-revision source identity matching {@code manifest}
     * @param manifest live revision manifest (non-tombstone)
     * @param validation content validation record for the exact revision
     * @param parts complete {@link PartData} frames for every PRESENT CORE/PARSED part
     * @param reader retained concept reader verifying fragments, schemas, and occurrences
     * @return {@link Result#REPLACED} when the graph changed or {@link Result#REPLAYED} on equivalent replay
     * @throws IllegalArgumentException when manifest, validation, parts, or tags are inconsistent or malformed
     * @throws IllegalStateException when the revision is stale or conflicts with an existing projection
     */
    public Result replaceConcepts(SourceRevision source, DocumentManifest manifest,
            RevisionValidation validation, List<PartData> parts, DocumentRetainedConcepts reader) {
        authorize(source, manifest, null, null);
        Objects.requireNonNull(validation, "retained validation record");
        authorization.requireAuthorized(source, validation, null, null);
        Objects.requireNonNull(reader, "retained concept reader").requireEvidenceWithinLimit(validation);
        valid(validation);
        if (manifest.getTombstone() || !manifest.getAddress().equals(source.getAddress())
                || manifest.getRevision() != source.getRevision())
            throw new IllegalArgumentException("Concept snapshot must name the same live exact revision");
        if (validation.getStatus() != ValidationStatus.VALIDATION_STATUS_TYPED_VALID
                && validation.getStatus() != ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED)
            throw new IllegalArgumentException(
                    "Concept snapshot requires content validation status, got " + validation.getStatus());
        Objects.requireNonNull(parts, "concept fragments");
        var entries = collectConceptEntries(manifest);
        var bindings = conceptBindings(entries, validation);
        var supplied = matchConceptParts(entries, parts);
        for (var selector : entries.keySet()) {
            var evidence = new Evidence(bindings.get(selector), validation.getResolvedOccurrencesList().stream()
                    .filter(o -> o.getOccurrence().getPart().equals(selector)).toList());
            authorize(source, supplied.get(selector), evidence, null);
        }
        try (ModelScope model = new ModelScope(base(source, View.CONCEPTS))) {
            var root = model.value.createResource(sourceIri(source));
            var verdict = reader.verdict(manifest.getPartsList(), validation);
            root.addLiteral(property("candidateSha256"), validation.getCandidateSha256());
            validationEvidence(model.value, root, validation);
            var context = new ConceptProjection(model.value, root, source, verdict);
            for (var entry : entries.values()) {
                projectConceptPart(context, entry, supplied.get(entry.getSelector()), bindings.get(entry.getSelector()), reader);
            }
            return replace(source, View.CONCEPTS, model.value);
        }
    }

    /**
     * Record the content evidence of a revision's validation: its status, every resolved
     * occurrence, and for each opaque occurrence only its locator, type URL, digest and
     * length. Write authority, opaque writer grants, producing-step provenance and rule
     * results stay in the repository's validation record and never enter the graph, so a
     * reader of the graph learns nothing about who was allowed to write.
     *
     * @param model the candidate graph model
     * @param root the source revision resource
     * @param validation the authorized validation record of the exact revision
     */
    static void validationEvidence(Model model, Resource root, RevisionValidation validation) {
        root.addLiteral(property("validationStatus"), validation.getStatus().name());
        for (var occurrence : validation.getResolvedOccurrencesList()) binary(root, "resolvedOccurrenceProto", occurrence);
        for (var opaque : validation.getOpaqueOccurrencesList()) {
            var node = model.createResource(root.getURI() + ":opaque:"
                    + MessageFingerprints.fingerprint(opaque.getOccurrence()));
            if (model.contains(root, property("opaqueOccurrence"), node))
                throw new IllegalArgumentException("Duplicate opaque occurrence");
            root.addProperty(property("opaqueOccurrence"), node);
            binary(node, "occurrenceLocatorProto", opaque.getOccurrence());
            node.addLiteral(property("typeUrl"), opaque.getTypeUrl())
                    .addLiteral(property("payloadSha256"), opaque.getSha256())
                    .addLiteral(property("payloadLength"), opaque.getLength());
        }
    }

    private record ConceptProjection(
            Model model,
            Resource root,
            SourceRevision source,
            DocumentRetainedDefinitions.Verdict verdict) {}

    private static Map<PartSelector, PartManifestEntry> collectConceptEntries(DocumentManifest manifest) {
        var entries = new LinkedHashMap<PartSelector, PartManifestEntry>();
        var seen = new HashSet<PartSelector>();
        for (var entry : manifest.getPartsList()) {
            if (!seen.add(entry.getSelector())) throw new IllegalArgumentException("Duplicate manifest part");
            if (conceptPart(entry.getSelector()) && entry.getState() == PartState.PART_STATE_PRESENT)
                entries.put(entry.getSelector(), entry);
        }
        if (!entries.containsKey(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE).build()))
            throw new IllegalArgumentException("A live concept snapshot requires retained CORE content");
        return entries;
    }

    private static Map<PartSelector, PartSchemaBinding> conceptBindings(
            Map<PartSelector, PartManifestEntry> entries, RevisionValidation validation) {
        var bindings = new LinkedHashMap<PartSelector, PartSchemaBinding>();
        for (var binding : validation.getPartSchemasList()) {
            var part = binding.getPart();
            if (!conceptPart(part)) continue;
            if (!entries.containsKey(part))
                throw new IllegalArgumentException("Validation retains schema binding for non-present " + part.getPart());
            if (bindings.putIfAbsent(part, binding) != null)
                throw new IllegalArgumentException("Part needs one retained binding");
        }
        if (!bindings.keySet().equals(entries.keySet()))
            throw new IllegalArgumentException("Part needs one retained binding");
        for (var occurrence : validation.getResolvedOccurrencesList()) {
            var part = occurrence.getOccurrence().getPart();
            if (conceptPart(part) && !entries.containsKey(part))
                throw new IllegalArgumentException("Validation retains resolved occurrence for non-present " + part.getPart());
        }
        for (var occurrence : validation.getOpaqueOccurrencesList()) {
            var part = occurrence.getOccurrence().getPart();
            if (conceptPart(part) && !entries.containsKey(part))
                throw new IllegalArgumentException("Validation retains opaque occurrence for non-present " + part.getPart());
        }
        return bindings;
    }

    private static Map<PartSelector, PartData> matchConceptParts(
            Map<PartSelector, PartManifestEntry> entries, List<PartData> parts) {
        var supplied = new LinkedHashMap<PartSelector, PartData>();
        for (var part : List.copyOf(parts)) {
            if (!entries.containsKey(part.getSelector()) || supplied.putIfAbsent(part.getSelector(), part) != null)
                throw new IllegalArgumentException("Unexpected or duplicate concept fragment");
        }
        if (!supplied.keySet().equals(entries.keySet()))
            throw new IllegalArgumentException("Every retained CORE/PARSED fragment is required");
        return supplied;
    }

    private void projectConceptPart(
            ConceptProjection context,
            PartManifestEntry entry,
            PartData part,
            PartSchemaBinding binding,
            DocumentRetainedConcepts reader) {
        var tags = reader.read(context.source().getAddress().getDocId(), part, context.verdict());
        var partNode = context.model().createResource(
                sourceIri(context.source()) + ":part:" + entry.getSelector().getPartValue());
        context.root().addProperty(property("part"), partNode);
        binary(partNode, "partSchemaProto", binding);
        partNode.addLiteral(property("partSha256"), entry.getSha256());
        var seenOccurrences = new HashSet<String>();
        for (var tag : tags) {
            addConceptTag(context, partNode, tag, seenOccurrences);
        }
    }

    private static void addConceptTag(
            ConceptProjection context,
            Resource partNode,
            DocumentConcepts.Tag tag,
            Set<String> seenOccurrences) {
        requireText(tag.fieldPath(), "tag field path");
        requireText(tag.schemeId(), "tag scheme id");
        requireText(tag.conceptId(), "tag concept id");
        var concept = context.model().createResource(NS + "concept:"
                + encode(context.source().getAddress().getAccountId()) + ":"
                + encode(tag.schemeId()) + ":" + encode(tag.conceptId()));
        concept.addLiteral(property("schemeId"), tag.schemeId())
                .addLiteral(property("conceptId"), tag.conceptId());
        context.root().addProperty(context.model().createProperty(DCTERMS_SUBJECT), concept);
        var occurrenceIri = partNode.getURI() + ":tag:" + encode(tag.fieldPath()) + ":" + tag.ordinal();
        if (!seenOccurrences.add(occurrenceIri))
            throw new IllegalArgumentException("Duplicate concept tag occurrence");
        var occurrence = context.model().createResource(occurrenceIri);
        partNode.addProperty(property("occurrence"), occurrence);
        occurrence.addProperty(property("concept"), concept);
        occurrence.addLiteral(property("fieldPath"), tag.fieldPath())
                .addLiteral(property("ordinal"), tag.ordinal())
                .addLiteral(property("repeated"), tag.repeated())
                .addLiteral(property("schemeId"), tag.schemeId())
                .addLiteral(property("conceptId"), tag.conceptId());
    }

    private static boolean conceptPart(PartSelector selector) {
        return selector.hasPart() && (selector.getPart() == DocumentPart.DOCUMENT_PART_CORE
                || selector.getPart() == DocumentPart.DOCUMENT_PART_PARSED);
    }

    /** Remove every view of the document using a genuine authorized tombstone; retain its revision guard. */
    public Result delete(DocumentManifest tombstone) {
        Objects.requireNonNull(tombstone, "tombstone");
        var source = SourceRevision.newBuilder().setAddress(tombstone.getAddress())
                .setRevision(tombstone.getRevision()).build();
        authorize(source, tombstone, null, null);
        if (!tombstone.getTombstone()) throw new IllegalArgumentException("An explicit tombstone is required");
        return deleteViews(source);
    }

    /** Stable full-address document identity, with unambiguous protobuf framing. */
    public static String documentIri(NodeAddress address) {
        requireAddress(address);
        return NS + "document:" + MessageFingerprints.fingerprint(address);
    }

    /** The document's revision guard in the control graph; it survives deletion of every view. */
    public static String graphIri(NodeAddress address) { return documentIri(address) + ":graph"; }

    /** One mutable derived graph per full document address and view. Revision is recorded inside it. */
    public static String graphIri(NodeAddress address, View view) {
        return viewGraphIri(graphIri(address), Objects.requireNonNull(view, "view").kind());
    }

    static String viewGraphIri(String guardIri, String kind) {
        return guardIri + ":" + kind;
    }

    /** Exact source identity; does not resolve a mutable current revision. */
    public static String sourceIri(SourceRevision source) {
        if (source.getRevision() <= 0) throw new IllegalArgumentException("An exact positive revision is required");
        return documentIri(source.getAddress()) + ":revision:" + source.getRevision();
    }

    private void authorize(SourceRevision source, Message snapshot, Evidence evidence, ResolvedOccurrence schemeOccurrence) {
        sourceIri(source);
        Objects.requireNonNull(snapshot, "snapshot");
        authorization.requireAuthorized(source, snapshot, evidence, schemeOccurrence);
        valid(source);
        valid(snapshot);
    }

    private static void requireEvidence(Evidence evidence) {
        Objects.requireNonNull(evidence, "retained evidence required");
        valid(evidence.core());
        if (evidence.core().getPart().getPart() != DocumentPart.DOCUMENT_PART_CORE)
            throw new IllegalArgumentException("A retained CORE binding is required");
        var seen = new HashSet<OccurrenceLocator>();
        for (var occurrence : evidence.occurrences()) {
            valid(occurrence);
            if (!occurrence.getOccurrence().getPart().equals(evidence.core().getPart()))
                throw new IllegalArgumentException("Occurrence must belong to the supplied CORE part");
            if (!seen.add(occurrence.getOccurrence())) throw new IllegalArgumentException("Duplicate retained occurrence");
        }
    }

    private Model base(SourceRevision source, Evidence evidence, View view) {
        var model = base(source, view);
        var root = model.createResource(sourceIri(source));
        binary(root, "coreSchemaProto", evidence.core());
        for (var occurrence : evidence.occurrences()) binary(root, "resolvedOccurrenceProto", occurrence);
        return model;
    }

    private Model base(SourceRevision source, View view) {
        var model = ModelFactory.createDefaultModel();
        var root = model.createResource(sourceIri(source));
        root.addProperty(property("document"), model.createResource(documentIri(source.getAddress())))
                .addLiteral(REVISION, source.getRevision()).addLiteral(VERSION, mappingVersion)
                .addLiteral(property("kind"), view.kind());
        binary(root, "sourceProto", source);
        relations.forEach((relation, iri) -> root.addProperty(RELATION_MAPPING,
                model.createResource(NS + "relation:" + encode(relation)).addProperty(PREDICATE,
                        model.createResource(iri))));
        return model;
    }

    /**
     * Replace one view of the document for an exact revision. The guard decides: an older
     * revision is stale; the guard's revision adds the view beside the others, replays an
     * isomorphic one and refuses a different one, a tombstoned revision or another mapping
     * version; a newer revision drops every view of the older revision first.
     */
    private Result replace(SourceRevision source, View view, Model candidate) {
        return write(() -> {
            var state = guard(source.getAddress());
            String graph = graphIri(source.getAddress(), view);
            var previous = state.getProperty(REVISION);
            if (previous != null) {
                long revision = previous.getLong();
                if (source.getRevision() < revision) throw new IllegalStateException("Stale snapshot revision");
                if (source.getRevision() == revision) {
                    if (state.getRequiredProperty(DELETED).getBoolean()
                            || !state.getRequiredProperty(VERSION).getString().equals(mappingVersion))
                        throw new IllegalStateException("Conflicting snapshot replay or mapping version");
                    if (state.hasProperty(PRESENT_VIEW, view.kind())) {
                        if (!dataset.getNamedModel(graph).isIsomorphicWith(candidate))
                            throw new IllegalStateException("Conflicting snapshot replay or mapping version");
                        return Result.REPLAYED;
                    }
                    // Every existing view shares its revision's immutable table, so one sibling suffices.
                    String sibling = viewGraphIri(state.getURI(), state.getRequiredProperty(PRESENT_VIEW).getString());
                    String rootIri = sourceIri(source);
                    if (!relationTable(dataset.getNamedModel(sibling).getResource(rootIri))
                            .equals(relationTable(candidate.getResource(rootIri))))
                        throw new IllegalStateException("Conflicting relation table for this revision");
                    dataset.addNamedModel(graph, candidate);
                    state.addProperty(PRESENT_VIEW, view.kind());
                    return Result.REPLACED;
                }
            }
            removeViews(source.getAddress());
            dataset.addNamedModel(graph, candidate);
            state.removeProperties().addLiteral(REVISION, source.getRevision()).addLiteral(DELETED, false)
                    .addLiteral(VERSION, mappingVersion).addProperty(PRESENT_VIEW, view.kind());
            return Result.REPLACED;
        });
    }

    /** Each predicate statement pairs a relation IRI with its configured target IRI. */
    private static Set<Statement> relationTable(Resource root) {
        var mappings = root.listProperties(RELATION_MAPPING);
        try {
            return mappings.mapWith(mapping -> mapping.getResource().getRequiredProperty(PREDICATE)).toSet();
        } finally {
            mappings.close();
        }
    }

    /** Remove every view at a newer tombstone revision; replay an equal tombstone; refuse a live one. */
    private Result deleteViews(SourceRevision source) {
        return write(() -> {
            var state = guard(source.getAddress());
            var previous = state.getProperty(REVISION);
            if (previous != null) {
                long revision = previous.getLong();
                if (source.getRevision() < revision) throw new IllegalStateException("Stale snapshot revision");
                if (source.getRevision() == revision) {
                    if (!state.getRequiredProperty(DELETED).getBoolean()
                            || !state.getRequiredProperty(VERSION).getString().equals(mappingVersion))
                        throw new IllegalStateException("Conflicting snapshot replay or mapping version");
                    return Result.REPLAYED;
                }
            }
            removeViews(source.getAddress());
            state.removeProperties().addLiteral(REVISION, source.getRevision()).addLiteral(DELETED, true)
                    .addLiteral(VERSION, mappingVersion);
            return Result.REPLACED;
        });
    }

    private Resource guard(NodeAddress address) {
        String identity = graphIri(address);
        var state = dataset.getNamedModel(CONTROL_GRAPH).createResource(identity);
        boolean liveWithoutViews = state.hasProperty(REVISION)
                && !state.getRequiredProperty(DELETED).getBoolean() && !state.hasProperty(PRESENT_VIEW);
        if (liveWithoutViews || dataset.containsNamedModel(identity))
            throw new IllegalStateException("Single-graph layout detected. Rebuild into a fresh dataset.");
        return state;
    }

    private void removeViews(NodeAddress address) {
        for (var view : View.values()) dataset.removeNamedModel(graphIri(address, view));
    }

    /** One abortable WRITE transaction around the guard check and graph mutation; nothing survives a failure. */
    private Result write(Supplier<Result> body) {
        if (dataset.isInTransaction()) throw new IllegalStateException("Projector must own its transaction");
        try (var turn = WriterTurn.await(dataset, Cancellation.NONE)) {
            return writeInTurn(body);
        }
    }

    private Result writeInTurn(Supplier<Result> body) {
        dataset.begin(ReadWrite.WRITE);
        Throwable primaryFailure = null;
        try {
            Result result = body.get();
            dataset.commit();
            return result;
        } catch (RuntimeException | Error failure) {
            primaryFailure = failure;
            try { dataset.abort(); } catch (RuntimeException | Error abort) { failure.addSuppressed(abort); }
            throw failure;
        } finally {
            try { dataset.end(); }
            catch (RuntimeException | Error end) {
                if (primaryFailure == null) throw end;
                primaryFailure.addSuppressed(end);
            }
        }
    }

    private static void binary(Resource resource, String name, Message message) {
        resource.addLiteral(property(name), Base64.getEncoder().encodeToString(MessageFingerprints.deterministicBytes(message)));
    }

    private static Property property(String name) { return ResourceFactory.createProperty(NS + name); }
    private static String encode(String text) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }
    private static void requireText(String text, String name) {
        if (text == null || text.isBlank()) throw new IllegalArgumentException(name + " is required");
        requireUnicode(text, name);
    }
    private static void requireUnicode(String text, String name) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (++i >= text.length() || !Character.isLowSurrogate(text.charAt(i)))
                    throw new IllegalArgumentException("Malformed UTF-16 in " + name);
            } else if (Character.isLowSurrogate(c)) throw new IllegalArgumentException("Malformed UTF-16 in " + name);
        }
    }
    private static void requireAddress(NodeAddress address) {
        known(address);
        requireText(address.getAccountId(), "account");
        requireText(address.getGraphId(), "graph");
        requireText(address.getGraphAddressId(), "graph address");
        requireText(address.getDocId(), "document");
    }
    private static void valid(Message message) {
        known(message);
        var result = VALIDATOR.validate(message);
        if (!result.valid()) throw new IllegalArgumentException("Invalid snapshot/evidence: " + result);
    }
    private static void known(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) throw new IllegalArgumentException("Unknown fields in " + message.getDescriptorForType().getFullName());
        message.getAllFields().forEach((field, value) -> {
            if (field.getJavaType() == com.google.protobuf.Descriptors.FieldDescriptor.JavaType.STRING) {
                if (field.isRepeated()) for (Object item : (List<?>) value) requireUnicode((String) item, field.getFullName());
                else requireUnicode((String) value, field.getFullName());
            }
            if (field.getJavaType() == com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                if (field.isRepeated()) for (Object item : (List<?>) value) known((Message) item);
                else known((Message) value);
            }
        });
    }

    // Jena Model predates AutoCloseable. Keep every temporary model scoped.
    private static final class ModelScope implements AutoCloseable {
        private final Model value;
        private ModelScope(Model value) { this.value = value; }
        @Override public void close() { value.close(); }
    }
}
