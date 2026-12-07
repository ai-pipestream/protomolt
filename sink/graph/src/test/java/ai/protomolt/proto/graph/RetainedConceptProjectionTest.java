package ai.protomolt.proto.graph;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.repo.admission.*;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.WriteProvenance;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.ParseStatus;
import ai.protomolt.proto.repo.v1.ParserDocument;
import ai.protomolt.proto.repo.v1.ParserResult;
import ai.protomolt.proto.repo.v1.PublicationSchemaCondition;
import ai.protomolt.proto.repo.v1.RepositorySchemaAsset;
import ai.protomolt.proto.repo.v1.RepositorySchemaOccurrenceStep;
import ai.protomolt.proto.repo.v1.SchemaCompilationOrigin;
import ai.protomolt.proto.repo.v1.SchemaCompilationProvenance;
import ai.protomolt.proto.repo.v1.SchemaCompilerEvidence;
import ai.protomolt.proto.repo.v1.SchemaToolIdentity;
import ai.protomolt.proto.repo.v2.*;
import ai.protomolt.proto.types.ConceptRef;
import ai.protomolt.proto.types.ConceptsProto;
import ai.protomolt.proto.validate.CelRule;
import ai.protomolt.proto.validate.FieldRules;
import ai.protomolt.proto.validate.ValidateProto;
import ai.protomolt.proto.validate.spi.ConceptSchemeCatalog;
import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.skos.SkosConverter;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import ai.protomolt.proto.types.ConceptScheme;
import java.util.concurrent.atomic.AtomicReference;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.*;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.query.ReadWrite;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.ResourceFactory;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class RetainedConceptProjectionTest {
    private static final String NS = SnapshotProjector.NS;
    private static final PartSelector CORE = PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE).build();
    private static final PartSelector PARSED = PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_PARSED).build();
    private static final NodeAddress ADDRESS = NodeAddress.newBuilder().setAccountId("account")
            .setGraphId("graph").setGraphAddressId("ds").setDocId("document").build();
    private static final DocumentSchemaAdmission.Limits LIMITS = DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS;

    @Test void retainedCoreAndParsedTagsKeepPartAndOccurrenceIdentityAndReplay() throws Exception {
        var fixture = fixture();
        try (var scope = new Scope()) {
            var authorizations = new ArrayList<Class<?>>();
            var projector = projector(scope.dataset, (source, snapshot, evidence, selected) -> {
                assertThat(source).isEqualTo(source(2));
                authorizations.add(snapshot.getClass());
            });
            assertThat(projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader()))
                    .isEqualTo(SnapshotProjector.Result.REPLACED);
            assertThat(authorizations).containsExactly(DocumentManifest.class, RevisionValidation.class, PartData.class, PartData.class);
            var graph = read(scope.dataset);
            try {
                var paths = graph.listStatements(null, ResourceFactory.createProperty(NS + "fieldPath"), (String) null).toList();
                assertThat(paths).extracting(s -> s.getString()).containsExactlyInAnyOrder(
                        "structured_data.tags", "structured_data.tags",
                        "parser_results[\"tagger\"].document.shape.tags", "parser_results[\"tagger\"].document.shape.tags");
                assertThat(graph.listSubjectsWithProperty(ResourceFactory.createProperty(NS + "ordinal")).toList()).hasSize(4);
                assertThat(graph.listObjectsOfProperty(ResourceFactory.createProperty("http://purl.org/dc/terms/subject")).toList())
                        .hasSize(1); // Equal tags coalesce only the concept, never their four occurrences.
                assertThat(graph.listObjectsOfProperty(ResourceFactory.createProperty(NS + "partSchemaProto")).toList()).hasSize(2);
                assertThat(projector.replaceConcepts(source(2), fixture.manifest, fixture.validation,
                        List.of(fixture.parts.getLast(), fixture.parts.getFirst()), fixture.reader()))
                        .isEqualTo(SnapshotProjector.Result.REPLAYED);
                assertGraphEquals(scope.dataset, graph);
            } finally { graph.close(); }
        }
    }

    @Test void viewsOfOneRevisionRequireTheSameRelationTable() throws Exception {
        var fixture = fixture();
        var relations = new LinkedHashMap<String, String>();
        relations.put("references", "https://example.org/cites");
        relations.put("related", "https://example.org/see-also");
        var swapped = Map.of("references", relations.get("related"), "related", relations.get("references"));
        var evidence = new SnapshotProjector.Evidence(fixture.validation.getPartSchemas(0), List.of());
        var links = ListLinksResponse.newBuilder().setRevision(2).build();
        SnapshotProjector.Authorization authorize = (source, snapshot, retained, occurrence) -> {};
        try (var scope = new Scope()) {
            var dataset = scope.dataset;
            var first = new SnapshotProjector(dataset, "v1", relations, authorize);
            first.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader());
            var concepts = read(dataset);
            var guard = ModelFactory.createDefaultModel();
            try {
                dataset.begin(ReadWrite.READ);
                try { guard.add(dataset.getNamedModel(SnapshotProjector.CONTROL_GRAPH)); }
                finally { dataset.end(); }
                var added = new LinkedHashMap<>(relations);
                added.put("parent", "https://example.org/parent");
                for (var changed : List.of(swapped, Map.of("references", relations.get("references")), added)) {
                    var other = new SnapshotProjector(dataset, "v1", changed, authorize);
                    assertThatThrownBy(() -> other.replaceLinks(source(2), links, evidence))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("Conflicting");
                    dataset.begin(ReadWrite.READ);
                    try {
                        assertThat(dataset.containsNamedModel(SnapshotProjector.graphIri(ADDRESS, SnapshotProjector.View.LINKS)))
                                .isFalse();
                        assertThat(dataset.getNamedModel(SnapshotProjector.CONTROL_GRAPH).isIsomorphicWith(guard)).isTrue();
                        assertThat(dataset.getNamedModel(SnapshotProjector.graphIri(ADDRESS, SnapshotProjector.View.CONCEPTS))
                                .isIsomorphicWith(concepts)).isTrue();
                    } finally { dataset.end(); }
                }
                var reordered = new SnapshotProjector(dataset, "v1", relations.reversed(), authorize);
                assertThat(reordered.replaceLinks(source(2), links, evidence)).isEqualTo(SnapshotProjector.Result.REPLACED);
                assertThat(first.replaceLinks(source(2), links, evidence)).isEqualTo(SnapshotProjector.Result.REPLAYED);
                var newer = new SnapshotProjector(dataset, "v2", swapped, authorize);
                assertThat(newer.replaceLinks(source(3), links.toBuilder().setRevision(3).build(), evidence))
                        .isEqualTo(SnapshotProjector.Result.REPLACED);
            } finally {
                guard.close();
                concepts.close();
            }
        }
    }

    @Test void conceptsCoexistWithLinksAndSchemeOfTheSameRevisionAndLeaveWithThem() throws Exception {
        // #1106: the three views of one exact revision are three named graphs under one revision guard.
        var fixture = fixture();
        var schemaRef = RepositorySchemaAssetReference.newBuilder()
                .setTypeUrl("type.googleapis.com/example.Core").setDescriptorSha256("a".repeat(64))
                .setMetadataCodec("repository-schema-asset").setMetadataVersion(1).setMetadataSha256("b".repeat(64)).build();
        var core = PartSchemaBinding.newBuilder().setPart(CORE).setFragmentSchema(schemaRef).build();
        var converter = new SkosConverter("subjects", "https://example.org/scheme", Map.of());
        var scheme = converter.read(new ByteArrayInputStream(("""
                @prefix skos: <http://www.w3.org/2004/02/skos/core#> .
                <https://example.org/scheme> a skos:ConceptScheme; skos:prefLabel "Subjects"@en .
                <https://example.org/a> a skos:Concept; skos:inScheme <https://example.org/scheme>; skos:prefLabel "Alpha"@en .
                """).getBytes(StandardCharsets.UTF_8)), SkosConverter.Format.TURTLE);
        var schemeOccurrence = ResolvedOccurrence.newBuilder()
                .setSchema(schemaRef.toBuilder().setTypeUrl("type.googleapis.com/" + ConceptScheme.getDescriptor().getFullName()))
                .setOccurrence(OccurrenceLocator.newBuilder().setPart(CORE).addSteps(RepositorySchemaOccurrenceStep.newBuilder().setFieldNumber(4)))
                .setPayloadSha256(MessageFingerprints.fingerprint(scheme)).setPayloadLength(scheme.getSerializedSize()).build();
        var evidence = new SnapshotProjector.Evidence(core, List.of(schemeOccurrence));
        var links = ListLinksResponse.newBuilder().setRevision(2).build();
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (s, m, e, o) -> {});
            assertThat(projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader()))
                    .isEqualTo(SnapshotProjector.Result.REPLACED);
            var concepts = read(scope.dataset);
            try {
                assertThat(projector.replaceLinks(source(2), links, evidence)).isEqualTo(SnapshotProjector.Result.REPLACED);
                assertThat(projector.replaceScheme(source(2), scheme, evidence, schemeOccurrence, converter)).isEqualTo(SnapshotProjector.Result.REPLACED);
                // All three read back for revision 2, the concepts view untouched by the other two.
                assertGraphEquals(scope.dataset, concepts);
                for (var view : SnapshotProjector.View.values()) {
                    var graph = read(scope.dataset, view);
                    try {
                        assertThat(graph.getResource(SnapshotProjector.sourceIri(source(2)))
                                .getRequiredProperty(ResourceFactory.createProperty(NS + "kind")).getString()).as(view.name())
                                .isEqualTo(view.kind());
                    } finally { graph.close(); }
                }
                assertThat(read(scope.dataset, SnapshotProjector.View.LINKS).contains(null, ResourceFactory.createProperty(NS + "fieldPath"))).isFalse();
                assertThat(read(scope.dataset, SnapshotProjector.View.CONCEPTS).listSubjectsWithProperty(ResourceFactory.createProperty(NS + "ordinal")).toList()).hasSize(4);
                var liveRevisionDelete = DocumentManifest.newBuilder().setAddress(ADDRESS)
                        .setRevision(2).setTombstone(true)
                        .setCommittedAt(Timestamp.newBuilder().setSeconds(1)).build();
                assertThatThrownBy(() -> projector.delete(liveRevisionDelete))
                        .hasMessageContaining("Conflicting");
                assertThatThrownBy(() -> projector.delete(liveRevisionDelete.toBuilder().setRevision(1).build()))
                        .hasMessageContaining("Stale");
                assertGraphEquals(scope.dataset, concepts);
                assertThat(projector.replaceLinks(source(2), links, evidence)).isEqualTo(SnapshotProjector.Result.REPLAYED);
                assertThat(projector.replaceScheme(source(2), scheme, evidence, schemeOccurrence, converter))
                        .isEqualTo(SnapshotProjector.Result.REPLAYED);
                // Same-revision replay and conflict stay per view; the other views are not consulted.
                assertThat(projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader()))
                        .isEqualTo(SnapshotProjector.Result.REPLAYED);
                assertThatThrownBy(() -> projector.replaceLinks(source(2), links.toBuilder().addLinks(ResolvedLink.newBuilder()
                        .setFieldPath("cites").setRelation("references").setDynamicTarget(DynamicLinkSelector.newBuilder()
                                .setFilter(DocumentFilter.newBuilder().setTitle("x")))).build(), evidence))
                        .hasMessageContaining("Conflicting");
                assertGraphEquals(scope.dataset, concepts);
                // Revision 3 of the links view retires the revision 2 concepts and scheme views with it.
                assertThat(projector.replaceLinks(source(3), links.toBuilder().setRevision(3).build(), evidence))
                        .isEqualTo(SnapshotProjector.Result.REPLACED);
                assertThat(read(scope.dataset, SnapshotProjector.View.CONCEPTS).isEmpty()).isTrue();
                assertThat(read(scope.dataset, SnapshotProjector.View.SCHEME).isEmpty()).isTrue();
                assertThatThrownBy(() -> projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader()))
                        .hasMessageContaining("Stale");
                // A tombstone removes every view and keeps the guard at its revision.
                var tombstone = DocumentManifest.newBuilder().setAddress(ADDRESS).setRevision(4).setTombstone(true)
                        .setCommittedAt(Timestamp.newBuilder().setSeconds(1)).build();
                assertThat(projector.delete(tombstone)).isEqualTo(SnapshotProjector.Result.REPLACED);
                for (var view : SnapshotProjector.View.values())
                    assertThat(read(scope.dataset, view).isEmpty()).as(view.name()).isTrue();
                scope.dataset.begin(ReadWrite.READ);
                try {
                    assertThat(scope.dataset.getNamedModel(SnapshotProjector.CONTROL_GRAPH).getResource(SnapshotProjector.graphIri(ADDRESS))
                            .getRequiredProperty(ResourceFactory.createProperty(NS + "revision")).getLong()).isEqualTo(4);
                } finally { scope.dataset.end(); }
            } finally { concepts.close(); }
        }
    }

    @Test void missingCorruptOrUnavailableRetainedArtifactCannotMutateTheGraph() throws Exception {
        var fixture = fixture();
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (s, m, e, o) -> {});
            projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader());
            var before = read(scope.dataset);
            try {
                for (var artifact : fixture.artifacts.entrySet()) {
                    var missing = new HashMap<>(fixture.artifacts); missing.remove(artifact.getKey());
                    assertThatThrownBy(() -> projector.replaceConcepts(source(3), fixture.manifest.toBuilder().setRevision(3).build(),
                            fixture.validation, fixture.parts, reader(hash -> Optional.ofNullable(missing.get(hash)))))
                            .isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
                    var corrupt = new HashMap<>(fixture.artifacts); corrupt.put(artifact.getKey(), ByteString.copyFromUtf8("corrupt"));
                    assertThatThrownBy(() -> projector.replaceConcepts(source(3), fixture.manifest.toBuilder().setRevision(3).build(),
                            fixture.validation, fixture.parts, reader(hash -> Optional.ofNullable(corrupt.get(hash)))))
                            .isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
                }
                var outage = new IllegalStateException("artifact store unavailable");
                assertThatThrownBy(() -> projector.replaceConcepts(source(3), fixture.manifest.toBuilder().setRevision(3).build(),
                        fixture.validation, fixture.parts, reader(hash -> { throw outage; }))).isSameAs(outage);
                assertGraphEquals(scope.dataset, before);
            } finally { before.close(); }
        }
    }

    @Test void incompleteBytesWrongOccurrencesAndStaleRevisionsAreRefusedBeforeReplacement() throws Exception {
        var fixture = fixture();
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (s, m, e, o) -> {});
            projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader());
            var before = read(scope.dataset);
            try {
                assertThatThrownBy(() -> projector.replaceConcepts(source(2), fixture.manifest, fixture.validation,
                        List.of(fixture.parts.getFirst()), fixture.reader())).hasMessageContaining("Every retained");
                var corrupted = fixture.parts.getFirst().toBuilder().setData(ByteString.copyFromUtf8("bad")).build();
                assertThatThrownBy(() -> projector.replaceConcepts(source(2), fixture.manifest, fixture.validation,
                        List.of(corrupted, fixture.parts.getLast()), fixture.reader()))
                        .isInstanceOf(DocumentSchemaAdmission.DataLoss.class).hasMessageContaining("manifest identity");
                var record = fixture.validation.getResolvedOccurrences(0);
                var changed = fixture.validation.toBuilder().setResolvedOccurrences(0, record.toBuilder().setPayloadSha256("a".repeat(64))).build();
                assertThatThrownBy(() -> projector.replaceConcepts(source(2), fixture.manifest, changed,
                        fixture.parts, fixture.reader())).isInstanceOf(DocumentSchemaAdmission.DataLoss.class)
                        .hasMessageContaining("Typed occurrences differ");
                var duplicate = fixture.validation.toBuilder().addResolvedOccurrences(record).build();
                assertThatThrownBy(() -> projector.replaceConcepts(source(2), fixture.manifest, duplicate,
                        fixture.parts, fixture.reader())).hasMessageContaining("Duplicate retained occurrence");
                assertThatThrownBy(() -> projector.replaceConcepts(source(1), fixture.manifest.toBuilder().setRevision(1).build(),
                        fixture.validation, fixture.parts, fixture.reader())).hasMessageContaining("Stale snapshot");
                assertGraphEquals(scope.dataset, before);
            } finally { before.close(); }
        }
    }

    @Test void authorizationAndCancellationRefuseBeforeArtifactLookupAndReleaseLeases() throws Exception {
        var fixture = fixture();
        try (var scope = new Scope()) {
            var denied = new SecurityException("not authorized");
            var reads = new AtomicInteger();
            var reader = reader(hash -> { reads.incrementAndGet(); return Optional.ofNullable(fixture.artifacts.get(hash)); });
            assertThatThrownBy(() -> projector(scope.dataset, (s, m, e, o) -> { throw denied; })
                    .replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, reader)).isSameAs(denied);
            assertThat(reads).hasValue(0);
            var live = new AtomicInteger();
            var calls = new AtomicInteger();
            var cancelled = new CancellationException("stop");
            var cancellable = new DocumentRetainedConcepts(hash -> Optional.ofNullable(fixture.artifacts.get(hash)), LIMITS,
                    bytes -> { live.incrementAndGet(); return live::decrementAndGet; },
                    () -> { if (calls.incrementAndGet() > 10) throw cancelled; });
            assertThatThrownBy(() -> projector(scope.dataset, (s, m, e, o) -> {})
                    .replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, cancellable)).isSameAs(cancelled);
            assertThat(live).hasValue(0);
            var graph = read(scope.dataset);
            try { assertThat(graph.isEmpty()).isTrue(); } finally { graph.close(); }
        }
    }

    @Test void denialOfParsedFramePrecedesAllRetainedReads() throws Exception {
        var f = fixture();
        var denied = new SecurityException("PARSED denied");
        var reads = new AtomicInteger();
        var retained = reader(hash -> {
            reads.incrementAndGet();
            return Optional.ofNullable(f.artifacts.get(hash));
        });
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (source, snapshot, evidence, selected) -> {
                if (snapshot instanceof PartData part) {
                    assertThat(evidence.binding().getPart()).isEqualTo(part.getSelector());
                    if (evidence.binding().getPart().equals(PARSED)) {
                        assertThatThrownBy(evidence::core).isInstanceOf(IllegalArgumentException.class);
                        throw denied;
                    }
                }
            });
            assertThatThrownBy(() -> projector.replaceConcepts(source(2), f.manifest, f.validation, f.parts, retained))
                    .isSameAs(denied);
            assertThat(reads).hasValue(0);
        }
    }

    @Test void readerRefusesUnknownNestedBindingBeforeArtifactLookup() throws Exception {
        var f = fixture();
        var validation = f.validation.toBuilder();
        validation.getPartSchemasBuilder(0).getFragmentSchemaBuilder().setUnknownFields(
                com.google.protobuf.UnknownFieldSet.newBuilder().mergeVarintField(900, 1).build());
        var retained = reader(hash -> { throw new AssertionError("unexpected artifact read"); });
        assertThatThrownBy(() -> retained.read(ADDRESS.getDocId(), f.parts.getFirst(), f.manifest.getParts(0),
                validation.build(), Instant.EPOCH)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown fields");
    }

    @Test void oversizedEvidenceStopsBeforePartAuthorizationAndRetainedReads() throws Exception {
        var f = fixture();
        var small = new DocumentSchemaAdmission.Limits(LIMITS.maxFragments(), LIMITS.maxFragmentBytes(),
                LIMITS.maxRoots(), 1, LIMITS.maxBindings(), LIMITS.maxRetainedBytes(), LIMITS.maxDecodedBytes());
        var retained = new DocumentRetainedConcepts(hash -> { throw new AssertionError("unexpected artifact read"); },
                small, bytes -> () -> {}, () -> {});
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (source, snapshot, evidence, selected) -> {
                if (snapshot instanceof PartData) throw new AssertionError("over-budget evidence reached frame processing");
            });
            assertThatThrownBy(() -> projector.replaceConcepts(source(2), f.manifest, f.validation, f.parts, retained))
                    .isInstanceOf(DocumentCandidateAdmission.BudgetExhausted.class);
        }
    }

    @Test void equalTypedAndOpaqueBytesRemainDistinctByPartAndLocator() throws Exception {
        var fixture = fixture();
        var typed = fixture.validation.getResolvedOccurrencesList().stream()
                .filter(o -> o.getOccurrence().getPart().equals(CORE)).findFirst().orElseThrow();
        var validation = fixture.validation.toBuilder().clearResolvedOccurrences()
                .addAllResolvedOccurrences(fixture.validation.getResolvedOccurrencesList().stream()
                        .filter(o -> !o.getOccurrence().getPart().equals(CORE)).toList())
                .setStatus(ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED)
                // The standalone reader consumes an already-authorized opaque record;
                // writer-grant authorization belongs to the caller's retained read.
                .addOpaqueOccurrences(OpaqueOccurrence.newBuilder().setOccurrence(OccurrenceLocator.newBuilder().setPart(CORE)
                        .addSteps(RepositorySchemaOccurrenceStep.newBuilder().setFieldNumber(Document.STRUCTURED_DATA_FIELD_NUMBER)))
                        .setTypeUrl(typed.getSchema().getTypeUrl()).setSha256(typed.getPayloadSha256()).setLength(typed.getPayloadLength()))
                .build();
        var core = fixture.manifest.getParts(0);
        var opaqueCore = core.toBuilder().setOpaque(true).build();
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getFirst(), core,
                validation, Instant.EPOCH)).isInstanceOf(DocumentSchemaAdmission.DataLoss.class)
                .hasMessageContaining("opaque flag");
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getFirst(), opaqueCore,
                fixture.validation, Instant.EPOCH)).isInstanceOf(DocumentSchemaAdmission.DataLoss.class)
                .hasMessageContaining("opaque flag");
        var noOpaque = fixture.validation.toBuilder().setStatus(ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED).build();
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getFirst(), core,
                noOpaque, Instant.EPOCH)).isInstanceOf(DocumentSchemaAdmission.DataLoss.class)
                .hasMessageContaining("status");
        assertThat(fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getFirst(), opaqueCore,
                validation, Instant.EPOCH)).isEmpty();
        assertThat(fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getLast(), fixture.manifest.getParts(1),
                validation, Instant.EPOCH)).hasSize(2);
        var changed = validation.toBuilder().setOpaqueOccurrences(0, validation.getOpaqueOccurrences(0).toBuilder()
                .setSha256("c".repeat(64))).build();
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getFirst(), opaqueCore,
                changed, Instant.EPOCH)).isInstanceOf(DocumentSchemaAdmission.DataLoss.class).hasMessageContaining("Opaque occurrences differ");
    }

    @Test void graphKeepsContentEvidenceAndNeverWriteAuthority() throws Exception {
        var fixture = fixture();
        var schema = fixture.validation.getPartSchemas(0).getFragmentSchema();
        var granted = fixture.validation.toBuilder().setWriterGrant(grant("grant-a", 1, schema)).build();
        var regranted = fixture.validation.toBuilder().setWriterGrant(grant("grant-b", 7, schema)).build();
        var stepManifest = fixture.manifest.toBuilder();
        stepManifest.getPartsBuilder(0).setOwner(SaveOwner.newBuilder().setStep(WriteProvenance.newBuilder()
                .setModuleId("private-module").setNodeId("private-node").setGraphId("private-graph").setGraphVersion(7)));
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (s, m, e, o) -> {});
            assertThat(projector.replaceConcepts(source(2), stepManifest.build(), granted, fixture.parts, fixture.reader()))
                    .isEqualTo(SnapshotProjector.Result.REPLACED);
            var graph = read(scope.dataset);
            try {
                assertThat(graph.listObjectsOfProperty(ResourceFactory.createProperty(NS + "manifestProto")).toList())
                        .isEmpty();
                assertThat(graph.listObjectsOfProperty(ResourceFactory.createProperty(NS + "candidateSha256")).toList())
                        .extracting(node -> node.asLiteral().getString()).containsExactly(granted.getCandidateSha256());
                assertThat(graph.listStatements(null, ResourceFactory.createProperty(NS + "validationProto"), (String) null)
                        .toList()).isEmpty();
                assertThat(graph.listObjectsOfProperty(ResourceFactory.createProperty(NS + "validationStatus")).toList())
                        .extracting(node -> node.asLiteral().getString()).containsExactly("VALIDATION_STATUS_TYPED_VALID");
                assertThat(graph.listObjectsOfProperty(ResourceFactory.createProperty(NS + "resolvedOccurrenceProto")).toList())
                        .hasSize(granted.getResolvedOccurrencesCount());
                assertThat(projector.replaceConcepts(source(2), fixture.manifest, granted, fixture.parts, fixture.reader()))
                        .as("intake and step ownership of identical content produce the same graph")
                        .isEqualTo(SnapshotProjector.Result.REPLAYED);
                assertThat(projector.replaceConcepts(source(2), fixture.manifest, regranted, fixture.parts, fixture.reader()))
                        .isEqualTo(SnapshotProjector.Result.REPLAYED);
                assertGraphEquals(scope.dataset, graph);
            } finally { graph.close(); }
        }
    }

    @Test void opaqueEvidenceIsLocatorTypeDigestAndLengthOnly() {
        var locator = OccurrenceLocator.newBuilder().setPart(CORE)
                .addSteps(RepositorySchemaOccurrenceStep.newBuilder().setFieldNumber(Document.STRUCTURED_DATA_FIELD_NUMBER)).build();
        var opaque = OpaqueOccurrence.newBuilder().setOccurrence(locator).setTypeUrl("type.example/example.Tagged")
                .setSha256("d".repeat(64)).setLength(12).setWriterGrant(grant("grant-a", 1));
        var validation = RevisionValidation.newBuilder().setStatus(ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED)
                .addOpaqueOccurrences(opaque).setWriterGrant(grant("grant-a", 1)).build();
        var regranted = validation.toBuilder().setOpaqueOccurrences(0, opaque.setWriterGrant(grant("grant-b", 7)))
                .setWriterGrant(grant("grant-b", 7)).build();
        var first = ModelFactory.createDefaultModel();
        var second = ModelFactory.createDefaultModel();
        try {
            var iri = SnapshotProjector.sourceIri(source(2));
            SnapshotProjector.validationEvidence(first, first.createResource(iri), validation);
            SnapshotProjector.validationEvidence(second, second.createResource(iri), regranted);
            assertThat(first.isIsomorphicWith(second)).isTrue();
            assertThat(first.listStatements().toList()).extracting(s -> s.getPredicate().getLocalName())
                    .containsExactlyInAnyOrder("validationStatus", "opaqueOccurrence", "occurrenceLocatorProto",
                            "typeUrl", "payloadSha256", "payloadLength");
            assertThat(first.listObjectsOfProperty(ResourceFactory.createProperty(NS + "payloadSha256")).toList())
                    .extracting(node -> node.asLiteral().getString()).containsExactly("d".repeat(64));
            var duplicate = validation.toBuilder().addOpaqueOccurrences(opaque).build();
            var third = ModelFactory.createDefaultModel();
            try {
                assertThatThrownBy(() -> SnapshotProjector.validationEvidence(third, third.createResource(iri), duplicate))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate opaque occurrence");
            } finally { third.close(); }
        } finally { first.close(); second.close(); }
    }

    @Test void hostReservationAndRetainedBudgetFailuresLeaveTheGraphUnchanged() throws Exception {
        var fixture = fixture();
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (s, m, e, o) -> {});
            projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader());
            var before = read(scope.dataset);
            try {
                var refusal = new IllegalStateException("read reservation unavailable", new IllegalStateException("pool exhausted"));
                var denied = new DocumentRetainedConcepts(hash -> Optional.ofNullable(fixture.artifacts.get(hash)), LIMITS,
                        bytes -> { throw refusal; }, () -> {});
                assertThatThrownBy(() -> projector.replaceConcepts(source(3), fixture.manifest.toBuilder().setRevision(3).build(),
                        fixture.validation, fixture.parts, denied)).isSameAs(refusal).hasRootCauseMessage("pool exhausted");
                var small = new DocumentSchemaAdmission.Limits(LIMITS.maxFragments(), LIMITS.maxFragmentBytes(),
                        LIMITS.maxRoots(), LIMITS.maxEvidenceBytes(), LIMITS.maxBindings(), 1, LIMITS.maxDecodedBytes());
                var bounded = new DocumentRetainedConcepts(hash -> Optional.ofNullable(fixture.artifacts.get(hash)), small,
                        bytes -> () -> {}, () -> {});
                assertThatThrownBy(() -> projector.replaceConcepts(source(3), fixture.manifest.toBuilder().setRevision(3).build(),
                        fixture.validation, fixture.parts, bounded)).isInstanceOf(DocumentCandidateAdmission.BudgetExhausted.class);
                var tinyFragment = new DocumentSchemaAdmission.Limits(LIMITS.maxFragments(), 1,
                        LIMITS.maxRoots(), LIMITS.maxEvidenceBytes(), LIMITS.maxBindings(), LIMITS.maxRetainedBytes(), LIMITS.maxDecodedBytes());
                var noRead = new DocumentRetainedConcepts(hash -> { throw new AssertionError("must reject before artifact read"); },
                        tinyFragment, bytes -> () -> {}, () -> {});
                assertThatThrownBy(() -> projector.replaceConcepts(source(3), fixture.manifest.toBuilder().setRevision(3).build(),
                        fixture.validation, fixture.parts, noRead)).isInstanceOf(DocumentCandidateAdmission.BudgetExhausted.class)
                        .hasMessageContaining("fragment exceeds");
                assertGraphEquals(scope.dataset, before);
            } finally { before.close(); }
        }
    }

    @Test void retainedReaderFailsFastOnInvalidInputsInterruptsUnknownFieldsStatusAndPreservesLeaseErrors() throws Exception {
        var fixture = fixture();
        var corePart = fixture.parts.getFirst();
        var coreEntry = fixture.manifest.getParts(0);

        // Blank docId and null arguments must fail before touching the artifact reader.
        var failOnRead = reader(hash -> { throw new AssertionError("must reject before artifact read"); });
        assertThatThrownBy(() -> failOnRead.read(" ", corePart, coreEntry, fixture.validation, Instant.EPOCH))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> failOnRead.read(null, corePart, coreEntry, fixture.validation, Instant.EPOCH))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> failOnRead.read(ADDRESS.getDocId(), null, coreEntry, fixture.validation, Instant.EPOCH))
                .isInstanceOf(NullPointerException.class);

        // Unknown fields on PartData, PartManifestEntry, or RevisionValidation are refused.
        var unknown = com.google.protobuf.UnknownFieldSet.newBuilder().addField(2000,
                com.google.protobuf.UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build();
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(),
                corePart.toBuilder().setUnknownFields(unknown).build(), coreEntry, fixture.validation, Instant.EPOCH))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unknown fields");
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(),
                corePart, coreEntry.toBuilder().setUnknownFields(unknown).build(), fixture.validation, Instant.EPOCH))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unknown fields");
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(),
                corePart, coreEntry, fixture.validation.toBuilder().setUnknownFields(unknown).build(), Instant.EPOCH))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unknown fields");

        // Invalid validation status or typed-valid carrying opaque occurrences must fail fast.
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), corePart, coreEntry,
                fixture.validation.toBuilder().setStatus(ValidationStatus.VALIDATION_STATUS_NOT_APPLICABLE).build(),
                Instant.EPOCH)).isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), corePart, coreEntry,
                fixture.validation.toBuilder().setStatus(ValidationStatus.VALIDATION_STATUS_UNSPECIFIED).build(),
                Instant.EPOCH)).isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
        var typed = fixture.validation.getResolvedOccurrences(0);
        var typedWithOpaque = fixture.validation.toBuilder()
                .addOpaqueOccurrences(OpaqueOccurrence.newBuilder()
                        .setOccurrence(OccurrenceLocator.newBuilder().setPart(CORE)
                                .addSteps(RepositorySchemaOccurrenceStep.newBuilder()
                                        .setFieldNumber(Document.STRUCTURED_DATA_FIELD_NUMBER)))
                        .setTypeUrl(typed.getSchema().getTypeUrl()).setSha256(typed.getPayloadSha256())
                        .setLength(typed.getPayloadLength())).build();
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), corePart, coreEntry, typedWithOpaque, Instant.EPOCH))
                .isInstanceOf(DocumentSchemaAdmission.DataLoss.class);

        // Reader returning null must fail with an explicit contextual NPE.
        assertThatThrownBy(() -> reader(hash -> null).read(ADDRESS.getDocId(), corePart, coreEntry,
                fixture.validation, Instant.EPOCH))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("retained artifact reader");

        // Thread interruption must be honored before reading artifacts.
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> failOnRead.read(ADDRESS.getDocId(), corePart, coreEntry,
                    fixture.validation, Instant.EPOCH)).isInstanceOf(CancellationException.class);
        } finally {
            Thread.interrupted();
        }

        // Lease close failure must not swallow a primary DataLoss exception. The first artifact
        // asked for is served (and leased); every later one is missing, so exactly one lease is
        // open when the DataLoss is raised, whatever order the reader asks in.
        var served = new AtomicReference<String>();
        var leaseCloseFailure = new IllegalStateException("lease close failed");
        var throwingLeaseReader = new DocumentRetainedConcepts(
                hash -> served.compareAndSet(null, hash) || hash.equals(served.get())
                        ? Optional.ofNullable(fixture.artifacts.get(hash)) : Optional.empty(),
                LIMITS, bytes -> () -> { throw leaseCloseFailure; }, () -> {});
        assertThatThrownBy(() -> throwingLeaseReader.read(ADDRESS.getDocId(), corePart, coreEntry,
                fixture.validation, Instant.EPOCH))
                .isInstanceOf(DocumentSchemaAdmission.DataLoss.class)
                .satisfies(failure -> {
                    assertThat(served.get()).isNotNull();
                    assertThat(failure.getSuppressed()).isNotEmpty();
                    assertThat(failure.getSuppressed()).allSatisfy(suppressed -> assertThat(suppressed).isSameAs(leaseCloseFailure));
                });
    }

    @Test void corruptPayloadAndInvalidConceptRefFailFastEvenWithMatchingManifestDigests() throws Exception {
        var fixture = fixture();
        // Corrupt protobuf wire bytes whose manifest entry size and SHA-256 match the corrupt bytes.
        var corruptBytes = ByteString.copyFrom(new byte[]{(byte) 0xFF, (byte) 0xFF, 0x01});
        var corruptData = PartData.newBuilder().setSelector(CORE).setData(corruptBytes).setLast(true).build();
        var corruptEntry = fixture.manifest.getParts(0).toBuilder()
                .setSizeBytes(corruptBytes.size())
                .setSha256(MessageFingerprints.sha256Hex(corruptBytes.toByteArray()))
                .build();
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), corruptData, corruptEntry,
                fixture.validation, Instant.EPOCH))
                .isInstanceOf(DocumentSchemaAdmission.DataLoss.class)
                .hasCauseInstanceOf(DocumentCandidateAdmission.ContentRefused.class);

        // Invalid ConceptRef (blank concept_id) inside PARSED whose manifest digest matches.
        var file = Descriptors.FileDescriptor.buildFrom(FileDescriptorProto.newBuilder().setName("tagged_bad.proto")
                .setPackage("example").setSyntax("proto3")
                .addDependency(ConceptsProto.getDescriptor().getName()).addDependency(ValidateProto.getDescriptor().getName())
                .addMessageType(DescriptorProto.newBuilder().setName("Tagged").addField(FieldDescriptorProto.newBuilder()
                        .setName("tags").setNumber(1).setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".ai.protomolt.proto.types.v1.ConceptRef").setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setOptions(FieldOptions.newBuilder().setExtension(ValidateProto.field,
                                FieldRules.newBuilder().addConceptSchemes("subject").build())))).build(),
                new Descriptors.FileDescriptor[]{ConceptsProto.getDescriptor(), ValidateProto.getDescriptor()});
        var type = file.findMessageTypeByName("Tagged");
        var badRef = ConceptRef.newBuilder().setSchemeId("subject").setConceptId("").build();
        var badMessage = DynamicMessage.newBuilder(type).addRepeatedField(type.findFieldByName("tags"), badRef).build();
        var anyUrl = fixture.validation.getResolvedOccurrencesList().stream()
                .filter(o -> o.getOccurrence().getPart().equals(PARSED))
                .findFirst().orElseThrow().getSchema().getTypeUrl();
        var badAny = Any.newBuilder().setTypeUrl(anyUrl).setValue(badMessage.toByteString()).build();
        var badParsed = Document.newBuilder().setDocId(ADDRESS.getDocId()).putParserResults("tagger", ParserResult.newBuilder()
                .setParserName("tagger").setParserVersion("1").setStatus(ParseStatus.PARSE_STATUS_OK)
                .setDocument(ParserDocument.newBuilder().setShape(badAny)).build()).build();
        var badParsedBytes = badParsed.toByteString();
        var badParsedData = PartData.newBuilder().setSelector(PARSED).setData(badParsedBytes).setLast(true).build();
        var badParsedEntry = fixture.manifest.getParts(1).toBuilder()
                .setSizeBytes(badParsedBytes.size())
                .setSha256(MessageFingerprints.sha256Hex(badParsedBytes.toByteArray()))
                .build();
        var updatedValidation = fixture.validation.toBuilder();
        for (int i = 0; i < updatedValidation.getResolvedOccurrencesCount(); i++) {
            var occ = updatedValidation.getResolvedOccurrences(i);
            if (occ.getOccurrence().getPart().equals(PARSED)) {
                updatedValidation.setResolvedOccurrences(i, occ.toBuilder()
                        .setPayloadSha256(MessageFingerprints.sha256Hex(badAny.getValue().toByteArray()))
                        .setPayloadLength(badAny.getValue().size()));
            }
        }
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), badParsedData, badParsedEntry,
                updatedValidation.build(), Instant.EPOCH))
                .isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
    }

    @Test void projectorRefusesOrphanedParsedRecordsAndNonContentValidationStatus() throws Exception {
        var fixture = fixture();
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (s, m, e, o) -> {});
            projector.replaceConcepts(source(2), fixture.manifest, fixture.validation, fixture.parts, fixture.reader());
            var before = read(scope.dataset);
            try {
                // Manifest marks PARSED empty while validation still carries PARSED bindings/occurrences.
                var parsedEmptyManifest = fixture.manifest.toBuilder()
                        .setRevision(3)
                        .setParts(1, fixture.manifest.getParts(1).toBuilder().setState(PartState.PART_STATE_EMPTY))
                        .build();
                assertThatThrownBy(() -> projector.replaceConcepts(source(3), parsedEmptyManifest, fixture.validation,
                        List.of(fixture.parts.getFirst()), fixture.reader()))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("PARSED");

                // Validation with NOT_APPLICABLE status (tombstone validation) on a live manifest must be refused.
                var tombstoneValidation = RevisionValidation.newBuilder()
                        .setStatus(ValidationStatus.VALIDATION_STATUS_NOT_APPLICABLE).build();
                assertThatThrownBy(() -> projector.replaceConcepts(source(3),
                        fixture.manifest.toBuilder().setRevision(3).build(), tombstoneValidation,
                        fixture.parts, fixture.reader()))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("validation status");

                assertGraphEquals(scope.dataset, before);
            } finally { before.close(); }
        }
    }

    private record Fixture(DocumentManifest manifest, RevisionValidation validation, List<PartData> parts,
                           Map<String, ByteString> artifacts) {
        DocumentRetainedConcepts reader() { return RetainedConceptProjectionTest.reader(hash -> Optional.ofNullable(artifacts.get(hash))); }
    }

    @Test void replayTrustsCrossPartAndTimeRulesOnlyForTheAdmittedCandidate() throws Exception {
        var base = Document.getDescriptor().getFile();
        var schema = base.toProto().toBuilder();
        var document = schema.getMessageTypeBuilderList().stream()
                .filter(type -> type.getName().equals("Document")).findFirst().orElseThrow();
        var rules = document.getOptions().getExtension(ValidateProto.message).toBuilder()
                .addCel(CelRule.newBuilder().setId("both.parts").setMessage("both parts required")
                        .setExpression("has(this.structured_data) && size(this.parser_results) > 0"))
                .addCel(CelRule.newBuilder().setId("early").setMessage("too late")
                        .setExpression("now < timestamp('1970-01-01T00:00:10Z')"));
        document.getOptionsBuilder().setExtension(ValidateProto.message, rules.build());
        var type = Descriptors.FileDescriptor.buildFrom(schema.build(),
                base.getDependencies().toArray(Descriptors.FileDescriptor[]::new))
                .findMessageTypeByName("Document");
        var f = fixture(BuiltinDocumentSchema.definition(type));
        var later = f.manifest.toBuilder().setCommittedAt(Timestamp.newBuilder().setSeconds(20)).build();
        try (var scope = new Scope()) {
            var projector = projector(scope.dataset, (s, m, e, o) -> {});
            assertThat(projector.replaceConcepts(source(2), later, f.validation, f.parts, f.reader()))
                    .isEqualTo(SnapshotProjector.Result.REPLACED);
            var unbound = f.validation.toBuilder().removePartSchemas(1).build();
            assertThatThrownBy(() -> f.reader().verdict(later.getPartsList(), unbound))
                    .isInstanceOf(DocumentSchemaAdmission.DataLoss.class).hasMessageContaining("schema binding");
            var changed = f.validation.toBuilder().setCandidateSha256("0".repeat(64)).build();
            assertThatThrownBy(() -> projector.replaceConcepts(source(2), later, changed, f.parts, f.reader()))
                    .isInstanceOf(DocumentSchemaAdmission.DataLoss.class).hasMessageContaining("candidate digest");
            var tampered = f.parts.getFirst().toBuilder().setData(f.parts.getLast().getData()).build();
            assertThatThrownBy(() -> projector.replaceConcepts(source(2), later, f.validation,
                    List.of(tampered, f.parts.getLast()), f.reader()))
                    .isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
            var unrecognized = f.validation.toBuilder().setValidatorProfile("other").build();
            assertThatThrownBy(() -> projector.replaceConcepts(source(2), later, unrecognized, f.parts, f.reader()))
                    .isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
            var missing = f.validation.toBuilder().clearResolvedOccurrences().build();
            assertThatThrownBy(() -> projector.replaceConcepts(source(2), later, missing, f.parts, f.reader()))
                    .isInstanceOf(DocumentSchemaAdmission.DataLoss.class);
            assertThat(projector.replaceConcepts(source(2), later, f.validation, f.parts, f.reader()))
                    .isEqualTo(SnapshotProjector.Result.REPLAYED);
        }
    }

    private static Fixture fixture() throws Exception {
        return fixture(BuiltinDocumentSchema.definition());
    }

    private static Fixture fixture(DocumentSchemaAdmission.Definition container) throws Exception {
        var file = Descriptors.FileDescriptor.buildFrom(FileDescriptorProto.newBuilder().setName("tagged.proto")
                .setPackage("example").setSyntax("proto3")
                .addDependency(ConceptsProto.getDescriptor().getName()).addDependency(ValidateProto.getDescriptor().getName())
                .addMessageType(DescriptorProto.newBuilder().setName("Tagged").addField(FieldDescriptorProto.newBuilder()
                        .setName("tags").setNumber(1).setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".ai.protomolt.proto.types.v1.ConceptRef").setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setOptions(FieldOptions.newBuilder().setExtension(ValidateProto.field,
                                FieldRules.newBuilder().addConceptSchemes("subject").build())))).build(),
                new Descriptors.FileDescriptor[]{ConceptsProto.getDescriptor(), ValidateProto.getDescriptor()});
        var type = file.findMessageTypeByName("Tagged");
        var ref = ConceptRef.newBuilder().setSchemeId("subject").setConceptId("physics").build();
        var message = DynamicMessage.newBuilder(type).addRepeatedField(type.findFieldByName("tags"), ref)
                .addRepeatedField(type.findFieldByName("tags"), ref).build();
        var definition = definition(type);
        var any = Any.newBuilder().setTypeUrl(definition.metadata().getTypeUrl()).setValue(message.toByteString()).build();
        var core = Document.newBuilder().setDocId(ADDRESS.getDocId()).setOwnership(OwnershipContext.newBuilder()
                .setAccountId(ADDRESS.getAccountId()).setDatasourceId("ds").setSecurity(DocumentSecurity.getDefaultInstance()))
                .setStructuredData(any).build();
        var parsed = Document.newBuilder().setDocId(ADDRESS.getDocId()).putParserResults("tagger", ParserResult.newBuilder()
                .setParserName("tagger").setParserVersion("1").setStatus(ParseStatus.PARSE_STATUS_OK)
                .setDocument(ParserDocument.newBuilder().setShape(any)).build()).build();
        var fragments = List.of(new DocumentCandidateAdmission.Fragment(ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE, core.toByteString()),
                new DocumentCandidateAdmission.Fragment(ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_PARSED, parsed.toByteString()));
        var validator = DocumentSchemaAdmission.contentValidator(scheme -> Optional.of(
                new ConceptSchemeCatalog.Mounted("subject", "retained-v1", Set.of("physics"))));
        if (container != BuiltinDocumentSchema.definition()) {
            try (var late = DocumentCandidateAdmission.check(new DocumentCandidateAdmission.Request(
                    ADDRESS.getDocId(), fragments, container), selection -> definition, LIMITS,
                    bytes -> () -> {}, Instant.ofEpochSecond(20), () -> {}, validator)) {
                assertThat(late).isInstanceOf(DocumentCandidateAdmission.Rejected.class);
            }
        }
        try (var result = DocumentCandidateAdmission.check(new DocumentCandidateAdmission.Request(ADDRESS.getDocId(), fragments,
                container), selection -> definition, LIMITS, bytes -> () -> {}, Instant.EPOCH, () -> {}, validator)) {
            assertThat(result).isInstanceOf(DocumentCandidateAdmission.Accepted.class);
            var accepted = (DocumentCandidateAdmission.Accepted) result;
            assertThat(accepted.concepts()).hasSize(2);
            assertThat(accepted.partConcepts()).hasSize(4);
            var validation = RevisionValidation.newBuilder().setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                    .setValidatorProfile(DocumentCandidateAdmission.PROFILE);
            var manifest = DocumentManifest.newBuilder().setAddress(ADDRESS).setRevision(2).setCommittedAt(Timestamp.getDefaultInstance());
            var frames = new ArrayList<PartData>();
            for (int i = 0; i < fragments.size(); i++) {
                var selector = i == 0 ? CORE : PARSED;
                var bytes = fragments.get(i).bytes();
                validation.addPartSchemas(PartSchemaBinding.newBuilder().setPart(selector).setFragmentSchema(accepted.container()));
                manifest.addParts(PartManifestEntry.newBuilder().setSelector(selector).setState(PartState.PART_STATE_PRESENT)
                        .setContentIncluded(true).setSizeBytes(bytes.size()).setSha256(MessageFingerprints.sha256Hex(bytes.toByteArray()))
                        .setWrittenInRevision(1).setOwner(SaveOwner.newBuilder().setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds"))));
                frames.add(PartData.newBuilder().setSelector(selector).setData(bytes).setLast(true).build());
            }
            for (var occurrence : accepted.occurrences()) {
                var selector = occurrence.part() == ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE ? CORE : PARSED;
                validation.addResolvedOccurrences(ResolvedOccurrence.newBuilder().setOccurrence(OccurrenceLocator.newBuilder()
                                .setPart(selector).addAllSteps(occurrence.steps())).setSchema(occurrence.schema())
                        .setPayloadSha256(occurrence.payloadSha256()).setPayloadLength(occurrence.payloadLength()));
            }
            validation.setCandidateSha256(DocumentRetainedDefinitions.candidateDigest(manifest.getPartsList(), () -> {}));
            return new Fixture(manifest.build(), validation.build(), List.copyOf(frames), accepted.artifacts());
        }
    }

    private static DocumentSchemaAdmission.Definition definition(Descriptors.Descriptor type) {
        var closure = DescriptorFingerprints.closure(type);
        var bytes = closure.toByteString();
        var metadata = RepositorySchemaAsset.newBuilder().setTypeUrl("type.test/" + type.getFullName())
                .setSchema(PublicationSchemaCondition.newBuilder().setTypeName(type.getFullName())
                        .setDescriptorFingerprint(DescriptorFingerprints.fingerprint(closure)))
                .setArtifactSha256(MessageFingerprints.sha256Hex(bytes.toByteArray()))
                .setCompilation(SchemaCompilationProvenance.newBuilder()
                        .setOrigin(SchemaCompilationOrigin.SCHEMA_COMPILATION_ORIGIN_IMPORTED_DESCRIPTOR)
                        .setEvidence(SchemaCompilerEvidence.SCHEMA_COMPILER_EVIDENCE_UNKNOWN).setUnknownCompilerReason("test")
                        .setAdmissionRuntime(SchemaToolIdentity.newBuilder().setName("test-runtime").setVersion("1"))).build();
        return new DocumentSchemaAdmission.Definition(metadata, bytes, Optional.empty());
    }

    private static WriterGrantEvidence grant(String id, long generation) {
        return grant(id, generation, RepositorySchemaAssetReference.getDefaultInstance());
    }
    private static WriterGrantEvidence grant(
            String id, long generation, RepositorySchemaAssetReference schema) {
        var snapshot = ByteString.copyFromUtf8("snapshot of " + id);
        return WriterGrantEvidence.newBuilder().setWriterGrantId(id)
                .setWriterGrantSha256(MessageFingerprints.sha256Hex(snapshot.toByteArray())).setGrantSnapshot(snapshot)
                .setSnapshotSchema(schema)
                .setCredentialGeneration(generation).build();
    }
    private static DocumentRetainedConcepts reader(DocumentRetainedDefinitions.Reader artifacts) {
        return new DocumentRetainedConcepts(artifacts, LIMITS, bytes -> () -> {}, () -> {});
    }
    private static SourceRevision source(long revision) { return SourceRevision.newBuilder().setAddress(ADDRESS).setRevision(revision).build(); }
    private static SnapshotProjector projector(Dataset dataset, SnapshotProjector.Authorization authorization) {
        return new SnapshotProjector(dataset, "concept-v1", Map.of(), authorization);
    }
    private static Model read(Dataset dataset, SnapshotProjector.View view) {
        dataset.begin(ReadWrite.READ);
        try { return ModelFactory.createDefaultModel().add(dataset.getNamedModel(SnapshotProjector.graphIri(ADDRESS, view))); }
        finally { dataset.end(); }
    }
    private static Model read(Dataset dataset) { return read(dataset, SnapshotProjector.View.CONCEPTS); }
    private static void assertGraphEquals(Dataset dataset, Model expected) {
        var actual = read(dataset);
        try { assertThat(actual.isIsomorphicWith(expected)).isTrue(); }
        finally { actual.close(); }
    }
    private static class Scope implements AutoCloseable {
        final Dataset dataset = DatasetFactory.createTxnMem();
        @Override public void close() { dataset.close(); }
    }
}
