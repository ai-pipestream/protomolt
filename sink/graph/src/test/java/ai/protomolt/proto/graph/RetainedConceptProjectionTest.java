package ai.protomolt.proto.graph;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.repo.admission.*;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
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
import ai.protomolt.proto.validate.FieldRules;
import ai.protomolt.proto.validate.ValidateProto;
import ai.protomolt.proto.validate.spi.ConceptSchemeCatalog;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.*;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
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
        assertThat(fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getFirst(), fixture.manifest.getParts(0),
                validation, Instant.EPOCH)).isEmpty();
        assertThat(fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getLast(), fixture.manifest.getParts(1),
                validation, Instant.EPOCH)).hasSize(2);
        var changed = validation.toBuilder().setOpaqueOccurrences(0, validation.getOpaqueOccurrences(0).toBuilder()
                .setSha256("c".repeat(64))).build();
        assertThatThrownBy(() -> fixture.reader().read(ADDRESS.getDocId(), fixture.parts.getFirst(), fixture.manifest.getParts(0),
                changed, Instant.EPOCH)).isInstanceOf(DocumentSchemaAdmission.DataLoss.class).hasMessageContaining("Opaque occurrences differ");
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

    private record Fixture(DocumentManifest manifest, RevisionValidation validation, List<PartData> parts,
                           Map<String, ByteString> artifacts) {
        DocumentRetainedConcepts reader() { return RetainedConceptProjectionTest.reader(hash -> Optional.ofNullable(artifacts.get(hash))); }
    }

    private static Fixture fixture() throws Exception {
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
        try (var result = DocumentCandidateAdmission.check(new DocumentCandidateAdmission.Request(ADDRESS.getDocId(), fragments,
                BuiltinDocumentSchema.definition()), selection -> definition, LIMITS, bytes -> () -> {}, Instant.EPOCH, () -> {}, validator)) {
            assertThat(result).isInstanceOf(DocumentCandidateAdmission.Accepted.class);
            var accepted = (DocumentCandidateAdmission.Accepted) result;
            assertThat(accepted.concepts()).hasSize(2);
            assertThat(accepted.partConcepts()).hasSize(4);
            var validation = RevisionValidation.newBuilder().setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                    .setCandidateSha256("b".repeat(64)).setValidatorProfile(DocumentCandidateAdmission.PROFILE);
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

    private static DocumentRetainedConcepts reader(DocumentRetainedDefinitions.Reader artifacts) {
        return new DocumentRetainedConcepts(artifacts, LIMITS, bytes -> () -> {}, () -> {});
    }
    private static SourceRevision source(long revision) { return SourceRevision.newBuilder().setAddress(ADDRESS).setRevision(revision).build(); }
    private static SnapshotProjector projector(Dataset dataset, SnapshotProjector.Authorization authorization) {
        return new SnapshotProjector(dataset, "concept-v1", Map.of(), authorization);
    }
    private static Model read(Dataset dataset) {
        dataset.begin(ReadWrite.READ);
        try { return ModelFactory.createDefaultModel().add(dataset.getNamedModel(SnapshotProjector.graphIri(ADDRESS))); }
        finally { dataset.end(); }
    }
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
