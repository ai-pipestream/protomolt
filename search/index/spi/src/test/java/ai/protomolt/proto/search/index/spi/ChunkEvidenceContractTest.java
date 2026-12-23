package ai.protomolt.proto.search.index.spi;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import java.util.List;
import org.junit.jupiter.api.Test;

class ChunkEvidenceContractTest {
    private static final ProtoValidator VALIDATOR = ProtoValidator.create();
    private static final ProtoValidator PROTOVALIDATE_VALIDATOR = ProtoValidator.forMessageType(
            ChunkEvidence.getDescriptor(), List.of(new ProtovalidateRuleSource()));
    private static final NodeAddress ADDRESS = NodeAddress.newBuilder()
            .setDocId("document")
            .setAccountId("account")
            .setGraphId("graph")
            .setGraphAddressId("coordinate")
            .build();

    @Test
    void storageKeysIsolateEveryAddressCoordinateAndUnaddressedDocuments() {
        var key = ChunkEvidences.storageKey(ADDRESS, "chunk");
        assertThat(key).hasSize(64).isEqualTo(ChunkEvidences.storageKey(ADDRESS, "chunk"));
        for (var other : List.of(NodeAddress.getDefaultInstance(),
                ADDRESS.toBuilder().setDocId("other").build(),
                ADDRESS.toBuilder().setAccountId("other").build(),
                ADDRESS.toBuilder().setGraphId("other").build(),
                ADDRESS.toBuilder().setGraphAddressId("other").build())) {
            assertThat(ChunkEvidences.storageKey(other, "chunk")).isNotEqualTo(key);
        }
    }

    @Test
    void provenanceMayBeAbsentOrIdentifyAVersionedSource() {
        var unversioned = ChunkEvidence.newBuilder()
                .setSourceField("body")
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSourceTextBinding(SourceTextBinding.newBuilder()
                        .setResolvedTextSha256("a".repeat(64)).setUtf8Length(23))
                .setEndOffset(23)
                .setLineage(Lineage.newBuilder()
                        .setProducerId("chunker").setProducerVersion("1").setConfigId("b".repeat(64)))
                .build();
        assertThat(VALIDATOR.validate(unversioned).violations()).isEmpty();
        var evidence = unversioned.toBuilder()
                .setAddress(ADDRESS)
                .setRevision(1)
                .setSourceUri("urn:example:document")
                .setSchemaVersion("version-1")
                .setSegmentationId("segmentation")
                .setSegmentationDigest("ab".repeat(32))
                .setDerivedTextId("derivation")
                .build();
        assertThat(VALIDATOR.validate(evidence).violations()).isEmpty();
    }

    @Test
    void explicitEmptyAndWhitespaceProvenanceFieldsAreInvalid() {
        for (var blank : List.of("", " \t")) {
            var evidence = ChunkEvidence.newBuilder()
                    .setSourceUri(blank)
                    .setSchemaVersion(blank)
                    .setSegmentationId(blank)
                    .setDerivedTextId(blank)
                    .build();
            assertThat(VALIDATOR.validate(evidence).violations())
                    .extracting(ValidationResult.Violation::path)
                    .contains("source_uri", "schema_version", "segmentation_id", "derived_text_id");
        }
    }

    @Test
    void bothValidatorsRequireLowercaseSha256WhenDigestIsPresent() {
        var evidence = ChunkEvidence.newBuilder().setSegmentationId("s");
        for (var validator : List.of(VALIDATOR, PROTOVALIDATE_VALIDATOR)) {
            assertThat(validator.validate(evidence.setSegmentationDigest(
                    "0123456789abcdef".repeat(4)).build()).violations()).isEmpty();
            for (var digest : List.of("", "0".repeat(63), "1".repeat(65), "A".repeat(64),
                    "a".repeat(63) + "g", "a".repeat(63) + "０")) {
                assertThat(validator.validate(evidence.setSegmentationDigest(digest).build()).violations())
                        .as("digest %s", digest)
                        .extracting(ValidationResult.Violation::path)
                        .contains("segmentation_digest");
            }
        }
    }

    @Test
    void bothValidatorsRequireLowercaseSha256WhenContentDigestIsPresent() {
        for (var validator : List.of(VALIDATOR, PROTOVALIDATE_VALIDATOR)) {
            assertThat(validator.validate(ChunkEvidence.newBuilder()
                    .setContentDigest("0123456789abcdef".repeat(4)).build()).violations()).isEmpty();
            for (var digest : List.of("", "0".repeat(63), "1".repeat(65), "A".repeat(64),
                    "a".repeat(63) + "g")) {
                assertThat(validator.validate(ChunkEvidence.newBuilder()
                        .setContentDigest(digest).build()).violations())
                        .as("digest %s", digest)
                        .extracting(ValidationResult.Violation::path)
                        .contains("content_digest");
            }
        }
    }

    @Test
    void invalidPresentRevisionsDigestsAndAddressesAreRejected() {
        for (long revision : List.of(0L, -1L)) {
            assertInvalid(ChunkEvidence.newBuilder().setRevision(revision), "revision");
        }
        for (var digest : List.of("", "0".repeat(63), "g".repeat(64))) {
            assertInvalid(ChunkEvidence.newBuilder().setSegmentationId("s").setSegmentationDigest(digest),
                    "segmentation_digest");
        }
        for (var field : ADDRESS.getDescriptorForType().getFields()) {
            var incomplete = ADDRESS.toBuilder().setField(field, " \t");
            assertInvalid(ChunkEvidence.newBuilder().setAddress(incomplete), "address");
        }
    }

    @Test
    void derivedTextAndDigestRequireRetainedSegmentationAndOneTextOrigin() {
        for (var orphan : List.of(
                ChunkEvidence.newBuilder().setDerivedTextId("derivation").build(),
                ChunkEvidence.newBuilder().setSegmentationDigest("a".repeat(64)).build())) {
            assertThat(VALIDATOR.validate(orphan).violations())
                    .extracting(ValidationResult.Violation::ruleId)
                    .contains("chunk_evidence.segmentation_identity");
        }
        var twoOrigins = ChunkEvidence.newBuilder().setSegmentationId("s")
                .setDerivedTextId("derivation").setSourceFieldPath("body").build();
        assertThat(VALIDATOR.validate(twoOrigins).violations())
                .extracting(ValidationResult.Violation::ruleId)
                .contains("chunk_evidence.text_origin");
    }

    @Test
    void protovalidateEnforcesChunkEvidenceProvenanceAndSegmentationRules() {
        for (var blank : List.of("", " \t")) {
            var evidence = ChunkEvidence.newBuilder()
                    .setSourceFieldPath(blank)
                    .setSourceUri(blank)
                    .setSchemaVersion(blank)
                    .setSegmentationId(blank)
                    .setDerivedTextId(blank)
                    .build();
            assertThat(PROTOVALIDATE_VALIDATOR.validate(evidence).violations())
                    .extracting(ValidationResult.Violation::path)
                    .contains("source_field_path", "source_uri", "schema_version",
                            "segmentation_id", "derived_text_id");
        }
        assertThat(PROTOVALIDATE_VALIDATOR.validate(ChunkEvidence.newBuilder()
                        .setRevision(0).build()).violations())
                .extracting(ValidationResult.Violation::path)
                .contains("revision");
        assertThat(PROTOVALIDATE_VALIDATOR.validate(ChunkEvidence.newBuilder()
                        .setSegmentationId("s").setSegmentationDigest("not-a-digest").build()).violations())
                .extracting(ValidationResult.Violation::path)
                .contains("segmentation_digest");
        assertThat(PROTOVALIDATE_VALIDATOR.validate(ChunkEvidence.newBuilder()
                        .setAddress(NodeAddress.newBuilder().setDocId("document")).build()).violations())
                .extracting(ValidationResult.Violation::path)
                .contains("address");
        assertThat(PROTOVALIDATE_VALIDATOR.validate(ChunkEvidence.newBuilder()
                        .setDerivedTextId("derivation").build()).violations())
                .extracting(ValidationResult.Violation::ruleId)
                .contains("chunk_evidence.segmentation_identity");
        assertThat(PROTOVALIDATE_VALIDATOR.validate(ChunkEvidence.newBuilder()
                        .setSegmentationId("s")
                        .setDerivedTextId("derivation")
                        .setSourceFieldPath("body")
                        .build()).violations())
                .extracting(ValidationResult.Violation::ruleId)
                .contains("chunk_evidence.text_origin");
    }

    private static void assertInvalid(ChunkEvidence.Builder evidence, String path) {
        assertThat(VALIDATOR.validate(evidence.build()).violations())
                .extracting(ValidationResult.Violation::path)
                .contains(path);
    }
}
