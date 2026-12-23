package ai.protomolt.proto.search.index.spi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import ai.protomolt.proto.repo.semantic.v1.DerivedText;
import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.Segment;
import ai.protomolt.proto.repo.semantic.v1.Segmentation;
import ai.protomolt.proto.repo.semantic.v1.SegmentationKind;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.semantic.v1.TextSource;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class ChunkEvidencesTest {

    private static final String MULTI_SCRIPT =
            "Cafe\u0301 \u4E2D\u6587 \uD83E\uDDEA \uD83D\uDC68\u200D\uD83D\uDC69\u200D\uD83D\uDC67\u200D\uD83D\uDC66 end";
    private static final String SHA_A = "a".repeat(64);
    private static final String SHA_B = "b".repeat(64);

    @Test
    void sliceSpanHandlesUtf8Utf16AndCodePointsAcrossEmojiCombiningMarksAndCjk() {
        String target = "\uD83E\uDDEA \uD83D\uDC68\u200D\uD83D\uDC69\u200D\uD83D\uDC67\u200D\uD83D\uDC66";
        int utf16Start = MULTI_SCRIPT.indexOf(target);
        int utf16End = utf16Start + target.length();

        int utf8Start = MULTI_SCRIPT.substring(0, utf16Start)
                .getBytes(StandardCharsets.UTF_8).length;
        int utf8End = utf8Start + target.getBytes(StandardCharsets.UTF_8).length;

        int cpStart = MULTI_SCRIPT.codePointCount(0, utf16Start);
        int cpEnd = cpStart + target.codePointCount(0, target.length());

        assertThat(ChunkEvidences.sliceSpan(
                MULTI_SCRIPT, OffsetUnit.OFFSET_UNIT_UTF8_BYTE, utf8Start, utf8End))
                .isEqualTo(target);
        assertThat(ChunkEvidences.sliceSpan(
                MULTI_SCRIPT, OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT, utf16Start, utf16End))
                .isEqualTo(target);
        assertThat(ChunkEvidences.sliceSpan(
                MULTI_SCRIPT, OffsetUnit.OFFSET_UNIT_CODE_POINT, cpStart, cpEnd))
                .isEqualTo(target);

        // Combining mark "e\u0301": base 'e' is 1 code point, accent U+0301 is 2 bytes in UTF-8.
        assertThat(ChunkEvidences.sliceSpan(
                MULTI_SCRIPT, OffsetUnit.OFFSET_UNIT_CODE_POINT, 3, 5))
                .isEqualTo("e\u0301");
        assertThat(ChunkEvidences.sliceSpan(
                MULTI_SCRIPT, OffsetUnit.OFFSET_UNIT_UTF8_BYTE, 3, 6))
                .isEqualTo("e\u0301");
    }

    @Test
    void sliceSpanRefusesMisalignedUtf8ContinuationBytesAndSplitSurrogates() {
        String emoji = "\uD83E\uDDEA"; // 4 UTF-8 bytes, 2 UTF-16 code units, 1 code point
        for (int midByte : List.of(1, 2, 3)) {
            assertThatThrownBy(() -> ChunkEvidences.sliceSpan(
                    emoji, OffsetUnit.OFFSET_UNIT_UTF8_BYTE, 0, midByte))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("multi-byte UTF-8");
            assertThatThrownBy(() -> ChunkEvidences.sliceSpan(
                    emoji, OffsetUnit.OFFSET_UNIT_UTF8_BYTE, midByte, 4))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("multi-byte UTF-8");
        }
        assertThatThrownBy(() -> ChunkEvidences.sliceSpan(
                emoji, OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT, 0, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("UTF-16 surrogate pair");
        assertThatThrownBy(() -> ChunkEvidences.sliceSpan(
                emoji, OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT, 1, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("UTF-16 surrogate pair");
        assertThatThrownBy(() -> ChunkEvidences.sliceSpan(
                emoji, OffsetUnit.OFFSET_UNIT_CODE_POINT, 0, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds code-point length");
        assertThatThrownBy(() -> ChunkEvidences.sliceSpan(
                emoji, OffsetUnit.OFFSET_UNIT_UNSPECIFIED, 0, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unsupported offset unit");
    }

    @Test
    void fromSegmentCarriesDerivedTextAndRepositoryProvenanceAndRejectsMismatchedBindings()
            throws Exception {
        String normalized = "Header: \uD83E\uDDEA verified span.";
        byte[] utf8 = normalized.getBytes(StandardCharsets.UTF_8);
        SourceTextBinding binding = SourceTextBinding.newBuilder()
                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                .setUtf8Length(utf8.length)
                .build();
        String expected = "\uD83E\uDDEA verified";
        int startBytes = "Header: ".getBytes(StandardCharsets.UTF_8).length;
        int endBytes = startBytes + expected.getBytes(StandardCharsets.UTF_8).length;

        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId("seg-norm")
                .setContentDigest(SHA_A)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setDerived(DerivedText.newBuilder()
                                .setDerivationId("norm-v1")
                                .setText(normalized))
                        .setBinding(binding))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("turboembed")
                        .setProducerVersion("2.1.0")
                        .setConfigId("cfg-utf8"))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0")
                        .setOrdinal(0)
                        .setText(expected)
                        .setStart(startBytes)
                        .setEnd(endBytes))
                .build();
        Document doc = Document.newBuilder()
                .setDocId("doc-42")
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setSourceUri("https://example.test/doc-42")
                        .addSegmentations(segmentation))
                .build();
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct-1")
                .setGraphId("intake:acct-1")
                .setGraphAddressId("ds-1")
                .setDocId("doc-42")
                .build();
        ChunkProvenance provenance = ChunkProvenance.repository(address, 7L, SHA_B);
        IndexMapping mapping = new IndexMapping(Document.getDescriptor().getFullName(), List.of());
        var mapper = new ProtoFieldMapperImpl(new DescriptorRegistry());

        ChunkEvidence evidence = ChunkEvidences.fromSegment(
                new ChunkEvidences.SegmentSource(
                        doc, segmentation, segmentation.getSegments(0), mapping, mapper),
                provenance);

        assertThat(evidence.getStartOffset()).isEqualTo(startBytes);
        assertThat(evidence.getEndOffset()).isEqualTo(endBytes);
        assertThat(evidence.getOffsetUnit()).isEqualTo(OffsetUnit.OFFSET_UNIT_UTF8_BYTE);
        assertThat(evidence.getDerivedTextId()).isEqualTo("norm-v1");
        assertThat(evidence.hasSourceFieldPath()).isFalse();
        assertThat(evidence.getSegmentationId()).isEqualTo("seg-norm");
        assertThat(evidence.getSegmentationDigest()).isEqualTo(SHA_A);
        assertThat(evidence.getSourceUri()).isEqualTo("https://example.test/doc-42");
        assertThat(evidence.getRevision()).isEqualTo(7L);
        assertThat(evidence.getSchemaVersion()).isEqualTo(SHA_B);
        assertThat(evidence.getAddress()).isEqualTo(address);
        assertThat(evidence.getLineage().getProducerId()).isEqualTo("turboembed");

        ChunkEvidence roundTripped = ChunkEvidences.checkedForHit(
                ChunkEvidences.decodeBase64(ChunkEvidences.encodeBase64(evidence), "hit-1"),
                "doc-42",
                "doc-42#aaaaaaaaaaaa#0");
        assertThat(roundTripped).isEqualTo(evidence);

        assertThatThrownBy(() -> ChunkEvidences.checkedForHit(
                evidence, "wrong-doc", "wrong-doc#0"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("does not match hit doc_id");

        Segment badSegment = segmentation.getSegments(0).toBuilder()
                .setText("mutated")
                .build();
        assertThatThrownBy(() -> ChunkEvidences.fromSegment(
                new ChunkEvidences.SegmentSource(doc, segmentation, badSegment, mapping, mapper),
                provenance))
                .isInstanceOf(MappingException.class)
                .hasMessageContaining("does not match source span");
    }

    private static ChunkEvidence derivedEvidence(String docId, String text) throws Exception {
        byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
        var segmentation = Segmentation.newBuilder()
                .setSegmentationId("seg-content")
                .setContentDigest(SHA_A)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setDerived(DerivedText.newBuilder().setDerivationId("d-1").setText(text))
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0").setOrdinal(0).setText(text).setStart(0).setEnd(utf8.length))
                .build();
        var doc = Document.newBuilder()
                .setDocId(docId)
                .setSearchMetadata(SearchMetadata.newBuilder().addSegmentations(segmentation))
                .build();
        return evidenceFor(doc, segmentation);
    }

    @Test
    void contentDigestIsTheSha256OfTheChunkTextAcrossDocuments() throws Exception {
        String sha256OfAbc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assertThat(derivedEvidence("doc-a", "abc").getContentDigest()).isEqualTo(sha256OfAbc);
        assertThat(derivedEvidence("doc-b", "abc").getContentDigest()).isEqualTo(sha256OfAbc);
        assertThat(derivedEvidence("doc-a", "abd").getContentDigest()).isNotEqualTo(sha256OfAbc);

        var malformed = derivedEvidence("doc-a", "abc").toBuilder()
                .setContentDigest("A".repeat(64)).build();
        assertThatThrownBy(() -> ChunkEvidences.checked(malformed))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("content_digest");
    }

    @Test
    void provenanceAndCheckedRefuseInvalidRevisionsBlankFieldsAndIncompleteAddresses() {
        assertThatThrownBy(() -> new ChunkProvenance(null, 0L, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("revision must be positive");
        assertThatThrownBy(() -> new ChunkProvenance(null, -3L, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("revision must be positive");
        assertThatThrownBy(() -> new ChunkProvenance(null, null, "  ", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("schemaVersion");
        assertThatThrownBy(() -> new ChunkProvenance(null, null, null, "  "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sourceUri");
        assertThatThrownBy(() -> new ChunkProvenance(
                NodeAddress.newBuilder().setDocId("only-doc").build(), null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("address requires non-blank");
    }

    private static Segmentation fieldSegmentation(String fieldPath, String boundText) {
        byte[] utf8 = boundText.getBytes(StandardCharsets.UTF_8);
        return Segmentation.newBuilder()
                .setSegmentationId("seg-field")
                .setContentDigest(SHA_A)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setFieldPath(fieldPath)
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0")
                        .setOrdinal(0)
                        .setText("")
                        .setStart(0)
                        .setEnd(0))
                .build();
    }

    private static ChunkEvidence evidenceFor(Document doc, Segmentation segmentation)
            throws MappingException {
        IndexMapping mapping = new IndexMapping(Document.getDescriptor().getFullName(), List.of());
        var mapper = new ProtoFieldMapperImpl(new DescriptorRegistry());
        return ChunkEvidences.fromSegment(
                new ChunkEvidences.SegmentSource(
                        doc, segmentation, segmentation.getSegments(0), mapping, mapper),
                null);
    }

    @Test
    void anEmptyStringFieldIsVerifiedAsEmptyTextAndNotSkipped() throws Exception {
        Document emptyBody = Document.newBuilder()
                .setDocId("doc-empty")
                .setSearchMetadata(SearchMetadata.newBuilder().setTitle("t").setBody(""))
                .build();

        ChunkEvidence evidence = evidenceFor(emptyBody, fieldSegmentation("search_metadata.body", ""));
        assertThat(evidence.getSourceFieldPath()).isEqualTo("search_metadata.body");

        assertThatThrownBy(() -> evidenceFor(
                emptyBody, fieldSegmentation("search_metadata.body", "text that is no longer there")))
                .isInstanceOf(MappingException.class)
                .hasMessageContaining("failed source verification");
    }

    @Test
    void aFieldPathToANonStringValueIsRefused() {
        Document doc = Document.newBuilder()
                .setDocId("doc-ts")
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setCreationDate(com.google.protobuf.Timestamp.newBuilder().setSeconds(1L)))
                .build();

        assertThatThrownBy(() -> evidenceFor(doc, fieldSegmentation("search_metadata.creation_date", "")))
                .isInstanceOf(MappingException.class)
                .hasMessageContaining("not a single string field");
    }

    @Test
    void aFieldThatIsNotSetOnTheIndexedDocumentClaimsNoFieldBinding() throws Exception {
        Document noMetadata = Document.newBuilder().setDocId("doc-bare").build();
        Document noBody = Document.newBuilder()
                .setDocId("doc-no-body")
                .setSearchMetadata(SearchMetadata.newBuilder().setTitle("t"))
                .build();

        for (Document doc : List.of(noMetadata, noBody)) {
            ChunkEvidence evidence = evidenceFor(
                    doc, fieldSegmentation("search_metadata.body", "unchecked"));

            assertThat(evidence.hasSourceFieldPath()).as(doc.getDocId()).isFalse();
            assertThat(evidence.getSourceField()).as(doc.getDocId()).isEmpty();
            assertThat(evidence.getSourceTextBinding().getUtf8Length()).isEqualTo(9L);
        }
    }

    @Test
    void sourceKeyIsolatesRepositoryAddressesUnaddressedDocsAndReservesFieldName() {
        assertThat(ChunkEvidences.isReservedField(ChunkEvidences.SOURCE_KEY_FIELD)).isTrue();
        IndexMapping colliding = new IndexMapping(Document.getDescriptor().getFullName(), List.of(
                new IndexMapping.IndexedField("doc_id", ChunkEvidences.SOURCE_KEY_FIELD,
                        ResolvedFieldHint.of(IndexFieldKind.KEYWORD))));
        assertThatThrownBy(() -> ChunkEvidences.requireUnreserved(colliding))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ChunkEvidences.SOURCE_KEY_FIELD);

        NodeAddress addrA = NodeAddress.newBuilder()
                .setAccountId("acct").setGraphId("g1")
                .setGraphAddressId("src-a").setDocId("shared-doc")
                .build();
        NodeAddress addrB = addrA.toBuilder().setGraphAddressId("src-b").build();

        String keyA = ChunkEvidences.sourceKey(addrA, "shared-doc");
        String keyB = ChunkEvidences.sourceKey(addrB, "shared-doc");
        String keyUnaddressed = ChunkEvidences.sourceKey((NodeAddress) null, "shared-doc");

        assertThat(keyA).hasSize(64)
                .isEqualTo(ChunkEvidences.sourceKey(
                        ChunkProvenance.repository(addrA, 3L, SHA_A), "shared-doc"))
                .isNotEqualTo(keyB)
                .isNotEqualTo(keyUnaddressed);
        assertThat(keyUnaddressed)
                .isEqualTo(ChunkEvidences.sourceKey(NodeAddress.getDefaultInstance(), "shared-doc"))
                .isEqualTo(ChunkEvidences.sourceKey(ChunkProvenance.NONE, "shared-doc"));

        assertThatThrownBy(() -> ChunkEvidences.sourceKey(addrA, "different-doc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not match");
        assertThatThrownBy(() -> ChunkEvidences.sourceKey((NodeAddress) null, " "))
                .isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void requireChunkIdentityAcceptsMatchingValuesAndNamesTheDisagreeingField() {
        String sourceKey = ChunkEvidences.sourceKey((NodeAddress) null, "doc-1");

        ChunkEvidences.requireChunkIdentity("key-0", "doc-1", "doc-1", sourceKey, sourceKey);

        assertThatThrownBy(() -> ChunkEvidences.requireChunkIdentity(
                "key-0", "doc-1", "doc-2", sourceKey, sourceKey))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("key-0")
                .hasMessageContaining(ChunkEvidences.DOC_ID_FIELD)
                .hasMessageContaining("doc-2");
        assertThatThrownBy(() -> ChunkEvidences.requireChunkIdentity(
                "key-0", "doc-1", "doc-1", sourceKey, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ChunkEvidences.SOURCE_KEY_FIELD)
                .hasMessageContaining("null");
        assertThatThrownBy(() -> ChunkEvidences.requireChunkIdentity(
                "key-0", "doc-1", "doc-1", sourceKey, 42))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ChunkEvidences.SOURCE_KEY_FIELD);
    }
}
