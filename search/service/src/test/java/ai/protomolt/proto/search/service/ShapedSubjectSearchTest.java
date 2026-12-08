package ai.protomolt.proto.search.service;

import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.search.chunk.SentencePackedChunker;
import ai.protomolt.proto.search.embedding.VectorizationPolicy;
import ai.protomolt.proto.search.index.hints.ChunkingPolicy;
import ai.protomolt.proto.search.index.hints.ChunkingSpec;
import ai.protomolt.proto.search.index.hints.EmbeddingSpec;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import ai.protomolt.proto.search.index.hints.VectorSimilarity;
import ai.protomolt.proto.search.index.shape.CompiledIndexShape;
import ai.protomolt.proto.search.index.shape.IndexMetadataPolicy;
import ai.protomolt.proto.search.index.shape.IndexSensitivityMode;
import ai.protomolt.proto.search.index.shape.IndexShape;
import ai.protomolt.proto.search.index.shape.IndexShapeCompiler;
import ai.protomolt.proto.search.index.shape.IndexShapeField;
import ai.protomolt.proto.search.index.shape.IndexSplitKind;
import ai.protomolt.proto.search.index.shape.IndexSplitRule;
import ai.protomolt.proto.search.index.shape.IndexValueSource;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchLane;
import ai.protomolt.proto.search.v1.SearchRequest;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShapedSubjectSearchTest {

    private static Descriptor knowledgeBaseType;
    private static Descriptor entriesEntryType;

    @TempDir
    Path workDir;

    @BeforeAll
    static void setUpSchema() throws Exception {
        DescriptorProto entriesEntry = DescriptorProto.newBuilder()
                .setName("EntriesEntry")
                .setOptions(MessageOptions.newBuilder().setMapEntry(true).build())
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("key")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("value")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .build();

        DescriptorProto kb = DescriptorProto.newBuilder()
                .setName("KnowledgeBase")
                .addNestedType(entriesEntry)
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("kb_id")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("confidential_note")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING)
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("entries")
                        .setNumber(3)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.search.shaped.v1.KnowledgeBase.EntriesEntry"))
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/search/shaped/v1/kb.proto")
                        .setSyntax("proto3")
                        .setPackage("test.search.shaped.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addMessageType(kb)
                        .build(),
                new FileDescriptor[]{MetadataProto.getDescriptor()});
        knowledgeBaseType = file.findMessageTypeByName("KnowledgeBase");
        entriesEntryType = knowledgeBaseType.findNestedTypeByName("EntriesEntry");
    }

    @Test
    void indexesQueriesReconcilesAndDeletesMapCarvedRecordsAcrossLexicalAndVectorLanes() {
        CompiledIndexShape shape = IndexShapeCompiler.compile(
                IndexShape.newBuilder()
                        .setShapeId("kb-entries")
                        .setTargetIndex("kb")
                        .setSourceType(knowledgeBaseType.getFullName())
                        .setParentId(IndexValueSource.newBuilder().setFieldPath("kb_id"))
                        .addSplits(IndexSplitRule.newBuilder()
                                .setBinding("entry")
                                .setPath("entries")
                                .setKind(IndexSplitKind.INDEX_SPLIT_KIND_MAP))
                        .addFields(IndexShapeField.newBuilder()
                                .setName("topic")
                                .setValue(IndexValueSource.newBuilder().setFieldPath("entry_key"))
                                .setHint(FieldIndexHint.newBuilder()
                                        .setType(IndexFieldType.INDEX_FIELD_TYPE_KEYWORD)
                                        .setStored(true)))
                        .addFields(IndexShapeField.newBuilder()
                                .setName("passage")
                                .setValue(IndexValueSource.newBuilder().setFieldPath("entry_value"))
                                .setHint(FieldIndexHint.newBuilder()
                                        .setType(IndexFieldType.INDEX_FIELD_TYPE_TEXT)
                                        .setStored(true)
                                        .setChunkingPolicy(chunkingHintProto())))
                        .build(),
                knowledgeBaseType);

        ServedMapping served = ShapedSubjectIndexer.servedMapping(shape);
        try (LuceneSearchStore store = new LuceneSearchStore(workDir, Map.of("kb", served))) {
            DynamicMessage v1 = kbMessage("kb-1", Map.of(
                    "routing", "Envoy proxies gRPC streams across mesh clusters.",
                    "storage", "Lucene commits immutable segment files atomically."));
            List<LuceneSearchStore.IndexResult> landed = ShapedSubjectIndexer.index(store, shape, v1);
            assertThat(landed).extracting(LuceneSearchStore.IndexResult::docId)
                    .containsExactly("kb-1#kb-entries#routing", "kb-1#kb-entries#storage");
            assertThat(store.indexedDocIds("kb"))
                    .containsExactlyInAnyOrder("kb-1#kb-entries#routing", "kb-1#kb-entries#storage");

            List<SearchHit> lexicalHits = store.search("kb", SearchRequest.newBuilder()
                    .setMappingSubject("kb")
                    .setQuery("immutable segment")
                    .setK(5)
                    .setLane(SearchLane.SEARCH_LANE_LEXICAL)
                    .build());
            assertThat(lexicalHits).extracting(SearchHit::getDocId)
                    .containsExactly("kb-1#kb-entries#storage");
            assertThat(lexicalHits.getFirst().getStoredMap().get("_parent_doc_id").getStringValue())
                    .isEqualTo("kb-1");

            List<SearchHit> vectorHits = store.search("kb", SearchRequest.newBuilder()
                    .setMappingSubject("kb")
                    .setQuery("Envoy proxies gRPC streams across mesh clusters.")
                    .setK(5)
                    .setLane(SearchLane.SEARCH_LANE_VECTOR)
                    .build());
            assertThat(vectorHits.getFirst().getDocId()).isEqualTo("kb-1#kb-entries#routing");

            // Re-index kb-1 with 'storage' removed and 'security' added: stale 'storage' child is pruned.
            DynamicMessage v2 = kbMessage("kb-1", Map.of(
                    "routing", "Envoy proxies gRPC streams across mesh clusters.",
                    "security", "Mutual TLS authenticates peer certificates."));
            ShapedSubjectIndexer.index(store, shape, v2);
            assertThat(store.indexedDocIds("kb")).containsExactlyInAnyOrder(
                    "kb-1#kb-entries#routing",
                    "kb-1#kb-entries#security");

            // deleteParent removes all carved records for kb-1 and leaves nothing behind.
            assertThat(ShapedSubjectIndexer.deleteParent(store, shape, "kb-1")).isEqualTo(2);
            assertThat(store.indexedDocIds("kb")).isEmpty();
        }
    }

    @Test
    void vectorizationPolicyRefusesMountWhenCarvedChunkLanePropagatesSensitiveCeiling() {
        CompiledIndexShape sensitiveShape = IndexShapeCompiler.compile(
                IndexShape.newBuilder()
                        .setShapeId("kb-sensitive")
                        .setTargetIndex("kb-pii")
                        .setSourceType(knowledgeBaseType.getFullName())
                        .setParentId(IndexValueSource.newBuilder().setFieldPath("kb_id"))
                        .addSplits(IndexSplitRule.newBuilder()
                                .setBinding("entry")
                                .setPath("entries")
                                .setKind(IndexSplitKind.INDEX_SPLIT_KIND_MAP))
                        .addFields(IndexShapeField.newBuilder()
                                .setName("blended_passage")
                                .setValue(IndexValueSource.newBuilder()
                                        .setCel("entry_value + ' ' + source.confidential_note"))
                                .setHint(FieldIndexHint.newBuilder()
                                        .setType(IndexFieldType.INDEX_FIELD_TYPE_TEXT)
                                        .setStored(true)
                                        .setChunkingPolicy(chunkingHintProto())))
                        .setMetadataPolicy(IndexMetadataPolicy.newBuilder()
                                .setSensitivityMode(IndexSensitivityMode.INDEX_SENSITIVITY_MODE_INHERIT))
                        .build(),
                knowledgeBaseType);

        ServedMapping served = ShapedSubjectIndexer.servedMapping(sensitiveShape);
        assertThatThrownBy(() -> new LuceneSearchStore(
                workDir.resolve("refused"),
                Map.of("kb-pii", served),
                null,
                false,
                VectorizationPolicy.unclassifiedOnly()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("blended_passage")
                .hasMessageContaining("pii");
    }

    private static ChunkingPolicy chunkingHintProto() {
        return ChunkingPolicy.newBuilder()
                .setChunking(ChunkingSpec.newBuilder()
                        .setStrategy(SentencePackedChunker.STRATEGY)
                        .setStrategyVersion(SentencePackedChunker.STRATEGY_VERSION)
                        .setTargetTokens(12)
                        .setOverlapTokens(0)
                        .setMinTokens(2)
                        .setMaxTokens(30)
                        .setBoundary(SentencePackedChunker.BOUNDARY))
                .setEmbedding(EmbeddingSpec.newBuilder()
                        .setModel(SearchTestProvider.PROVIDER_ID)
                        .setDims(SearchTestProvider.DIMENSION)
                        .setSimilarity(VectorSimilarity.VECTOR_SIMILARITY_COSINE)
                        .setNormalize(true))
                .setStoreChunkText(true)
                .build();
    }

    private static DynamicMessage kbMessage(String id, Map<String, String> entries) {
        DynamicMessage.Builder b = DynamicMessage.newBuilder(knowledgeBaseType)
                .setField(knowledgeBaseType.findFieldByName("kb_id"), id);
        for (Map.Entry<String, String> e : entries.entrySet()) {
            b.addRepeatedField(
                    knowledgeBaseType.findFieldByName("entries"),
                    DynamicMessage.newBuilder(entriesEntryType)
                            .setField(entriesEntryType.findFieldByName("key"), e.getKey())
                            .setField(entriesEntryType.findFieldByName("value"), e.getValue())
                            .build());
        }
        return b.build();
    }
}
