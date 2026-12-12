package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import ai.protomolt.proto.search.index.lucene.ProtoLuceneMapper;
import ai.protomolt.proto.search.index.ndjson.ProtoNdjsonWriter;
import ai.protomolt.proto.search.index.opensearch.OpenSearchDocumentMapper;
import ai.protomolt.proto.search.index.solr.SolrDocumentMapper;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Value;
import org.apache.lucene.document.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexShapeProjectionAndEnginesTest {

    private static Descriptor articleType;
    private static Descriptor chapterType;
    private static Descriptor facetsEntryType;
    private static Descriptor scoresEntryType;

    @BeforeAll
    static void setUpArticleSchema() throws Exception {
        DescriptorProto facetsEntry = DescriptorProto.newBuilder()
                .setName("FacetsEntry")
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

        DescriptorProto scoresEntry = DescriptorProto.newBuilder()
                .setName("ScoresEntry")
                .setOptions(MessageOptions.newBuilder().setMapEntry(true).build())
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("key")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_INT32))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("value")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_INT64))
                .build();

        DescriptorProto chapter = DescriptorProto.newBuilder()
                .setName("Chapter")
                .addNestedType(facetsEntry)
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("slug")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("body")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING)
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("internal").build())
                                .build()))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("facets")
                        .setNumber(3)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.carve.v1.Chapter.FacetsEntry"))
                .build();

        DescriptorProto article = DescriptorProto.newBuilder()
                .setName("Article")
                .addNestedType(scoresEntry)
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("article_id")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("author")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("keywords")
                        .setNumber(3)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("chapters")
                        .setNumber(4)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.carve.v1.Chapter"))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("scores")
                        .setNumber(5)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.carve.v1.Article.ScoresEntry"))
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/carve/v1/article.proto")
                        .setSyntax("proto3")
                        .setPackage("test.carve.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addMessageType(chapter)
                        .addMessageType(article)
                        .build(),
                new FileDescriptor[]{MetadataProto.getDescriptor()});

        articleType = file.findMessageTypeByName("Article");
        chapterType = file.findMessageTypeByName("Chapter");
        facetsEntryType = chapterType.findNestedTypeByName("FacetsEntry");
        scoresEntryType = articleType.findNestedTypeByName("ScoresEntry");
    }

    @Test
    void projectsChainedRepeatedAndMapCarvingWithDeterministicIdsAndMapsAcrossAllEngines()
            throws Exception {
        IndexShape shape = IndexShape.newBuilder()
                .setShapeId("chapter-facets")
                .setTargetIndex("article-facets")
                .setSourceType(articleType.getFullName())
                .setParentId(IndexValueSource.newBuilder().setFieldPath("article_id"))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("ch")
                        .setPath("chapters")
                        .setKind(IndexSplitKind.INDEX_SPLIT_KIND_REPEATED)
                        .setSubId(IndexValueSource.newBuilder().setFieldPath("ch.slug")))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("fc")
                        .setPath("ch.facets")
                        .setKind(IndexSplitKind.INDEX_SPLIT_KIND_MAP))
                .setFilterCel("fc_key != 'draft'")
                .addFields(IndexShapeField.newBuilder()
                        .setName("author")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("author"))
                        .setHint(FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_KEYWORD)
                                .setStored(true)))
                .addFields(IndexShapeField.newBuilder()
                        .setName("chapter_body")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("ch.body"))
                        .setHint(FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_TEXT)
                                .setStored(true)))
                .addFields(IndexShapeField.newBuilder()
                        .setName("facet_key")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("fc_key"))
                        .setHint(FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_KEYWORD)
                                .setStored(true)))
                .addFields(IndexShapeField.newBuilder()
                        .setName("facet_display")
                        .setValue(IndexValueSource.newBuilder()
                                .setCel("fc_key + ':' + fc_value + '#' + string(ch_index)"))
                        .setHint(FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_TEXT)
                                .setStored(true)))
                .addFields(IndexShapeField.newBuilder()
                        .setName("keywords")
                        .setRepeated(true)
                        .setValue(IndexValueSource.newBuilder().setFieldPath("keywords"))
                        .setHint(FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_KEYWORD)
                                .setStored(true)))
                .addFields(IndexShapeField.newBuilder()
                        .setName("record_kind")
                        .setValue(IndexValueSource.newBuilder()
                                .setLiteral(Value.newBuilder().setStringValue("carved-facet").build()))
                        .setHint(FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_KEYWORD)
                                .setStored(true)))
                .setMetadataPolicy(IndexMetadataPolicy.newBuilder()
                        .setSensitivityMode(IndexSensitivityMode.INDEX_SENSITIVITY_MODE_INHERIT))
                .build();

        CompiledIndexShape compiled = IndexShapeCompiler.compile(shape, articleType);

        // Intentionally insert map keys out of lexical order ('zeta', 'draft', 'alpha') to verify
        // canonical deterministic sorting and filter_cel pruning.
        DynamicMessage ch1 = DynamicMessage.newBuilder(chapterType)
                .setField(chapterType.findFieldByName("slug"), "intro")
                .setField(chapterType.findFieldByName("body"), "Opening chapter text")
                .addRepeatedField(chapterType.findFieldByName("facets"), facet("zeta", "last"))
                .addRepeatedField(chapterType.findFieldByName("facets"), facet("draft", "ignored"))
                .addRepeatedField(chapterType.findFieldByName("facets"), facet("alpha", "first"))
                .build();
        DynamicMessage ch2 = DynamicMessage.newBuilder(chapterType)
                .setField(chapterType.findFieldByName("slug"), "outro")
                .setField(chapterType.findFieldByName("body"), "Closing chapter text")
                .addRepeatedField(chapterType.findFieldByName("facets"), facet("beta", "second"))
                .build();
        DynamicMessage article = DynamicMessage.newBuilder(articleType)
                .setField(articleType.findFieldByName("article_id"), "art-42")
                .setField(articleType.findFieldByName("author"), "Ada")
                .addRepeatedField(articleType.findFieldByName("keywords"), "grpc")
                .addRepeatedField(articleType.findFieldByName("keywords"), "search")
                .addRepeatedField(articleType.findFieldByName("chapters"), ch1)
                .addRepeatedField(articleType.findFieldByName("chapters"), ch2)
                .build();

        List<ProjectedIndexRecord> records = compiled.project(article);
        assertThat(records).extracting(ProjectedIndexRecord::recordId).containsExactly(
                "art-42#chapter-facets#intro#alpha",
                "art-42#chapter-facets#intro#zeta",
                "art-42#chapter-facets#outro#beta");
        assertThat(records).allMatch(r ->
                r.parentDocId().equals("art-42")
                        && r.shapeId().equals("chapter-facets")
                        && r.targetIndex().equals("article-facets"));

        ProjectedIndexRecord first = records.getFirst();
        ProtoFieldMapperImpl fieldMapper = new ProtoFieldMapperImpl(new DescriptorRegistry());

        // 1. Lucene mapper
        Document luceneDoc = new ProtoLuceneMapper(fieldMapper)
                .map(first.message(), compiled.indexMapping());
        assertThat(luceneDoc.get(CompiledIndexShape.RECORD_ID_FIELD))
                .isEqualTo("art-42#chapter-facets#intro#alpha");
        assertThat(luceneDoc.get(CompiledIndexShape.PARENT_DOC_ID_FIELD)).isEqualTo("art-42");
        assertThat(luceneDoc.get("facet_display")).isEqualTo("alpha:first#0");
        assertThat(luceneDoc.getValues("keywords")).containsExactly("grpc", "search");

        // 2. OpenSearch mapper
        Map<String, Object> osDoc = new OpenSearchDocumentMapper(fieldMapper)
                .map(first.message(), compiled.indexMapping());
        assertThat(osDoc)
                .containsEntry("_doc_id", "art-42#chapter-facets#intro#alpha")
                .containsEntry("_parent_doc_id", "art-42")
                .containsEntry("author", "Ada")
                .containsEntry("record_kind", "carved-facet");

        // 3. Solr mapper
        Map<String, Object> solrDoc = new SolrDocumentMapper(fieldMapper)
                .map(first.message(), compiled.indexMapping());
        assertThat(solrDoc)
                .containsEntry("_doc_id", "art-42#chapter-facets#intro#alpha")
                .containsEntry("facet_key", "alpha");

        // 4. NDJSON bulk writer
        String ndjson = new ProtoNdjsonWriter().toJsonLine(first.message());
        assertThat(ndjson).contains("art-42#chapter-facets#intro#alpha");
    }

    @Test
    void carvesIntegerKeyedMapInNumericOrderAndEnforcesEmptySplitAndDuplicateIdPolicies() {
        IndexShape scoreShape = IndexShape.newBuilder()
                .setShapeId("score-map")
                .setTargetIndex("scores")
                .setSourceType(articleType.getFullName())
                .setParentId(IndexValueSource.newBuilder().setFieldPath("article_id"))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("sc")
                        .setPath("scores")
                        .setKind(IndexSplitKind.INDEX_SPLIT_KIND_MAP)
                        .setOnEmpty(IndexEmptySplitBehavior.INDEX_EMPTY_SPLIT_BEHAVIOR_REJECT))
                .addFields(IndexShapeField.newBuilder()
                        .setName("bucket")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("sc_key")))
                .addFields(IndexShapeField.newBuilder()
                        .setName("points")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("sc_value")))
                .build();
        CompiledIndexShape compiled = IndexShapeCompiler.compile(scoreShape, articleType);

        DynamicMessage withScores = DynamicMessage.newBuilder(articleType)
                .setField(articleType.findFieldByName("article_id"), "art-7")
                .addRepeatedField(articleType.findFieldByName("scores"), score(10, 100L))
                .addRepeatedField(articleType.findFieldByName("scores"), score(-2, 5L))
                .addRepeatedField(articleType.findFieldByName("scores"), score(3, 30L))
                .build();
        assertThat(compiled.project(withScores))
                .extracting(ProjectedIndexRecord::recordId)
                .containsExactly("art-7#score-map#-2", "art-7#score-map#3", "art-7#score-map#10");

        DynamicMessage emptyScores = DynamicMessage.newBuilder(articleType)
                .setField(articleType.findFieldByName("article_id"), "art-empty")
                .build();
        assertThatThrownBy(() -> compiled.project(emptyScores))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("is empty");

        // Duplicate custom sub_id fails closed rather than silently overwriting a sibling record.
        IndexShape dupSubIdShape = IndexShape.newBuilder()
                .setShapeId("dup-sub")
                .setTargetIndex("chapters")
                .setSourceType(articleType.getFullName())
                .setParentId(IndexValueSource.newBuilder().setFieldPath("article_id"))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("kw")
                        .setPath("keywords")
                        .setSubId(IndexValueSource.newBuilder().setFieldPath("kw")))
                .addFields(IndexShapeField.newBuilder()
                        .setName("kw")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("kw")))
                .build();
        CompiledIndexShape dupCompiled = IndexShapeCompiler.compile(dupSubIdShape, articleType);
        DynamicMessage dupKeywords = DynamicMessage.newBuilder(articleType)
                .setField(articleType.findFieldByName("article_id"), "art-dup")
                .addRepeatedField(articleType.findFieldByName("keywords"), "same")
                .addRepeatedField(articleType.findFieldByName("keywords"), "same")
                .build();
        assertThatThrownBy(() -> dupCompiled.project(dupKeywords))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("Duplicate derived child document ID");
    }

    @Test
    void parentIdAndSubKeyRejectTheRecordIdSeparator() {
        IndexShape shape = IndexShape.newBuilder()
                .setShapeId("kw-shape")
                .setTargetIndex("keywords")
                .setSourceType(articleType.getFullName())
                .setParentId(IndexValueSource.newBuilder().setFieldPath("article_id"))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("kw")
                        .setPath("keywords")
                        .setSubId(IndexValueSource.newBuilder().setFieldPath("kw")))
                .addFields(IndexShapeField.newBuilder()
                        .setName("kw")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("kw")))
                .build();
        CompiledIndexShape compiled = IndexShapeCompiler.compile(shape, articleType);

        DynamicMessage hashedParent = DynamicMessage.newBuilder(articleType)
                .setField(articleType.findFieldByName("article_id"), "art#1")
                .addRepeatedField(articleType.findFieldByName("keywords"), "alpha")
                .build();
        assertThatThrownBy(() -> compiled.project(hashedParent))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("must not contain '#'");

        DynamicMessage hashedKey = DynamicMessage.newBuilder(articleType)
                .setField(articleType.findFieldByName("article_id"), "art-1")
                .addRepeatedField(articleType.findFieldByName("keywords"), "al#pha")
                .build();
        assertThatThrownBy(() -> compiled.project(hashedKey))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("must not contain '#'");

        IndexShape mapShape = IndexShape.newBuilder()
                .setShapeId("facet-shape")
                .setTargetIndex("facets")
                .setSourceType(articleType.getFullName())
                .setParentId(IndexValueSource.newBuilder().setFieldPath("article_id"))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("ch")
                        .setPath("chapters")
                        .setSubId(IndexValueSource.newBuilder().setFieldPath("ch.slug")))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("fc")
                        .setPath("ch.facets")
                        .setKind(IndexSplitKind.INDEX_SPLIT_KIND_MAP))
                .addFields(IndexShapeField.newBuilder()
                        .setName("facet_key")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("fc_key")))
                .build();
        CompiledIndexShape mapCompiled = IndexShapeCompiler.compile(mapShape, articleType);
        DynamicMessage hashedFacet = DynamicMessage.newBuilder(articleType)
                .setField(articleType.findFieldByName("article_id"), "art-1")
                .addRepeatedField(articleType.findFieldByName("chapters"),
                        DynamicMessage.newBuilder(chapterType)
                                .setField(chapterType.findFieldByName("slug"), "intro")
                                .addRepeatedField(chapterType.findFieldByName("facets"),
                                        facet("a#b", "value"))
                                .build())
                .build();
        assertThatThrownBy(() -> mapCompiled.project(hashedFacet))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("must not contain '#'");
    }

    private static DynamicMessage facet(String key, String value) {
        return DynamicMessage.newBuilder(facetsEntryType)
                .setField(facetsEntryType.findFieldByName("key"), key)
                .setField(facetsEntryType.findFieldByName("value"), value)
                .build();
    }

    private static DynamicMessage score(int key, long value) {
        return DynamicMessage.newBuilder(scoresEntryType)
                .setField(scoresEntryType.findFieldByName("key"), key)
                .setField(scoresEntryType.findFieldByName("value"), value)
                .build();
    }
}
