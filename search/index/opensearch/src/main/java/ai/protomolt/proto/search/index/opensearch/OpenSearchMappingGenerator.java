package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.MapMode;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.search.index.spi.VectorElementType;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Generates OpenSearch index mappings JSON (as {@code Map<String,Object>}) from an
 * {@link IndexMapping}. Serialize the result with any JSON library and PUT it as the
 * index {@code mappings} body.
 *
 * <p>Per-field output: the mapping {@code type} for each {@link IndexFieldKind} (ranges
 * become {@code *_range} types; a {@link MapMode#JSON} map becomes {@code keyword}, since
 * {@link OpenSearchDocumentMapper} writes such a map as one JSON string), {@code index: false}
 * for unindexed fields other than {@link IndexFieldKind#BINARY} (the binary mapper takes only
 * {@code doc_values} and {@code store}, and fails the mapping put on anything else),
 * {@code doc_values: true} when the hint is sortable or facetable, {@code null_value},
 * {@code analyzer} / {@code search_analyzer}, {@code format} from the date format hint,
 * sub-fields under {@code fields} (queried as {@code field.sub}), and
 * {@code knn_vector} with dimension / {@code data_type} / HNSW method parameters for
 * vectors. Escape-hatch params keyed {@code "opensearch.*"} are merged into the property
 * verbatim; params for other engines are ignored.
 *
 * <p>The hint's {@code stored} flag produces no output. OpenSearch returns field values from
 * {@code _source}, which is on by default, so the per-field {@code store} parameter only adds
 * a second copy. Every hint carries {@code stored} true unless it is {@link IndexFieldKind#SKIP},
 * so deriving {@code store} from it would store the whole document twice. Fields that do need
 * it declare {@code "opensearch.store"} as an engine param.
 *
 * <p>Similarity mapping: COSINE → {@code cosinesimil}, L2 → {@code l2}, and both
 * DOT_PRODUCT and MAX_INNER_PRODUCT → {@code innerproduct} (OpenSearch's single
 * inner-product space).
 */
public final class OpenSearchMappingGenerator {

    /** Mappings body: {@code {"properties": {field: {...}}}}. */
    public Map<String, Object> generate(IndexMapping mapping) {
        Objects.requireNonNull(mapping, "mapping");
        Map<String, Object> properties = new LinkedHashMap<>();
        for (IndexMapping.IndexedField field : mapping.indexable()) {
            if (field.type() == IndexFieldKind.ANY) {
                continue;
            }
            properties.put(field.fieldName(), property(field.hint()));
        }
        Map<String, Object> mappings = new LinkedHashMap<>();
        mappings.put("properties", properties);
        return mappings;
    }

    /**
     * Generates OpenSearch index mappings for a chunk index backed by
     * {@link OpenSearchChunkMapper}: parent non-semantic fields from {@code mapping}
     * plus reserved chunk identity/evidence fields, {@code chunk_text}, and the
     * {@code knn_vector} property.
     *
     * @param mapping parent document mapping (must not claim reserved chunk fields)
     * @param vectorField {@code knn_vector} field name (non-blank)
     * @param vectorDims positive vector dimension
     * @param similarity vector similarity (defaults to {@link VectorSimilarity#COSINE} when null)
     * @return OpenSearch {@code mappings} JSON object map
     */
    public Map<String, Object> generateChunkMappings(
            IndexMapping mapping,
            String vectorField,
            int vectorDims,
            VectorSimilarity similarity) {
        ai.protomolt.proto.search.index.spi.ChunkEvidences.requireUnreserved(mapping);
        Objects.requireNonNull(vectorField, "vectorField");
        if (vectorField.isBlank()) {
            throw new IllegalArgumentException("vectorField must not be blank");
        }
        if (vectorDims <= 0) {
            throw new IllegalArgumentException("vectorDims must be > 0, got " + vectorDims);
        }
        Map<String, Object> generated = generate(OpenSearchChunkMapper.parentOnlyMapping(mapping));
        @SuppressWarnings("unchecked")
        Map<String, Object> properties =
                new LinkedHashMap<>((Map<String, Object>) generated.get("properties"));
        properties.put(ai.protomolt.proto.search.index.spi.ChunkEvidences.DOC_ID_FIELD,
                Map.of("type", "keyword"));
        properties.put(ai.protomolt.proto.search.index.spi.ChunkEvidences.SOURCE_KEY_FIELD,
                Map.of("type", "keyword"));
        properties.put(ai.protomolt.proto.search.index.spi.ChunkEvidences.CHUNK_ID_FIELD,
                Map.of("type", "keyword"));
        properties.put(ai.protomolt.proto.search.index.spi.ChunkEvidences.EVIDENCE_FIELD,
                Map.of("type", "binary", "doc_values", false));
        properties.putIfAbsent(
                ai.protomolt.proto.search.index.spi.ChunkEvidences.CHUNK_TEXT_FIELD,
                Map.of("type", "text"));
        ResolvedFieldHint vectorHint = ResolvedFieldHint.builder(IndexFieldKind.VECTOR)
                .vectorDims(vectorDims)
                .vectorSimilarity(similarity == null ? VectorSimilarity.COSINE : similarity)
                .build();
        properties.put(vectorField, property(vectorHint));
        Map<String, Object> mappings = new LinkedHashMap<>();
        mappings.put("properties", properties);
        return mappings;
    }

    private static Map<String, Object> property(ResolvedFieldHint hint) {
        Map<String, Object> property = new LinkedHashMap<>();
        if (hint.type() == IndexFieldKind.VECTOR) {
            knnVector(property, hint);
        } else if (hint.mapMode() == MapMode.JSON) {
            // OpenSearchDocumentMapper renders a JSON-mode map as one JSON string; an object
            // mapping rejects that value at index time.
            property.put("type", "keyword");
        } else {
            property.put("type", mappingType(hint.type()));
        }
        // The binary mapper accepts only doc_values and store; any other parameter, index
        // included, fails the mapping put.
        if (!hint.indexed() && hint.type() != IndexFieldKind.BINARY) {
            property.put("index", false);
        }
        if (hint.sortable() || hint.facetable()) {
            property.put("doc_values", true);
        }
        if (hint.nullValue() != null) {
            property.put("null_value", hint.missingSubstitute().orElseThrow());
        }
        hint.analyzerOverride().ifPresent(analyzer -> property.put("analyzer", analyzer));
        hint.searchAnalyzerOverride().ifPresent(analyzer -> property.put("search_analyzer", analyzer));
        hint.dateFormatOverride().ifPresent(format -> property.put("format", format));
        if (!hint.subFields().isEmpty()) {
            Map<String, Object> fields = new LinkedHashMap<>();
            for (ResolvedFieldHint.SubField sub : hint.subFields()) {
                Map<String, Object> subProperty = new LinkedHashMap<>();
                subProperty.put("type", mappingType(sub.type()));
                sub.analyzerOverride().ifPresent(analyzer -> subProperty.put("analyzer", analyzer));
                fields.put(sub.name(), subProperty);
            }
            property.put("fields", fields);
        }
        property.putAll(hint.engineParams(OpenSearchDocumentMapper.ENGINE_ID));
        return property;
    }

    private static void knnVector(Map<String, Object> property, ResolvedFieldHint hint) {
        property.put("type", "knn_vector");
        property.put("dimension", hint.vectorDims());
        if (hint.vectorElementType() == VectorElementType.BYTE) {
            property.put("data_type", "byte");
        }
        Map<String, Object> method = new LinkedHashMap<>();
        method.put("name", "hnsw");
        method.put("space_type", spaceType(hint.vectorSimilarity()));
        ResolvedFieldHint.HnswParams hnsw = hint.hnswParams();
        if (hnsw != null && (hnsw.m() > 0 || hnsw.efConstruction() > 0)) {
            Map<String, Object> parameters = new LinkedHashMap<>();
            if (hnsw.m() > 0) {
                parameters.put("m", hnsw.m());
            }
            if (hnsw.efConstruction() > 0) {
                parameters.put("ef_construction", hnsw.efConstruction());
            }
            method.put("parameters", parameters);
        }
        property.put("method", method);
    }

    private static String spaceType(VectorSimilarity similarity) {
        return switch (similarity) {
            case COSINE -> "cosinesimil";
            case L2 -> "l2";
            // OpenSearch has a single inner-product space for both.
            case DOT_PRODUCT, MAX_INNER_PRODUCT -> "innerproduct";
        };
    }

    private static String mappingType(IndexFieldKind kind) {
        return switch (kind) {
            case TEXT -> "text";
            case KEYWORD -> "keyword";
            case INT32 -> "integer";
            case INT64 -> "long";
            case FLOAT -> "float";
            case DOUBLE -> "double";
            case BOOLEAN -> "boolean";
            case DATE -> "date";
            case BINARY -> "binary";
            case NESTED -> "nested";
            case INT_RANGE -> "integer_range";
            case LONG_RANGE -> "long_range";
            case FLOAT_RANGE -> "float_range";
            case DOUBLE_RANGE -> "double_range";
            case DATE_RANGE -> "date_range";
            // Ancestor-chain terms from the document mapper; keyword serves both the
            // hierarchical terms aggregation and exact path-prefix filters.
            case TREE_PATH -> "keyword";
            // UNSPECIFIED reaches here only in hand-built mappings; treat it like OBJECT.
            case OBJECT, UNSPECIFIED -> "object";
            case VECTOR, SKIP, ANY -> throw new IllegalArgumentException("no direct mapping type for " + kind);
        };
    }
}
