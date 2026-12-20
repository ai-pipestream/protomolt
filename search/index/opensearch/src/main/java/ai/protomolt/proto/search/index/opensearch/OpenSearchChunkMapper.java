package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import ai.protomolt.proto.search.index.spi.DocumentSegmentChunks;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.IndexerContext;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Maps a repository {@link Document} with retained segmentations and embedding
 * sets into deterministic OpenSearch chunk documents carrying binary
 * {@code _protomolt_chunk_evidence}.
 *
 * <p>Plain document indexing continues to use {@link OpenSearchDocumentMapper},
 * which never fabricates chunk or repository lineage. Use this mapper for chunk
 * indices queried through {@link OpenSearchSearch#knnChunks} or
 * {@link RerankedSemanticSearch#searchChunks}.
 */
public final class OpenSearchChunkMapper {

    /** Default vector field name when the mapping declares no explicit VECTOR entry. */
    public static final String DEFAULT_VECTOR_FIELD = "embedding";

    private final ProtoFieldMapper fieldMapper;
    private final OpenSearchDocumentMapper documentMapper;

    /**
     * Creates a chunk mapper using {@code fieldMapper}.
     *
     * @param fieldMapper protobuf field mapper (non-null)
     */
    public OpenSearchChunkMapper(ProtoFieldMapper fieldMapper) {
        this.fieldMapper = Objects.requireNonNull(fieldMapper, "fieldMapper");
        this.documentMapper = new OpenSearchDocumentMapper(fieldMapper);
    }

    /**
     * Creates a chunk mapper using {@code context}.
     *
     * @param context indexer context supplying field mapper and Any expansion (non-null)
     */
    public OpenSearchChunkMapper(IndexerContext context) {
        Objects.requireNonNull(context, "context");
        this.fieldMapper = context.fieldMapper();
        this.documentMapper = new OpenSearchDocumentMapper(context);
    }

    /**
     * Maps {@code document} into OpenSearch chunk documents keyed by deterministic
     * storage key, without repository revision provenance.
     *
     * @param document source repository document
     * @param mapping index mapping for parent fields and optional vector hint
     * @return unmodifiable map from storage key to OpenSearch document map
     * @throws MappingException when validation, mapping, or evidence checks fail
     */
    public Map<String, Map<String, Object>> mapChunks(Document document, IndexMapping mapping)
            throws MappingException {
        return mapChunks(document, mapping, ChunkProvenance.NONE);
    }

    /**
     * Maps {@code document} into OpenSearch chunk documents keyed by deterministic
     * storage key, attaching optional repository {@code provenance} to each chunk's
     * {@code ChunkEvidence}.
     *
     * @param document source repository document
     * @param mapping index mapping for parent fields and optional vector hint
     * @param provenance optional repository provenance
     * @return unmodifiable map from storage key to OpenSearch document map
     * @throws MappingException when validation, mapping, or evidence checks fail
     */
    public Map<String, Map<String, Object>> mapChunks(
            Document document, IndexMapping mapping, ChunkProvenance provenance)
            throws MappingException {
        Objects.requireNonNull(document, "document");
        ChunkEvidences.requireUnreserved(mapping);
        List<DocumentSegmentChunks.ProjectedChunk> chunks =
                DocumentSegmentChunks.extract(document, mapping, fieldMapper, provenance);
        if (chunks.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> parentFields =
                documentMapper.map(document, parentOnlyMapping(mapping));
        String vectorField = DocumentSegmentChunks.resolveVectorField(mapping)
                .map(IndexMapping.IndexedField::fieldName)
                .orElse(DEFAULT_VECTOR_FIELD);
        Map<String, Map<String, Object>> byId = new LinkedHashMap<>(chunks.size());
        for (DocumentSegmentChunks.ProjectedChunk chunk : chunks) {
            Map<String, Object> entry = new LinkedHashMap<>(parentFields);
            entry.put(ChunkEvidences.DOC_ID_FIELD, chunk.docId());
            entry.put(ChunkEvidences.SOURCE_KEY_FIELD,
                    ChunkEvidences.sourceKey(chunk.evidence().getAddress(), chunk.docId()));
            entry.put(ChunkEvidences.CHUNK_ID_FIELD, chunk.chunkId());
            entry.put(ChunkEvidences.EVIDENCE_FIELD,
                    ChunkEvidences.encodeBase64(chunk.evidence()));
            entry.put(ChunkEvidences.CHUNK_TEXT_FIELD, chunk.text());
            entry.put(vectorField, chunk.vector());
            byId.put(ChunkEvidences.storageKey(chunk.evidence().getAddress(), chunk.chunkId()),
                    Collections.unmodifiableMap(entry));
        }
        return Collections.unmodifiableMap(byId);
    }

    static IndexMapping parentOnlyMapping(IndexMapping mapping) {
        List<IndexMapping.IndexedField> filtered = mapping.fields().stream()
                .filter(field -> field.type() != IndexFieldKind.VECTOR)
                .filter(field -> !DocumentSegmentChunks.isSemanticSubtree(field.path()))
                .toList();
        return new IndexMapping(mapping.messageFullName(), filtered);
    }
}
