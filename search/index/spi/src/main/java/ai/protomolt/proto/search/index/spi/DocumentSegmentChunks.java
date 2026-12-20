package ai.protomolt.proto.search.index.spi;

import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.repo.semantic.v1.EmbeddingSet;
import ai.protomolt.proto.repo.semantic.v1.Segment;
import ai.protomolt.proto.repo.semantic.v1.SegmentVector;
import ai.protomolt.proto.repo.semantic.v1.Segmentation;
import ai.protomolt.proto.repo.semantic.v1.Similarity;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Message;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.Objects;
import java.util.Optional;

/**
 * Shared extraction of embedded {@link Segment} chunks and validated
 * {@link ChunkEvidence} from a repository {@link Document}.
 *
 * <p>Joins {@code search_metadata.segmentations} with
 * {@code search_metadata.embedding_sets} on {@code segmentation_id} and
 * {@code segment_id}, verifies {@code segmentation_digest == content_digest},
 * enforces any declared {@link IndexFieldKind#VECTOR} dimension and similarity
 * hint on {@code mapping}, and projects one {@link ProjectedChunk} per embedded
 * segment/vector pair.
 */
public final class DocumentSegmentChunks {

    /** Prefix of segmentation paths excluded from parent-level chunk fields. */
    public static final String SEGMENTATIONS_PREFIX = "search_metadata.segmentations";

    /** Prefix of embedding-set paths excluded from parent-level chunk fields. */
    public static final String EMBEDDING_SETS_PREFIX = "search_metadata.embedding_sets";

    private DocumentSegmentChunks() {}

    /**
     * One projected chunk ready for engine-specific document formatting.
     *
     * @param docId parent document identifier
     * @param chunkId deterministic chunk identifier
     * @param model embedding model identifier
     * @param vector float vector values
     * @param text chunk text
     * @param evidence validated retrieval evidence for this chunk
     */
    public record ProjectedChunk(
            String docId,
            String chunkId,
            String model,
            List<Float> vector,
            String text,
            ChunkEvidence evidence) {

        /** Validates required fields and makes {@code vector} unmodifiable. */
        public ProjectedChunk {
            Objects.requireNonNull(docId, "docId");
            Objects.requireNonNull(chunkId, "chunkId");
            Objects.requireNonNull(model, "model");
            vector = List.copyOf(Objects.requireNonNull(vector, "vector"));
            Objects.requireNonNull(text, "text");
            Objects.requireNonNull(evidence, "evidence");
        }
    }

    /** Returns whether {@code path} lies inside the semantic parts subtrees. */
    public static boolean isSemanticSubtree(String path) {
        return isUnderPrefix(path, SEGMENTATIONS_PREFIX)
                || isUnderPrefix(path, EMBEDDING_SETS_PREFIX);
    }

    private static boolean isUnderPrefix(String path, String prefix) {
        return path.equals(prefix) || path.startsWith(prefix + ".");
    }

    /**
     * Extracts and validates embedded chunks from {@code message} for single-vector
     * chunk documents (such as OpenSearch and Solr chunk indices).
     *
     * @param message source repository {@link Document}
     * @param mapping engine index mapping (checked for reserved fields and vector hints)
     * @param fieldMapper protobuf field mapper for live source-path verification
     * @param provenance optional repository provenance
     * @return projected chunks in document/segmentation/segment order
     * @throws ValidationResult.ValidationException when {@code message} violates declared rules
     * @throws MappingException when {@code message} is not a {@link Document}, has a blank
     *         {@code doc_id}, mismatches digests, or violates declared vector hints
     */
    public static List<ProjectedChunk> extract(
            Message message,
            IndexMapping mapping,
            ProtoFieldMapper fieldMapper,
            ChunkProvenance provenance) throws MappingException {
        Objects.requireNonNull(message, "message");
        ChunkEvidences.requireUnreserved(mapping);
        Objects.requireNonNull(fieldMapper, "fieldMapper");
        ValidationResult.validate(message).throwIfInvalid();
        if (!(message instanceof Document document)) {
            throw new MappingException("Chunk mapper indexes repo Documents ("
                    + Document.getDescriptor().getFullName() + ") but got "
                    + message.getDescriptorForType().getFullName(), null);
        }
        if (document.getDocId().isBlank()) {
            throw new MappingException("Document doc_id must not be blank", "doc_id");
        }
        Optional<IndexMapping.IndexedField> vectorField = resolveVectorField(mapping);
        Optional<String> selectedModel = Optional.empty();
        List<ProjectedChunk> chunks = new ArrayList<>();
        List<EmbeddingSet> allSets = document.getSearchMetadata().getEmbeddingSetsList();
        Set<String> usedChunkIds = new LinkedHashSet<>();
        for (Segmentation segmentation : document.getSearchMetadata().getSegmentationsList()) {
            List<EmbeddingSet> matching =
                    matchingSets(segmentation, allSets, vectorField.map(IndexMapping.IndexedField::hint));
            for (Segment segment : segmentation.getSegmentsList()) {
                for (EmbeddingSet set : matching) {
                    SegmentVector vector = findVector(set, segment.getSegmentId());
                    if (vector == null) {
                        continue;
                    }
                    checkVectorDims(set, vector, vectorField.map(IndexMapping.IndexedField::hint));
                    if (selectedModel.isEmpty()) {
                        selectedModel = Optional.of(set.getModel());
                    } else if (!selectedModel.get().equals(set.getModel())) {
                        throw new MappingException(
                                "Single-vector chunk index received multiple embedding models ('"
                                        + selectedModel.get() + "' and '" + set.getModel()
                                        + "'); select one model per index",
                                "search_metadata.embedding_sets.model");
                    }
                    String chunkId;
                    try {
                        chunkId = ChunkEvidences.uniqueChunkId(
                                document.getDocId(), segmentation, segment, usedChunkIds);
                    } catch (IllegalArgumentException duplicate) {
                        throw new MappingException(duplicate.getMessage(),
                                "search_metadata.segmentations.segments.segment_id");
                    }
                    ChunkEvidence evidence = ChunkEvidences.fromSegment(
                            new ChunkEvidences.SegmentSource(
                                    document, segmentation, segment, mapping, fieldMapper),
                            provenance);
                    chunks.add(new ProjectedChunk(
                            document.getDocId(),
                            chunkId,
                            set.getModel(),
                            vector.getValuesList(),
                            segment.getText(),
                            evidence));
                }
            }
        }
        return List.copyOf(chunks);
    }

    /**
     * Resolves the mapping's vector field for segment embeddings when declared.
     *
     * @param mapping index mapping to inspect
     * @return resolved vector field, or empty when none is uniquely declared
     */
    public static Optional<IndexMapping.IndexedField> resolveVectorField(IndexMapping mapping) {
        List<IndexMapping.IndexedField> semantic = new ArrayList<>();
        List<IndexMapping.IndexedField> all = new ArrayList<>();
        for (IndexMapping.IndexedField field : mapping.indexable()) {
            if (field.type() != IndexFieldKind.VECTOR) {
                continue;
            }
            all.add(field);
            if (field.path().startsWith(EMBEDDING_SETS_PREFIX + ".")) {
                semantic.add(field);
            }
        }
        if (!semantic.isEmpty()) {
            return Optional.of(semantic.getFirst());
        }
        return all.size() == 1 ? Optional.of(all.getFirst()) : Optional.empty();
    }

    /** Maps a semantic {@link Similarity} onto the indexing SPI {@link VectorSimilarity}. */
    public static VectorSimilarity vectorSimilarity(Similarity similarity) throws MappingException {
        return switch (similarity == null ? Similarity.SIMILARITY_UNSPECIFIED : similarity) {
            case SIMILARITY_COSINE -> VectorSimilarity.COSINE;
            case SIMILARITY_DOT_PRODUCT -> VectorSimilarity.DOT_PRODUCT;
            case SIMILARITY_EUCLIDEAN -> VectorSimilarity.L2;
            case SIMILARITY_UNSPECIFIED, UNRECOGNIZED ->
                    throw new MappingException("Unsupported embedding similarity: " + similarity,
                            "search_metadata.embedding_sets.similarity");
        };
    }

    private static List<EmbeddingSet> matchingSets(
            Segmentation segmentation,
            List<EmbeddingSet> allSets,
            Optional<ResolvedFieldHint> vectorHint) throws MappingException {
        List<EmbeddingSet> matching = new ArrayList<>();
        for (EmbeddingSet set : allSets) {
            if (!set.getSegmentationId().equals(segmentation.getSegmentationId())) {
                continue;
            }
            if (!segmentation.getContentDigest().equals(set.getSegmentationDigest())) {
                throw new MappingException("Embedding set '" + set.getEmbeddingSetId()
                        + "' declares segmentation_digest '" + set.getSegmentationDigest()
                        + "' that does not match segmentation '"
                        + segmentation.getSegmentationId() + "' content_digest '"
                        + segmentation.getContentDigest() + "'",
                        "search_metadata.embedding_sets.segmentation_digest");
            }
            VectorSimilarity setSim = vectorSimilarity(set.getSimilarity());
            if (vectorHint.isPresent()) {
                VectorSimilarity declared = normalizeSimilarity(vectorHint.get().vectorSimilarity());
                if (normalizeSimilarity(setSim) != declared) {
                    throw new MappingException("Embedding set '" + set.getEmbeddingSetId()
                            + "' similarity " + set.getSimilarity()
                            + " disagrees with mapping VECTOR hint "
                            + vectorHint.get().vectorSimilarity(),
                            "search_metadata.embedding_sets.similarity");
                }
            }
            matching.add(set);
        }
        return matching;
    }

    private static VectorSimilarity normalizeSimilarity(VectorSimilarity similarity) {
        return similarity == VectorSimilarity.MAX_INNER_PRODUCT
                ? VectorSimilarity.DOT_PRODUCT
                : similarity;
    }

    private static SegmentVector findVector(EmbeddingSet set, String segmentId) {
        for (SegmentVector vector : set.getVectorsList()) {
            if (vector.getSegmentId().equals(segmentId) && vector.getValuesCount() > 0) {
                return vector;
            }
        }
        return null;
    }

    private static void checkVectorDims(
            EmbeddingSet set, SegmentVector vector, Optional<ResolvedFieldHint> vectorHint)
            throws MappingException {
        if (vectorHint.isPresent()
                && vectorHint.get().vectorDims() > 0
                && vector.getValuesCount() != vectorHint.get().vectorDims()) {
            throw new MappingException("Embedding set '" + set.getEmbeddingSetId()
                    + "' segment '" + vector.getSegmentId() + "' has "
                    + vector.getValuesCount() + " dimensions but mapping declares "
                    + vectorHint.get().vectorDims(),
                    "search_metadata.embedding_sets.vectors.values");
        }
    }
}
