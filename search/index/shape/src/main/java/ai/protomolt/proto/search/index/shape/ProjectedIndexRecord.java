package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;
import ai.protomolt.proto.meta.MetadataPropagation.ResolvedFieldPolicy;
import com.google.protobuf.DynamicMessage;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * One projected index document produced by evaluating a {@link CompiledIndexShape} over a
 * source protobuf message.
 *
 * <p>{@link #message()} is an immutable {@link DynamicMessage} conforming to
 * {@link CompiledIndexShape#recordDescriptor()} and {@link CompiledIndexShape#indexMapping()},
 * so every ProtoMolt search engine mapper ({@code ProtoLuceneMapper},
 * {@code OpenSearchDocumentMapper}, {@code SolrDocumentMapper}, {@code ProtoNdjsonWriter})
 * and {@code ShapedSubjectIndexer} consumes it directly without JSON intermediate conversion.</p>
 *
 * @param recordId deterministic derived document ID ({@code parentDocId} when unsplit, or
 *        {@code <parentDocId>#<shapeId>#<subKey>...} when carved)
 * @param parentDocId parent source document identity
 * @param shapeId the producing {@code IndexShape.shape_id}
 * @param targetIndex target index or mapping subject declared by the shape
 * @param coordinates ordered split coordinates from outer to inner split (empty when unsplit)
 * @param message projected protobuf record carrying lineage and shaped index fields
 * @param fieldPolicies resolved metadata propagation policies keyed by index field name
 */
@ApiStability(StabilityTier.STABLE)
public record ProjectedIndexRecord(
        String recordId,
        String parentDocId,
        String shapeId,
        String targetIndex,
        List<SplitCoordinate> coordinates,
        DynamicMessage message,
        Map<String, ResolvedFieldPolicy> fieldPolicies) {

    /** Validates and defensively copies the projected record components. */
    public ProjectedIndexRecord {
        if (recordId == null || recordId.isBlank()) {
            throw new IllegalArgumentException("recordId must not be blank");
        }
        if (parentDocId == null || parentDocId.isBlank()) {
            throw new IllegalArgumentException("parentDocId must not be blank");
        }
        if (shapeId == null || shapeId.isBlank()) {
            throw new IllegalArgumentException("shapeId must not be blank");
        }
        if (targetIndex == null || targetIndex.isBlank()) {
            throw new IllegalArgumentException("targetIndex must not be blank");
        }
        coordinates = List.copyOf(Objects.requireNonNull(coordinates, "coordinates"));
        Objects.requireNonNull(message, "message");
        fieldPolicies = Map.copyOf(Objects.requireNonNull(fieldPolicies, "fieldPolicies"));
    }
}
