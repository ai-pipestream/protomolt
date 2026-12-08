package ai.protomolt.proto.search.service;

import ai.protomolt.proto.search.index.shape.CompiledIndexShape;
import ai.protomolt.proto.search.index.shape.ProjectedIndexRecord;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import ai.protomolt.proto.search.index.spi.IndexMapping.IndexedField;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Bridges a compiled {@link CompiledIndexShape} onto {@link ServedMapping} and
 * {@link LuceneSearchStore}, projecting one source protobuf document into its carved
 * repeated-element and {@code map<K, V>} child records, pruning stale previously-carved
 * siblings for the same parent identity, and indexing each projected record block.
 */
public final class ShapedSubjectIndexer {

    private ShapedSubjectIndexer() {
    }

    /**
     * Derives a {@link ServedMapping} from {@code shape}, wiring {@link CompiledIndexShape#RECORD_ID_FIELD}
     * as the document identity field and attaching a {@link ServedMapping.ChunkLane} when a field in
     * {@code shape.indexMapping()} declares a {@link ChunkingPolicy}.
     *
     * <p>Because {@code shape.indexMapping()} preserves every projected field's propagated or
     * derived sensitivity ceiling, {@link LuceneSearchStore}'s mount-time {@code VectorizationPolicy}
     * check enforces sensitivity restrictions on carved chunk lanes automatically.
     *
     * @param shape compiled index shape
     * @return served mapping ready to mount in {@link LuceneSearchStore}
     * @throws IllegalArgumentException if more than one field in {@code shape} declares a chunking policy
     */
    public static ServedMapping servedMapping(CompiledIndexShape shape) {
        Objects.requireNonNull(shape, "shape");
        ServedMapping.ChunkLane chunkLane = resolveChunkLane(shape);
        return new ServedMapping(
                shape.indexMapping(),
                CompiledIndexShape.RECORD_ID_FIELD,
                msg -> readScalarString(msg, CompiledIndexShape.RECORD_ID_FIELD),
                chunkLane);
    }

    /**
     * Projects {@code sourceDocument} through {@code shape} and indexes all emitted records under
     * {@code shape.definition().getTargetIndex()}, deleting any previously-indexed child records
     * belonging to the same parent identity and shape that are no longer emitted.
     *
     * @param store writable search store serving {@code shape.definition().getTargetIndex()}
     * @param shape compiled index shape
     * @param sourceDocument root source protobuf document
     * @return index results for each emitted projected record in deterministic split/key order
     */
    public static List<LuceneSearchStore.IndexResult> index(
            LuceneSearchStore store, CompiledIndexShape shape, Message sourceDocument) {
        Objects.requireNonNull(shape, "shape");
        return index(store, shape.definition().getTargetIndex(), shape, sourceDocument);
    }

    /**
     * Projects {@code sourceDocument} through {@code shape} and indexes all emitted records under
     * {@code subjectName}, deleting any previously-indexed child records belonging to the same
     * parent identity and shape that are no longer emitted.
     *
     * @param store writable search store serving {@code subjectName}
     * @param subjectName mounted subject name
     * @param shape compiled index shape
     * @param sourceDocument root source protobuf document
     * @return index results for each emitted projected record in deterministic split/key order
     */
    public static List<LuceneSearchStore.IndexResult> index(
            LuceneSearchStore store,
            String subjectName,
            CompiledIndexShape shape,
            Message sourceDocument) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(subjectName, "subjectName");
        Objects.requireNonNull(shape, "shape");
        Objects.requireNonNull(sourceDocument, "sourceDocument");

        String parentId = shape.resolveParentId(sourceDocument);
        List<ProjectedIndexRecord> projected = shape.project(sourceDocument);
        Set<String> activeIds = new LinkedHashSet<>(projected.size());
        for (ProjectedIndexRecord rec : projected) {
            activeIds.add(rec.recordId());
        }

        String shapeId = shape.definition().getShapeId();
        for (String existingId : store.indexedDocIds(subjectName)) {
            if (belongsToParent(existingId, parentId, shapeId) && !activeIds.contains(existingId)) {
                store.delete(subjectName, existingId);
            }
        }

        List<LuceneSearchStore.IndexResult> results = new ArrayList<>(projected.size());
        for (ProjectedIndexRecord rec : projected) {
            results.add(store.index(subjectName, rec.message()));
        }
        return List.copyOf(results);
    }

    /**
     * Deletes all indexed projected records (and their chunk blocks) belonging to {@code parentDocId}
     * and {@code shape} under {@code shape.definition().getTargetIndex()}.
     *
     * @param store writable subject index
     * @param shape compiled index shape
     * @param parentDocId parent document identity
     * @return count of projected records deleted for {@code parentDocId}
     */
    public static int deleteParent(
            SubjectIndex store, CompiledIndexShape shape, String parentDocId) {
        Objects.requireNonNull(shape, "shape");
        return deleteParent(store, shape.definition().getTargetIndex(), shape, parentDocId);
    }

    /**
     * Deletes all indexed projected records (and their chunk blocks) belonging to {@code parentDocId}
     * and {@code shape} under {@code subjectName}.
     *
     * @param store writable subject index
     * @param subjectName mounted subject name
     * @param shape compiled index shape
     * @param parentDocId parent document identity
     * @return count of projected records deleted for {@code parentDocId}
     */
    public static int deleteParent(
            SubjectIndex store,
            String subjectName,
            CompiledIndexShape shape,
            String parentDocId) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(subjectName, "subjectName");
        Objects.requireNonNull(shape, "shape");
        if (parentDocId == null || parentDocId.isBlank()) {
            throw new IllegalArgumentException("parentDocId must not be blank");
        }
        String trimmedParent = parentDocId.trim();
        String shapeId = shape.definition().getShapeId();
        int removed = 0;
        for (String existingId : store.indexedDocIds(subjectName)) {
            if (belongsToParent(existingId, trimmedParent, shapeId)) {
                store.delete(subjectName, existingId);
                removed++;
            }
        }
        return removed;
    }

    private static boolean belongsToParent(String recordId, String parentId, String shapeId) {
        return recordId.equals(parentId)
                || recordId.startsWith(parentId + "#" + shapeId + "#");
    }

    private static ServedMapping.ChunkLane resolveChunkLane(CompiledIndexShape shape) {
        ServedMapping.ChunkLane resolved = null;
        for (IndexedField field : shape.indexMapping().fields()) {
            ChunkingPolicy policy = field.hint().chunkingPolicy();
            if (policy == null) {
                continue;
            }
            if (resolved != null) {
                throw new IllegalArgumentException(
                        "IndexShape '" + shape.definition().getShapeId()
                                + "' declares chunking policies on multiple fields ('"
                                + resolved.sourceField() + "' and '" + field.fieldName()
                                + "'); a ServedMapping supports at most one chunk lane");
            }
            String protoFieldName = field.path();
            resolved = new ServedMapping.ChunkLane(
                    policy,
                    field.fieldName(),
                    msg -> readChunkText(msg, protoFieldName));
        }
        return resolved;
    }

    private static String readScalarString(Message message, String fieldName) {
        FieldDescriptor fd = message.getDescriptorForType().findFieldByName(fieldName);
        if (fd == null) {
            return "";
        }
        Object val = message.getField(fd);
        return val == null ? "" : String.valueOf(val);
    }

    private static String readChunkText(Message message, String protoFieldName) {
        FieldDescriptor fd = message.getDescriptorForType().findFieldByName(protoFieldName);
        if (fd == null) {
            return "";
        }
        if (fd.isRepeated()) {
            List<?> values = (List<?>) message.getField(fd);
            if (values.isEmpty()) {
                return "";
            }
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < values.size(); i++) {
                if (i > 0) {
                    sb.append('\n');
                }
                sb.append(values.get(i));
            }
            return sb.toString();
        }
        Object val = message.getField(fd);
        return val == null ? "" : String.valueOf(val);
    }
}
