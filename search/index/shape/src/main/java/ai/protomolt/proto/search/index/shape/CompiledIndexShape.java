package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.cel.CelEvaluationException;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;
import ai.protomolt.proto.helpers.TypeConverter;
import ai.protomolt.proto.meta.MetadataPropagation.ResolvedFieldPolicy;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable, pre-validated and pre-compiled {@link IndexShape} evaluator that projects one
 * source protobuf message into zero, one, or many typed {@link ProjectedIndexRecord}s across
 * repeated-field splits and canonical-ordered {@code map<K, V>} carvings.
 */
@ApiStability(StabilityTier.STABLE)
public final class CompiledIndexShape {

    /** Canonical stored/indexed keyword field holding the derived document ID on projected records. */
    public static final String RECORD_ID_FIELD = "_doc_id";
    /** Canonical stored/indexed keyword field holding the parent document ID on projected records. */
    public static final String PARENT_DOC_ID_FIELD = "_parent_doc_id";
    /** Canonical stored/indexed keyword field holding {@code IndexShape.shape_id} on projected records. */
    public static final String SHAPE_ID_FIELD = "_shape_id";
    /** Internal search-service chunk evidence field reserved from user shape field names. */
    static final String RESERVED_CHUNK_EVIDENCE_FIELD = "_protomolt_chunk_evidence";

    @FunctionalInterface
    interface ValueEvaluator {
        Object evaluate(Map<String, Object> scopeVars);
    }

    record CompiledSplit(
            String binding,
            IndexSplitKind kind,
            IndexEmptySplitBehavior emptyBehavior,
            IndexShapeScope.ResolvedPath collectionPath,
            FieldDescriptor leafField,
            ValueEvaluator subIdEvaluator) {
    }

    record CompiledField(
            String indexFieldName,
            FieldDescriptor recordField,
            ValueEvaluator evaluator,
            ResolvedFieldPolicy policy) {
    }

    record BuildSpec(
            IndexShape definition,
            Descriptor sourceDescriptor,
            Descriptor recordDescriptor,
            IndexMapping indexMapping,
            ValueEvaluator parentIdEvaluator,
            List<CompiledSplit> splits,
            CelEvaluator leafCelEvaluator,
            String filterCel,
            List<CompiledField> fields) {
    }

    private record ProjectionSink(
            String parentId,
            List<ProjectedIndexRecord> emitted,
            Set<String> seenRecordIds) {
    }

    private final IndexShape definition;
    private final Descriptor sourceDescriptor;
    private final Descriptor recordDescriptor;
    private final IndexMapping indexMapping;
    private final ValueEvaluator parentIdEvaluator;
    private final List<CompiledSplit> splits;
    private final CelEvaluator leafCelEvaluator;
    private final String filterCel;
    private final List<CompiledField> fields;
    private final Map<String, ResolvedFieldPolicy> fieldPolicies;
    private final TypeConverter typeConverter = new TypeConverter();

    CompiledIndexShape(BuildSpec spec) {
        Objects.requireNonNull(spec, "spec");
        this.definition = Objects.requireNonNull(spec.definition(), "definition");
        this.sourceDescriptor = Objects.requireNonNull(spec.sourceDescriptor(), "sourceDescriptor");
        this.recordDescriptor = Objects.requireNonNull(spec.recordDescriptor(), "recordDescriptor");
        this.indexMapping = Objects.requireNonNull(spec.indexMapping(), "indexMapping");
        this.parentIdEvaluator = Objects.requireNonNull(spec.parentIdEvaluator(), "parentIdEvaluator");
        this.splits = List.copyOf(Objects.requireNonNull(spec.splits(), "splits"));
        this.leafCelEvaluator = Objects.requireNonNull(spec.leafCelEvaluator(), "leafCelEvaluator");
        this.filterCel = spec.filterCel() == null ? "" : spec.filterCel().trim();
        this.fields = List.copyOf(Objects.requireNonNull(spec.fields(), "fields"));
        Map<String, ResolvedFieldPolicy> policies = new LinkedHashMap<>();
        for (CompiledField field : this.fields) {
            policies.put(field.indexFieldName(), field.policy());
        }
        this.fieldPolicies = Map.copyOf(policies);
    }

    /**
     * The validated {@link IndexShape} contract definition.
     *
     * @return the protobuf shape definition
     */
    public IndexShape definition() {
        return definition;
    }

    /**
     * Descriptor of the root source protobuf message accepted by {@link #project(Message)}.
     *
     * @return the source message descriptor
     */
    public Descriptor sourceDescriptor() {
        return sourceDescriptor;
    }

    /**
     * Synthesized protobuf {@link Descriptor} of each emitted {@link ProjectedIndexRecord#message()}.
     *
     * @return the projected record descriptor
     */
    public Descriptor recordDescriptor() {
        return recordDescriptor;
    }

    /**
     * Engine-agnostic {@link IndexMapping} over {@link #recordDescriptor()}, ready for
     * {@code ProtoLuceneMapper}, {@code OpenSearchDocumentMapper}, {@code SolrDocumentMapper},
     * and {@code ShapedSubjectIndexer}.
     *
     * @return the compiled index mapping
     */
    public IndexMapping indexMapping() {
        return indexMapping;
    }

    /**
     * Resolved metadata propagation policies ({@code TRANSFERABLE} or {@code DERIVED} plus
     * effective sensitivity ceiling and contributing source fields) keyed by index field name.
     *
     * @return immutable map of field propagation policies
     */
    public Map<String, ResolvedFieldPolicy> fieldPolicies() {
        return fieldPolicies;
    }

    /**
     * Resolves the non-blank parent document identity from a source message using the shape's
     * compiled {@code parent_id} value source.
     *
     * @param source root source protobuf message
     * @return the non-blank parent document ID
     * @throws IndexShapeException if {@code source}'s type does not match {@link #sourceDescriptor()}
     *         or {@code parent_id} evaluates to null or blank
     */
    public String resolveParentId(Message source) {
        requireMatchingSource(source);
        Map<String, Object> rootScope = Map.of(IndexShapeScope.ROOT_VAR, source);
        Object rawId = parentIdEvaluator.evaluate(rootScope);
        String parentId = rawId == null ? "" : String.valueOf(rawId).trim();
        if (parentId.isEmpty()) {
            throw new IndexShapeException(
                    definition.getShapeId(),
                    "parent_id",
                    "Evaluated parent_id is missing or blank");
        }
        requireSeparatorFree(definition.getShapeId(), "parent_id", parentId, "parent_id");
        return parentId;
    }

    /**
     * Projects one source message into zero, one, or many {@link ProjectedIndexRecord}s.
     *
     * @param source root source protobuf message
     * @return immutable list of carved and filtered projected index records in deterministic order
     * @throws IndexShapeException on type mismatch, blank parent/sub ID, a parent or sub id
     *         containing {@code '#'}, duplicate derived record IDs, empty split under
     *         {@code REJECT} policy, CEL evaluation failure, or coercion error
     */
    public List<ProjectedIndexRecord> project(Message source) {
        String parentId = resolveParentId(source);
        Map<String, Object> scopeVars = new LinkedHashMap<>();
        scopeVars.put(IndexShapeScope.ROOT_VAR, source);

        ProjectionSink sink = new ProjectionSink(parentId, new ArrayList<>(), new LinkedHashSet<>());
        expandSplits(0, scopeVars, new ArrayList<>(splits.size()), sink);
        return List.copyOf(sink.emitted());
    }

    private void expandSplits(
            int splitIndex,
            Map<String, Object> scopeVars,
            List<SplitCoordinate> coordinates,
            ProjectionSink sink) {
        if (splitIndex == splits.size()) {
            emitCandidateRecord(scopeVars, coordinates, sink);
            return;
        }

        CompiledSplit split = splits.get(splitIndex);
        List<?> rawElements = readCollectionElements(split, scopeVars);
        if (rawElements.isEmpty()) {
            if (split.emptyBehavior() == IndexEmptySplitBehavior.INDEX_EMPTY_SPLIT_BEHAVIOR_REJECT) {
                throw new IndexShapeException(
                        definition.getShapeId(),
                        split.binding(),
                        "Split collection for binding '" + split.binding() + "' is empty");
            }
            return;
        }

        if (split.kind() == IndexSplitKind.INDEX_SPLIT_KIND_MAP) {
            List<Message> sortedEntries = IndexShapeScope.sortMapEntries(split.leafField(), rawElements);
            FieldDescriptor keyField = split.leafField().getMessageType()
                    .findFieldByNumber(IndexShapeScope.MAP_KEY_NUMBER);
            FieldDescriptor valField = split.leafField().getMessageType()
                    .findFieldByNumber(IndexShapeScope.MAP_VALUE_NUMBER);
            for (int i = 0; i < sortedEntries.size(); i++) {
                Message entry = sortedEntries.get(i);
                Object rawKey = entry.getField(keyField);
                Object normKey = IndexShapeScope.normalizeValue(keyField, rawKey);
                Object normVal = IndexShapeScope.normalizeValue(valField, entry.getField(valField));

                Map<String, Object> childScope = new LinkedHashMap<>(scopeVars);
                childScope.put(split.binding(), entry);
                childScope.put(split.binding() + "_key", normKey);
                childScope.put(split.binding() + "_value", normVal);
                childScope.put(split.binding() + "_index", (long) i);

                String subKey = resolveSubKey(
                        split, childScope, IndexShapeScope.formatMapKey(keyField, rawKey));
                List<SplitCoordinate> nextCoords = appendCoord(
                        coordinates, new SplitCoordinate(split.binding(), split.kind(), i, subKey));
                expandSplits(splitIndex + 1, childScope, nextCoords, sink);
            }
        } else {
            for (int i = 0; i < rawElements.size(); i++) {
                Object element = IndexShapeScope.normalizeValue(split.leafField(), rawElements.get(i));
                Map<String, Object> childScope = new LinkedHashMap<>(scopeVars);
                childScope.put(split.binding(), element);
                childScope.put(split.binding() + "_index", (long) i);

                String subKey = resolveSubKey(split, childScope, Integer.toString(i));
                List<SplitCoordinate> nextCoords = appendCoord(
                        coordinates, new SplitCoordinate(split.binding(), split.kind(), i, subKey));
                expandSplits(splitIndex + 1, childScope, nextCoords, sink);
            }
        }
    }

    private static List<?> readCollectionElements(CompiledSplit split, Map<String, Object> scopeVars) {
        Object current = scopeVars.get(split.collectionPath().rootVar().name());
        if (!(current instanceof Message msg)) {
            return List.of();
        }
        List<FieldDescriptor> steps = split.collectionPath().steps();
        Message holder = msg;
        for (int i = 0; i < steps.size() - 1; i++) {
            FieldDescriptor step = steps.get(i);
            if (!holder.hasField(step)) {
                return List.of();
            }
            holder = (Message) holder.getField(step);
        }
        return (List<?>) holder.getField(split.leafField());
    }

    private String resolveSubKey(
            CompiledSplit split, Map<String, Object> childScope, String defaultSubKey) {
        if (split.subIdEvaluator() == null) {
            if (defaultSubKey.isBlank()) {
                throw new IndexShapeException(
                        definition.getShapeId(),
                        split.binding(),
                        "Default map key for split '" + split.binding()
                                + "' is blank; declare an explicit non-blank sub_id");
            }
            requireSeparatorFree(
                    definition.getShapeId(), split.binding(), defaultSubKey, "sub_id");
            return defaultSubKey;
        }
        Object raw = split.subIdEvaluator().evaluate(childScope);
        String subKey = raw == null ? "" : String.valueOf(raw).trim();
        if (subKey.isEmpty()) {
            throw new IndexShapeException(
                    definition.getShapeId(),
                    split.binding(),
                    "Evaluated sub_id for split '" + split.binding() + "' is missing or blank");
        }
        requireSeparatorFree(definition.getShapeId(), split.binding(), subKey, "sub_id");
        return subKey;
    }

    private static void requireSeparatorFree(
            String shapeId, String path, String value, String label) {
        if (value.indexOf('#') >= 0) {
            throw new IndexShapeException(
                    shapeId,
                    path,
                    label + " must not contain '#': " + value);
        }
    }

    private void emitCandidateRecord(
            Map<String, Object> scopeVars,
            List<SplitCoordinate> coordinates,
            ProjectionSink sink) {
        if (!filterCel.isEmpty()) {
            boolean keep;
            try {
                keep = leafCelEvaluator.evaluateBoolean(filterCel, scopeVars);
            } catch (CelEvaluationException e) {
                throw new IndexShapeException(
                        definition.getShapeId(), "filter_cel", e.getMessage(), e);
            }
            if (!keep) {
                return;
            }
        }

        String parentId = sink.parentId();
        String recordId = deriveRecordId(parentId, definition.getShapeId(), coordinates);
        if (!sink.seenRecordIds().add(recordId)) {
            throw new IndexShapeException(
                    definition.getShapeId(),
                    "sub_id",
                    "Duplicate derived child document ID '" + recordId + "'");
        }

        DynamicMessage.Builder builder = DynamicMessage.newBuilder(recordDescriptor);
        builder.setField(recordDescriptor.findFieldByName(RECORD_ID_FIELD), recordId);
        builder.setField(recordDescriptor.findFieldByName(PARENT_DOC_ID_FIELD), parentId);
        builder.setField(recordDescriptor.findFieldByName(SHAPE_ID_FIELD), definition.getShapeId());

        for (CompiledField field : fields) {
            Object rawValue = field.evaluator().evaluate(scopeVars);
            if (rawValue == null || rawValue == dev.cel.common.values.NullValue.NULL_VALUE) {
                continue;
            }
            assignField(builder, field, rawValue);
        }

        sink.emitted().add(new ProjectedIndexRecord(
                recordId,
                parentId,
                definition.getShapeId(),
                definition.getTargetIndex(),
                coordinates,
                builder.build(),
                fieldPolicies));
    }

    private void assignField(DynamicMessage.Builder builder, CompiledField field, Object rawValue) {
        FieldDescriptor fd = field.recordField();
        try {
            if (fd.isRepeated()) {
                if (!(rawValue instanceof List<?> list)) {
                    throw new IndexShapeException(
                            definition.getShapeId(),
                            field.indexFieldName(),
                            "Expected list value for repeated field '" + field.indexFieldName()
                                    + "', got " + rawValue.getClass().getName());
                }
                for (Object elem : list) {
                    if (elem == null || elem == dev.cel.common.values.NullValue.NULL_VALUE) {
                        throw new IndexShapeException(
                                definition.getShapeId(),
                                field.indexFieldName(),
                                "Null element in repeated field '" + field.indexFieldName() + "'");
                    }
                    builder.addRepeatedField(fd, coerceSingle(fd, elem));
                }
            } else {
                if (rawValue instanceof List<?>) {
                    throw new IndexShapeException(
                            definition.getShapeId(),
                            field.indexFieldName(),
                            "Cannot assign list value to singular field '" + field.indexFieldName() + "'");
                }
                builder.setField(fd, coerceSingle(fd, rawValue));
            }
        } catch (IndexShapeException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IndexShapeException(
                    definition.getShapeId(),
                    field.indexFieldName(),
                    "Cannot coerce value for '" + field.indexFieldName() + "': " + e.getMessage(),
                    e);
        }
    }

    private Object coerceSingle(FieldDescriptor targetField, Object raw) {
        if (raw instanceof Instant instant
                && targetField.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                && Timestamp.getDescriptor().getFullName().equals(targetField.getMessageType().getFullName())) {
            Timestamp ts = Timestamp.newBuilder()
                    .setSeconds(instant.getEpochSecond())
                    .setNanos(instant.getNano())
                    .build();
            return reparseMessageIfNeeded(ts, targetField.getMessageType());
        }
        if (raw instanceof Message msg
                && targetField.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                && msg.getDescriptorForType().getFullName().equals(targetField.getMessageType().getFullName())) {
            return reparseMessageIfNeeded(msg, targetField.getMessageType());
        }
        return typeConverter.convertToFieldType(raw, targetField);
    }

    private static Message reparseMessageIfNeeded(Message msg, Descriptor expectedType) {
        if (msg.getDescriptorForType() == expectedType) {
            return msg;
        }
        try {
            return DynamicMessage.parseFrom(expectedType, msg.toByteString());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Failed to reparse message as " + expectedType.getFullName(), e);
        }
    }

    private static String deriveRecordId(
            String parentId, String shapeId, List<SplitCoordinate> coordinates) {
        if (coordinates.isEmpty()) {
            return parentId;
        }
        StringBuilder sb = new StringBuilder(parentId).append('#').append(shapeId);
        for (SplitCoordinate coord : coordinates) {
            sb.append('#').append(coord.subKey());
        }
        return sb.toString();
    }

    private static List<SplitCoordinate> appendCoord(
            List<SplitCoordinate> existing, SplitCoordinate next) {
        List<SplitCoordinate> copy = new ArrayList<>(existing.size() + 1);
        copy.addAll(existing);
        copy.add(next);
        return copy;
    }

    private void requireMatchingSource(Message source) {
        Objects.requireNonNull(source, "source");
        String actual = source.getDescriptorForType().getFullName();
        if (!actual.equals(sourceDescriptor.getFullName())) {
            throw new IndexShapeException(
                    definition.getShapeId(),
                    "source_type",
                    "Expected source message of type '" + sourceDescriptor.getFullName()
                            + "', got '" + actual + "'");
        }
    }
}
