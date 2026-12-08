package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.descriptors.StabilityTier;
import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.meta.MetadataPropagation;
import ai.protomolt.proto.meta.MetadataPropagation.ResolvedFieldPolicy;
import ai.protomolt.proto.meta.MetadataPropagationException;
import ai.protomolt.proto.meta.OptionPropagationCatalog;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationOperation;
import ai.protomolt.proto.meta.SensitivityLattice;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import ai.protomolt.proto.search.index.hints.IndexingHintsProto;
import ai.protomolt.proto.search.index.hints.MapMode;
import ai.protomolt.proto.search.index.shape.IndexShapeValueCompiler.TypedValuePlan;
import ai.protomolt.proto.search.index.shape.IndexShapeValueCompiler.ValueCompileRequest;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;
import dev.cel.bundle.Cel;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Compiles and statically validates an {@link IndexShape} against a source protobuf
 * {@link Descriptor}, checking dual-dialect schema constraints, field paths, CEL types,
 * split cardinalities, and fail-closed {@link MetadataPropagation} rules before producing
 * an executable {@link CompiledIndexShape}.
 */
@ApiStability(StabilityTier.STABLE)
public final class IndexShapeCompiler {

    private static final ProtoValidator SHAPE_VALIDATOR = ProtoValidator.create(
            List.of(new ProtomoltRuleSource(), new ProtovalidateRuleSource()));

    private static final Set<String> RESERVED_FIELD_NAMES = Set.of(
            CompiledIndexShape.RECORD_ID_FIELD,
            CompiledIndexShape.PARENT_DOC_ID_FIELD,
            CompiledIndexShape.SHAPE_ID_FIELD,
            CompiledIndexShape.RESERVED_CHUNK_EVIDENCE_FIELD);

    private static final ExtensionRegistry HINT_EXTENSIONS = buildHintExtensions();

    private record PropagationContext(
            String shapeId,
            SensitivityLattice lattice,
            IndexSensitivityMode sensitivityMode,
            Set<String> allowedSensitivities) {
    }

    private IndexShapeCompiler() {
    }

    private static ExtensionRegistry buildHintExtensions() {
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        IndexingHintsProto.registerAllExtensions(registry);
        return registry;
    }

    /**
     * Compiles {@code shape} by resolving {@code shape.getSourceType()} from {@code registry}.
     *
     * @param shape declarative index shape contract
     * @param registry descriptor registry holding {@code shape.getSourceType()}
     * @return the compiled, executable index shape
     * @throws IndexShapeException if validation, resolution, type-checking, or propagation fails
     */
    public static CompiledIndexShape compile(IndexShape shape, DescriptorRegistry registry) {
        Objects.requireNonNull(shape, "shape");
        Objects.requireNonNull(registry, "registry");
        validateContract(shape);
        Descriptor source = registry.findDescriptorByFullName(shape.getSourceType());
        if (source == null) {
            throw new IndexShapeException(
                    shape.getShapeId(),
                    "source_type",
                    "Source type '" + shape.getSourceType() + "' is not registered");
        }
        return compileValidated(shape, source);
    }

    /**
     * Compiles {@code shape} against an explicit {@code sourceDescriptor}.
     *
     * @param shape declarative index shape contract
     * @param sourceDescriptor descriptor matching {@code shape.getSourceType()}
     * @return the compiled, executable index shape
     * @throws IndexShapeException if validation, type-checking, or metadata propagation fails
     */
    public static CompiledIndexShape compile(IndexShape shape, Descriptor sourceDescriptor) {
        Objects.requireNonNull(shape, "shape");
        Objects.requireNonNull(sourceDescriptor, "sourceDescriptor");
        validateContract(shape);
        if (!sourceDescriptor.getFullName().equals(shape.getSourceType())) {
            throw new IndexShapeException(
                    shape.getShapeId(),
                    "source_type",
                    "Shape declares source_type '" + shape.getSourceType()
                            + "' but supplied descriptor is '" + sourceDescriptor.getFullName() + "'");
        }
        return compileValidated(shape, sourceDescriptor);
    }

    private static void validateContract(IndexShape shape) {
        ValidationResult result = SHAPE_VALIDATOR.validate(shape);
        if (!result.valid()) {
            throw new IndexShapeException(
                    shape.getShapeId(),
                    result.violations().getFirst().path(),
                    "Invalid IndexShape contract: " + result.violations().getFirst().message(),
                    new ValidationResult.ValidationException(result));
        }
    }

    private static CompiledIndexShape compileValidated(IndexShape shape, Descriptor sourceDescriptor) {
        String shapeId = shape.getShapeId();
        PropagationContext propCtx = new PropagationContext(
                shapeId,
                resolveLattice(shape, sourceDescriptor),
                shape.getMetadataPolicy().getSensitivityMode(),
                normalizeAllowedSensitivities(shape.getMetadataPolicy()));

        IndexShapeScope rootScope = new IndexShapeScope(shapeId, sourceDescriptor);
        CelEvaluator rootCel = new CelEvaluator(rootScope.buildCel());

        TypedValuePlan parentIdPlan = IndexShapeValueCompiler.compile(
                shape.getParentId(),
                new ValueCompileRequest(shapeId, "parent_id", rootScope, rootCel, false, null));
        requireIdCompatible(shapeId, "parent_id", parentIdPlan);
        verifyContributorsNotProhibited(shapeId, "parent_id", parentIdPlan.contributingFields());

        IndexShapeScope activeScope = rootScope.copy();
        List<CompiledIndexShape.CompiledSplit> compiledSplits = new ArrayList<>(shape.getSplitsCount());
        for (IndexSplitRule splitRule : shape.getSplitsList()) {
            compiledSplits.add(compileSplitRule(shapeId, splitRule, activeScope));
        }

        Cel leafCelEnv = activeScope.buildCel();
        CelEvaluator leafCel = new CelEvaluator(leafCelEnv);
        if (!shape.getFilterCel().isBlank()) {
            List<FieldDescriptor> filterFields = IndexShapeValueCompiler.compileFilterCel(
                    shapeId, shape.getFilterCel().trim(), activeScope, leafCel);
            verifyContributorsNotProhibited(shapeId, "filter_cel", filterFields);
        }

        CompiledFieldsResult fieldsResult =
                compileShapeFields(shape, activeScope, leafCel, propCtx);

        return new CompiledIndexShape(new CompiledIndexShape.BuildSpec(
                shape,
                sourceDescriptor,
                fieldsResult.schema().recordDescriptor(),
                fieldsResult.schema().indexMapping(),
                parentIdPlan.evaluator(),
                compiledSplits,
                leafCel,
                shape.getFilterCel(),
                fieldsResult.fields()));
    }

    private record UnlinkedField(
            IndexShapeRecordSchema.PlannedRecordField planned,
            CompiledIndexShape.ValueEvaluator evaluator,
            ResolvedFieldPolicy policy) {
    }

    private record CompiledFieldsResult(
            IndexShapeRecordSchema.BuiltSchema schema,
            List<CompiledIndexShape.CompiledField> fields) {
    }

    private static CompiledFieldsResult compileShapeFields(
            IndexShape shape,
            IndexShapeScope activeScope,
            CelEvaluator leafCel,
            PropagationContext propCtx) {
        String shapeId = shape.getShapeId();
        Set<String> seenFieldNames = new LinkedHashSet<>();
        Set<String> usedProtoNames = IndexShapeRecordSchema.initialReservedProtoNames();
        List<UnlinkedField> unlinked = new ArrayList<>(shape.getFieldsCount());

        for (IndexShapeField shapeField : shape.getFieldsList()) {
            String fieldName = validateShapeFieldName(shapeId, shapeField, seenFieldNames);
            FieldIndexHint hint = shapeField.hasHint() ? shapeField.getHint() : null;
            boolean vectorField = hint != null && hint.getType() == IndexFieldType.INDEX_FIELD_TYPE_VECTOR;
            boolean expectsCollection = shapeField.getRepeated() || vectorField;

            TypedValuePlan plan = IndexShapeValueCompiler.compile(
                    shapeField.getValue(),
                    new ValueCompileRequest(
                            shapeId, fieldName, activeScope, leafCel, expectsCollection, hint));
            validateFieldCardinality(shapeId, fieldName, shapeField.getRepeated(), vectorField, plan);

            ResolvedFieldPolicy policy = verifyFieldPropagation(propCtx, shapeField, plan, hint);
            String protoName = IndexShapeRecordSchema.allocateProtoFieldName(fieldName, usedProtoNames);

            unlinked.add(new UnlinkedField(
                    new IndexShapeRecordSchema.PlannedRecordField(
                            fieldName,
                            protoName,
                            plan.protoType(),
                            plan.messageType(),
                            plan.repeated(),
                            hint,
                            policy.effectiveSensitivity(),
                            policy.classification()),
                    plan.evaluator(),
                    policy));
        }

        List<IndexShapeRecordSchema.PlannedRecordField> planned =
                unlinked.stream().map(UnlinkedField::planned).toList();
        IndexShapeRecordSchema.BuiltSchema schema = IndexShapeRecordSchema.build(shapeId, planned);
        List<CompiledIndexShape.CompiledField> out = new ArrayList<>(unlinked.size());
        for (UnlinkedField item : unlinked) {
            FieldDescriptor fd = schema.recordDescriptor().findFieldByName(item.planned().protoFieldName());
            out.add(new CompiledIndexShape.CompiledField(
                    item.planned().indexFieldName(), fd, item.evaluator(), item.policy()));
        }
        return new CompiledFieldsResult(schema, List.copyOf(out));
    }

    private static String validateShapeFieldName(
            String shapeId, IndexShapeField shapeField, Set<String> seenFieldNames) {
        String fieldName = shapeField.getName().trim();
        if (fieldName.isEmpty()) {
            throw new IndexShapeException(shapeId, "fields", "IndexShapeField.name must not be blank");
        }
        if (RESERVED_FIELD_NAMES.contains(fieldName)) {
            throw new IndexShapeException(
                    shapeId, fieldName, "Field name '" + fieldName + "' is reserved");
        }
        if (!seenFieldNames.add(fieldName)) {
            throw new IndexShapeException(
                    shapeId, fieldName, "Duplicate IndexShapeField name '" + fieldName + "'");
        }
        if (shapeField.hasHint()
                && !shapeField.getHint().getName().isEmpty()
                && !shapeField.getHint().getName().equals(fieldName)) {
            throw new IndexShapeException(
                    shapeId,
                    fieldName,
                    "FieldIndexHint.name ('" + shapeField.getHint().getName()
                            + "') conflicts with IndexShapeField.name ('" + fieldName + "')");
        }
        return fieldName;
    }

    private static void validateFieldCardinality(
            String shapeId,
            String fieldName,
            boolean declaredRepeated,
            boolean vectorField,
            TypedValuePlan plan) {
        if (declaredRepeated && !plan.repeated()) {
            throw new IndexShapeException(
                    shapeId,
                    fieldName,
                    "IndexShapeField '" + fieldName
                            + "' declares repeated=true, but value source produces a singular value");
        }
        if (vectorField && !plan.repeated()) {
            throw new IndexShapeException(
                    shapeId,
                    fieldName,
                    "VECTOR IndexShapeField '" + fieldName
                            + "' requires a repeated numeric value source");
        }
    }

    private static CompiledIndexShape.CompiledSplit compileSplitRule(
            String shapeId, IndexSplitRule splitRule, IndexShapeScope activeScope) {
        String binding = splitRule.getBinding().trim();
        if (!Formats.isIdentifier(binding) || IndexShapeScope.ROOT_VAR.equals(binding)) {
            throw new IndexShapeException(
                    shapeId,
                    binding,
                    "Split binding '" + binding + "' must be a valid identifier other than 'source'");
        }
        if (activeScope.hasVariable(binding)) {
            throw new IndexShapeException(
                    shapeId, binding, "Duplicate split binding '" + binding + "'");
        }

        IndexShapeScope.ResolvedPath collectionPath =
                activeScope.resolvePath(binding, splitRule.getPath(), true);
        if (collectionPath.steps().isEmpty()) {
            throw new IndexShapeException(
                    shapeId,
                    binding,
                    "Split path '" + splitRule.getPath() + "' must resolve to a repeated or map field");
        }
        FieldDescriptor leaf = collectionPath.steps().getLast();
        if (!leaf.isRepeated()) {
            throw new IndexShapeException(
                    shapeId,
                    binding,
                    "Split path '" + splitRule.getPath() + "' ends at singular field '"
                            + leaf.getFullName() + "'");
        }

        verifyContributorsNotProhibited(shapeId, binding, collectionPath.contributingFields());
        IndexSplitKind resolvedKind = bindSplitVariable(shapeId, binding, splitRule.getKind(), leaf,
                new SplitBindTarget(activeScope, collectionPath.contributingFields()));

        CompiledIndexShape.ValueEvaluator subIdEvaluator = null;
        if (splitRule.hasSubId()) {
            CelEvaluator splitCel = new CelEvaluator(activeScope.buildCel());
            TypedValuePlan subIdPlan = IndexShapeValueCompiler.compile(
                    splitRule.getSubId(),
                    new ValueCompileRequest(
                            shapeId, binding + ".sub_id", activeScope, splitCel, false, null));
            requireIdCompatible(shapeId, binding + ".sub_id", subIdPlan);
            verifyContributorsNotProhibited(
                    shapeId, binding + ".sub_id", subIdPlan.contributingFields());
            subIdEvaluator = subIdPlan.evaluator();
        }

        IndexEmptySplitBehavior emptyBehavior =
                splitRule.getOnEmpty() == IndexEmptySplitBehavior.INDEX_EMPTY_SPLIT_BEHAVIOR_UNSPECIFIED
                        ? IndexEmptySplitBehavior.INDEX_EMPTY_SPLIT_BEHAVIOR_OMIT
                        : splitRule.getOnEmpty();
        return new CompiledIndexShape.CompiledSplit(
                binding, resolvedKind, emptyBehavior, collectionPath, leaf, subIdEvaluator);
    }

    private record SplitBindTarget(IndexShapeScope scope, List<FieldDescriptor> lineage) {
    }

    private static IndexSplitKind bindSplitVariable(
            String shapeId,
            String binding,
            IndexSplitKind declaredKind,
            FieldDescriptor leaf,
            SplitBindTarget target) {
        if (leaf.isMapField()) {
            if (declaredKind == IndexSplitKind.INDEX_SPLIT_KIND_REPEATED) {
                throw new IndexShapeException(
                        shapeId,
                        binding,
                        "Split rule '" + binding + "' declares REPEATED, but '"
                                + leaf.getFullName() + "' is a map<K, V> field");
            }
            target.scope().bindMap(binding, leaf, target.lineage());
            return IndexSplitKind.INDEX_SPLIT_KIND_MAP;
        }
        if (declaredKind == IndexSplitKind.INDEX_SPLIT_KIND_MAP) {
            throw new IndexShapeException(
                    shapeId,
                    binding,
                    "Split rule '" + binding + "' declares MAP, but '"
                            + leaf.getFullName() + "' is an ordinary repeated field");
        }
        target.scope().bindRepeated(binding, leaf, target.lineage());
        return IndexSplitKind.INDEX_SPLIT_KIND_REPEATED;
    }

    private static ResolvedFieldPolicy verifyFieldPropagation(
            PropagationContext ctx,
            IndexShapeField shapeField,
            TypedValuePlan plan,
            FieldIndexHint targetHint) {
        String shapeId = ctx.shapeId();
        String fieldName = shapeField.getName().trim();
        if (shapeField.getPropagation() == PropagationClass.PROPAGATION_CLASS_PROHIBITED) {
            throw new IndexShapeException(
                    shapeId,
                    fieldName,
                    "IndexShapeField '" + fieldName + "' cannot declare PROPAGATION_CLASS_PROHIBITED");
        }
        if (plan.derivedSource()
                && shapeField.getPropagation() == PropagationClass.PROPAGATION_CLASS_TRANSFERABLE) {
            throw new IndexShapeException(
                    shapeId,
                    fieldName,
                    "CEL-derived IndexShapeField '" + fieldName
                            + "' cannot claim PROPAGATION_CLASS_TRANSFERABLE");
        }

        boolean targetIndexes = targetHint == null
                || (targetHint.getType() != IndexFieldType.INDEX_FIELD_TYPE_SKIP
                        && targetHint.getMapMode() != MapMode.MAP_MODE_SKIP
                        && (!targetHint.hasIndexed() || targetHint.getIndexed()));

        List<String> sensitivities = new ArrayList<>(plan.contributingFields().size());
        Set<String> contributorNames = new LinkedHashSet<>();
        for (FieldDescriptor contributor : plan.contributingFields()) {
            verifyContributorForField(
                    shapeId, fieldName, shapeField.getAllowContextualRebind(), targetIndexes, contributor);
            sensitivities.add(OptionPropagationCatalog.effectiveSensitivity(contributor));
            contributorNames.add(contributor.getFullName());
        }

        String requiredCeiling;
        try {
            requiredCeiling = ctx.lattice().join(
                    PropagationOperation.PROPAGATION_OPERATION_INDEXING, fieldName, sensitivities);
        } catch (MetadataPropagationException e) {
            throw new IndexShapeException(shapeId, fieldName, e.getMessage(), e);
        }

        String effectiveSens = resolveEffectiveSensitivity(
                ctx, fieldName, shapeField.getSensitivity(), requiredCeiling, plan.derivedSource());

        boolean isDerived = plan.derivedSource()
                || shapeField.getPropagation() == PropagationClass.PROPAGATION_CLASS_DERIVED
                || contributorNames.size() > 1;
        PropagationClass effectiveClass = isDerived
                ? PropagationClass.PROPAGATION_CLASS_DERIVED
                : PropagationClass.PROPAGATION_CLASS_TRANSFERABLE;
        return new ResolvedFieldPolicy(
                effectiveClass, effectiveSens, isDerived, List.copyOf(contributorNames));
    }

    private static void verifyContributorForField(
            String shapeId,
            String fieldName,
            boolean allowContextualRebind,
            boolean targetIndexes,
            FieldDescriptor contributor) {
        verifyFieldNotProhibited(shapeId, fieldName, contributor);
        if (OptionPropagationCatalog.effectiveClassification(contributor)
                == PropagationClass.PROPAGATION_CLASS_CONTEXTUAL
                && !allowContextualRebind) {
            throw new IndexShapeException(
                    shapeId,
                    fieldName,
                    "Contextual source field '" + contributor.getFullName()
                            + "' requires allow_contextual_rebind=true on IndexShapeField '"
                            + fieldName + "'",
                    new MetadataPropagationException(
                            PropagationOperation.PROPAGATION_OPERATION_INDEXING,
                            contributor.getFullName(),
                            PropagationClass.PROPAGATION_CLASS_CONTEXTUAL,
                            "Contextual source field requires explicit rebind"));
        }
        if (targetIndexes) {
            verifySourceDoesNotRestrictIndexing(shapeId, fieldName, contributor);
        }
    }

    private static String resolveEffectiveSensitivity(
            PropagationContext ctx,
            String fieldName,
            String rawTargetSensitivity,
            String requiredCeiling,
            boolean derivedSource) {
        String declaredTargetSens = SensitivityLattice.normalize(rawTargetSensitivity);
        String effectiveSens;
        if (ctx.sensitivityMode() == IndexSensitivityMode.INDEX_SENSITIVITY_MODE_INHERIT
                && declaredTargetSens.isEmpty()) {
            effectiveSens = requiredCeiling;
        } else {
            if (!ctx.lattice().isAtLeastAsRestrictive(declaredTargetSens, requiredCeiling)) {
                throw new IndexShapeException(
                        ctx.shapeId(),
                        fieldName,
                        "Sensitivity downgrade on IndexShapeField '" + fieldName
                                + "': inputs require at least '" + requiredCeiling
                                + "', but field declares '"
                                + (declaredTargetSens.isEmpty() ? "unclassified" : declaredTargetSens)
                                + "'",
                        new MetadataPropagationException(
                                PropagationOperation.PROPAGATION_OPERATION_INDEXING,
                                fieldName,
                                derivedSource
                                        ? PropagationClass.PROPAGATION_CLASS_DERIVED
                                        : PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                                "Sensitivity downgrade"));
            }
            effectiveSens = declaredTargetSens;
        }
        if (!ctx.allowedSensitivities().isEmpty()
                && !effectiveSens.isEmpty()
                && !ctx.allowedSensitivities().contains(effectiveSens)) {
            throw new IndexShapeException(
                    ctx.shapeId(),
                    fieldName,
                    "Effective sensitivity '" + effectiveSens + "' on '" + fieldName
                            + "' is not permitted by allowed_sensitivities "
                            + ctx.allowedSensitivities());
        }
        return effectiveSens;
    }

    private static void verifySourceDoesNotRestrictIndexing(
            String shapeId, String fieldName, FieldDescriptor sourceField) {
        Optional<FieldIndexHint> sourceHint = readSourceIndexHint(sourceField);
        if (sourceHint.isEmpty()) {
            return;
        }
        FieldIndexHint hint = sourceHint.get();
        boolean restricts = hint.getType() == IndexFieldType.INDEX_FIELD_TYPE_SKIP
                || hint.getMapMode() == MapMode.MAP_MODE_SKIP
                || (hint.hasIndexed() && !hint.getIndexed());
        if (restricts) {
            throw new IndexShapeException(
                    shapeId,
                    fieldName,
                    "Source field '" + sourceField.getFullName()
                            + "' restricts indexing in its schema options, conflicting with"
                            + " IndexShapeField '" + fieldName + "'",
                    new MetadataPropagationException(
                            PropagationOperation.PROPAGATION_OPERATION_INDEXING,
                            sourceField.getFullName(),
                            PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                            "Conflicting indexing policy"));
        }
    }

    private static Optional<FieldIndexHint> readSourceIndexHint(FieldDescriptor field) {
        FieldOptions opts = field.getOptions();
        if (opts.hasExtension(IndexingHintsProto.index)) {
            return Optional.of(opts.getExtension(IndexingHintsProto.index));
        }
        if (!opts.getUnknownFields().hasField(IndexingHintsProto.index.getNumber())) {
            return Optional.empty();
        }
        try {
            return Optional.of(FieldOptions.parseFrom(opts.toByteString(), HINT_EXTENSIONS)
                    .getExtension(IndexingHintsProto.index));
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException(
                    "Malformed FieldIndexHint bytes on " + field.getFullName(), e);
        }
    }

    private static void verifyContributorsNotProhibited(
            String shapeId, String location, Collection<FieldDescriptor> fields) {
        for (FieldDescriptor field : fields) {
            verifyFieldNotProhibited(shapeId, location, field);
        }
    }

    private static void verifyFieldNotProhibited(
            String shapeId, String location, FieldDescriptor field) {
        try {
            MetadataPropagation.requireNotProhibited(
                    PropagationOperation.PROPAGATION_OPERATION_PROJECTION, field);
            MetadataPropagation.requireNotProhibited(
                    PropagationOperation.PROPAGATION_OPERATION_INDEXING, field);
        } catch (MetadataPropagationException e) {
            throw new IndexShapeException(shapeId, location, e.getMessage(), e);
        }
    }

    private static void requireIdCompatible(String shapeId, String location, TypedValuePlan plan) {
        if (plan.repeated() || plan.messageType() != null
                || plan.protoType() == FieldDescriptorProto.Type.TYPE_BYTES) {
            throw new IndexShapeException(
                    shapeId,
                    location,
                    "Identifier source '" + location
                            + "' must resolve to a singular scalar value");
        }
    }

    private static SensitivityLattice resolveLattice(IndexShape shape, Descriptor sourceDescriptor) {
        if (shape.hasMetadataPolicy()
                && shape.getMetadataPolicy().getSensitivityOrderCount() > 0) {
            return SensitivityLattice.of(shape.getMetadataPolicy().getSensitivityOrderList());
        }
        return MetadataPropagation.latticeFor(sourceDescriptor);
    }

    private static Set<String> normalizeAllowedSensitivities(IndexMetadataPolicy policy) {
        if (policy == null || policy.getAllowedSensitivitiesCount() == 0) {
            return Set.of();
        }
        Set<String> out = new LinkedHashSet<>();
        for (String raw : policy.getAllowedSensitivitiesList()) {
            String norm = SensitivityLattice.normalize(raw);
            if (!norm.isEmpty()) {
                out.add(norm);
            }
        }
        return Set.copyOf(out);
    }
}
