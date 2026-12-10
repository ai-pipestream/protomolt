package ai.protomolt.proto.meta;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Shared fail-closed metadata propagation policy engine enforcing
 * {@link PropagationClass#PROPAGATION_CLASS_TRANSFERABLE},
 * {@link PropagationClass#PROPAGATION_CLASS_CONTEXTUAL},
 * {@link PropagationClass#PROPAGATION_CLASS_DERIVED}, and
 * {@link PropagationClass#PROPAGATION_CLASS_PROHIBITED} rules across projection, merge,
 * join, inference, fan-out, and indexing boundaries.
 */
@ApiStability(StabilityTier.STABLE)
public final class MetadataPropagation {

    /**
     * Resolved propagation outcome for one projected, derived, or carved target field.
     *
     * @param classification effective propagation class ({@code TRANSFERABLE} or {@code DERIVED})
     * @param effectiveSensitivity resolved sensitivity class (empty when unclassified)
     * @param derived whether the target value carries derived provenance
     * @param contributingFields fully-qualified names of contributing source fields
     */
    @ApiStability(StabilityTier.STABLE)
    public record ResolvedFieldPolicy(
            PropagationClass classification,
            String effectiveSensitivity,
            boolean derived,
            List<String> contributingFields) {

        /** Validates the resolved policy components. */
        public ResolvedFieldPolicy {
            Objects.requireNonNull(classification, "classification");
            effectiveSensitivity = SensitivityLattice.normalize(effectiveSensitivity);
            contributingFields = List.copyOf(Objects.requireNonNull(
                    contributingFields, "contributingFields"));
        }
    }

    private MetadataPropagation() {
    }

    /**
     * Resolves the sensitivity lattice governing {@code message}: uses its explicit
     * {@link MessagePropagation#getSensitivityOrderList()} when non-empty, otherwise
     * {@link SensitivityLattice#defaults()}.
     *
     * @param message descriptor to inspect (may be null)
     * @return the sensitivity lattice
     */
    public static SensitivityLattice latticeFor(Descriptor message) {
        if (message == null) {
            return SensitivityLattice.defaults();
        }
        return DescriptorMetadata.messagePropagation(message)
                .map(MessagePropagation::getSensitivityOrderList)
                .filter(order -> !order.isEmpty())
                .map(SensitivityLattice::of)
                .orElseGet(SensitivityLattice::defaults);
    }

    /**
     * Checks that {@code field} (and its containing message) is not {@code PROHIBITED}
     * from participating in {@code operation}.
     *
     * @param operation the operation boundary being crossed
     * @param field the field descriptor being read or written
     * @throws MetadataPropagationException if the field or its message prohibits {@code operation}
     */
    public static void requireNotProhibited(PropagationOperation operation, FieldDescriptor field) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(field, "field");
        if (operation == PropagationOperation.PROPAGATION_OPERATION_UNSPECIFIED
                || operation == PropagationOperation.UNRECOGNIZED) {
            throw new IllegalArgumentException("PropagationOperation must be a concrete operation");
        }
        Descriptor containing = field.getContainingType();
        if (containing != null) {
            requireMessageNotProhibited(operation, containing, field.getFullName());
        }
        Optional<FieldPropagation> fieldProp = DescriptorMetadata.fieldPropagation(field);
        if (fieldProp.isPresent()) {
            FieldPropagation fp = fieldProp.get();
            List<PropagationOperation> blocked = fp.getProhibitedOperationsList();
            if (fp.getClassification() == PropagationClass.PROPAGATION_CLASS_PROHIBITED
                    && (blocked.isEmpty() || blocked.contains(operation))) {
                throw new MetadataPropagationException(
                        operation,
                        field.getFullName(),
                        PropagationClass.PROPAGATION_CLASS_PROHIBITED,
                        "Field '" + field.getFullName() + "' is PROHIBITED for " + operation);
            }
            if (blocked.contains(operation)) {
                throw new MetadataPropagationException(
                        operation,
                        field.getFullName(),
                        OptionPropagationCatalog.effectiveClassification(field),
                        "Field '" + field.getFullName()
                                + "' explicitly prohibits operation " + operation);
            }
        }
        if (containing != null
                && OptionPropagationCatalog.effectiveClassification(field)
                        == PropagationClass.PROPAGATION_CLASS_PROHIBITED) {
            throw new MetadataPropagationException(
                    operation,
                    field.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_PROHIBITED,
                    "Field '" + field.getFullName()
                            + "' inherits PROHIBITED classification for " + operation);
        }
    }

    /**
     * Verifies a one-to-one path traversal ({@code sourceChain} ending at the leaf source field)
     * into {@code target} across {@code operation}.
     *
     * @param operation governed operation boundary
     * @param sourceChain traversed source field descriptors from root to leaf (non-empty)
     * @param target destination field descriptor
     * @return the resolved policy for {@code target}
     * @throws MetadataPropagationException on prohibited, unbound contextual, sensitivity
     *         downgrade, or conflicting validation/indexing policy
     */
    public static ResolvedFieldPolicy verifyPathToTarget(
            PropagationOperation operation,
            List<FieldDescriptor> sourceChain,
            FieldDescriptor target) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(sourceChain, "sourceChain");
        Objects.requireNonNull(target, "target");
        if (sourceChain.isEmpty()) {
            throw new IllegalArgumentException("sourceChain must not be empty");
        }
        requireNotProhibited(operation, target);
        SensitivityLattice lattice = latticeFor(target.getContainingType());
        List<String> chainSensitivities = new ArrayList<>(sourceChain.size());
        List<String> contributors = new ArrayList<>(sourceChain.size());
        for (FieldDescriptor step : sourceChain) {
            requireNotProhibited(operation, step);
            verifyContextualBoundary(operation, step, target);
            chainSensitivities.add(OptionPropagationCatalog.effectiveSensitivity(step));
            contributors.add(step.getFullName());
        }

        FieldDescriptor leaf = sourceChain.getLast();
        String requiredSensitivity = lattice.join(operation, target.getFullName(), chainSensitivities);
        String targetSensitivity = OptionPropagationCatalog.effectiveSensitivity(target);
        if (!lattice.isAtLeastAsRestrictive(targetSensitivity, requiredSensitivity)) {
            throw new MetadataPropagationException(
                    operation,
                    target.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                    "Sensitivity downgrade on " + operation + " from '" + leaf.getFullName()
                            + "' ('" + requiredSensitivity + "') to '" + target.getFullName()
                            + "' ('" + (targetSensitivity.isEmpty() ? "unclassified" : targetSensitivity)
                            + "')");
        }

        boolean explicitTransferable = DescriptorMetadata.fieldPropagation(leaf)
                .map(fp -> fp.getClassification() == PropagationClass.PROPAGATION_CLASS_TRANSFERABLE)
                .orElse(false);
        FieldPolicyComparison.verifyOneToOneValidation(operation, leaf, target, explicitTransferable);
        FieldPolicyComparison.verifyOneToOneIndexing(operation, leaf, target);

        boolean derived = isTargetDerived(target);
        PropagationClass effectiveClass = derived
                ? PropagationClass.PROPAGATION_CLASS_DERIVED
                : PropagationClass.PROPAGATION_CLASS_TRANSFERABLE;
        return new ResolvedFieldPolicy(
                effectiveClass,
                targetSensitivity.isEmpty() ? requiredSensitivity : targetSensitivity,
                derived,
                List.of(leaf.getFullName()));
    }

    /**
     * Verifies a {@code DERIVED} computation (CEL expression, multi-rule join, or aggregation)
     * reading {@code contributingSources} and writing {@code target}.
     *
     * @param operation governed operation boundary
     * @param contributingSources all source fields contributing to the derived value
     * @param target destination field descriptor
     * @return the resolved {@code DERIVED} policy including the lattice-joined sensitivity ceiling
     * @throws MetadataPropagationException on prohibited source, unbound contextual source,
     *         incomparable input sensitivities, or target sensitivity downgrade
     */
    public static ResolvedFieldPolicy verifyDerivedToTarget(
            PropagationOperation operation,
            Collection<FieldDescriptor> contributingSources,
            FieldDescriptor target) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(contributingSources, "contributingSources");
        Objects.requireNonNull(target, "target");
        requireNotProhibited(operation, target);

        SensitivityLattice lattice = latticeFor(target.getContainingType());
        List<String> sensitivities = new ArrayList<>(contributingSources.size());
        Set<String> contributorNames = new LinkedHashSet<>();
        for (FieldDescriptor source : contributingSources) {
            requireNotProhibited(operation, source);
            verifyContextualBoundary(operation, source, target);
            sensitivities.add(OptionPropagationCatalog.effectiveSensitivity(source));
            contributorNames.add(source.getFullName());
        }

        String ceiling = lattice.join(operation, target.getFullName(), sensitivities);
        String targetSensitivity = OptionPropagationCatalog.effectiveSensitivity(target);
        if (!lattice.isAtLeastAsRestrictive(targetSensitivity, ceiling)) {
            throw new MetadataPropagationException(
                    operation,
                    target.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_DERIVED,
                    "Derived target '" + target.getFullName() + "' ('"
                            + (targetSensitivity.isEmpty() ? "unclassified" : targetSensitivity)
                            + "') cannot hold derived sensitivity ceiling '" + ceiling
                            + "' from inputs " + contributorNames);
        }
        return new ResolvedFieldPolicy(
                PropagationClass.PROPAGATION_CLASS_DERIVED,
                targetSensitivity.isEmpty() ? ceiling : targetSensitivity,
                true,
                List.copyOf(contributorNames));
    }

    /**
     * Synthesizes {@link FieldOptions} for a single-origin field in a synthesized projection
     * or merged schema, rejecting prohibited or unbound contextual fields and carrying only
     * {@code TRANSFERABLE} options.
     *
     * @param operation {@code PROJECTION} or {@code MERGE}
     * @param origin the source field descriptor
     * @return transferable field options for the synthesized field
     */
    public static FieldOptions synthesizeSingleOriginOptions(
            PropagationOperation operation, FieldDescriptor origin) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(origin, "origin");
        requireNotProhibited(operation, origin);
        if (OptionPropagationCatalog.effectiveClassification(origin)
                == PropagationClass.PROPAGATION_CLASS_CONTEXTUAL) {
            throw new MetadataPropagationException(
                    operation,
                    origin.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_CONTEXTUAL,
                    "Contextual field '" + origin.getFullName()
                            + "' cannot be synthesized into a derived schema without an authored"
                            + " target field declaring allow_contextual_rebind");
        }
        return OptionPropagationCatalog.transferableFieldOptions(origin);
    }

    /**
     * Verifies and synthesizes {@link FieldOptions} for a coalesced {@code MERGE} field combining
     * two or more origin fields: enforces {@code PROHIBITED} and {@code CONTEXTUAL} gates, rejects
     * conflicting validation or indexing policies, computes the {@code DERIVED} sensitivity
     * lattice ceiling across all origins, and stamps derived provenance.
     *
     * @param targetFieldName name of the coalesced field in the merged schema
     * @param origins contributing origin field descriptors (2 or more)
     * @return synthesized {@code DERIVED} field options carrying the ceiling sensitivity and
     *         agreed validation/indexing rules
     */
    public static FieldOptions synthesizeCoalescedMergeOptions(
            String targetFieldName, List<FieldDescriptor> origins) {
        Objects.requireNonNull(targetFieldName, "targetFieldName");
        Objects.requireNonNull(origins, "origins");
        if (origins.size() < 2) {
            throw new IllegalArgumentException("Coalesced merge requires at least two origins");
        }
        List<String> sensitivities = new ArrayList<>(origins.size());
        for (FieldDescriptor origin : origins) {
            requireNotProhibited(PropagationOperation.PROPAGATION_OPERATION_MERGE, origin);
            if (OptionPropagationCatalog.effectiveClassification(origin)
                    == PropagationClass.PROPAGATION_CLASS_CONTEXTUAL) {
                throw new MetadataPropagationException(
                        PropagationOperation.PROPAGATION_OPERATION_MERGE,
                        origin.getFullName(),
                        PropagationClass.PROPAGATION_CLASS_CONTEXTUAL,
                        "Contextual field '" + origin.getFullName()
                                + "' cannot coalesce into merged field '" + targetFieldName + "'");
            }
            sensitivities.add(OptionPropagationCatalog.effectiveSensitivity(origin));
        }

        FieldPolicyComparison.verifyCoalescedValidation(targetFieldName, origins);
        FieldPolicyComparison.verifyCoalescedIndexing(targetFieldName, origins);

        String ceiling = SensitivityLattice.defaults().join(
                PropagationOperation.PROPAGATION_OPERATION_MERGE, targetFieldName, sensitivities);
        FieldOptions base = OptionPropagationCatalog.transferableFieldOptions(origins.getFirst());
        FieldOptions.Builder out = base.toBuilder();
        FieldMeta existingMeta = out.hasExtension(MetadataProto.field)
                ? out.getExtension(MetadataProto.field)
                : FieldMeta.getDefaultInstance();
        FieldMeta.Builder metaBuilder = existingMeta.toBuilder();
        if (!ceiling.isEmpty()) {
            metaBuilder.setSensitivity(ceiling);
        }
        FieldMeta builtMeta = metaBuilder.build();
        if (!builtMeta.equals(FieldMeta.getDefaultInstance())) {
            out.setExtension(MetadataProto.field, builtMeta);
        }
        out.setExtension(
                PropagationProto.fieldPropagation,
                FieldPropagation.newBuilder()
                        .setClassification(PropagationClass.PROPAGATION_CLASS_DERIVED)
                        .setDerivedOutput(true)
                        .build());
        return out.build();
    }

    /**
     * Verifies grounded structured LLM inference: checks that no field on {@code groundingType}
     * (transitively) is {@code PROHIBITED} for {@code INFERENCE} or unbound {@code CONTEXTUAL},
     * computes the {@code DERIVED} sensitivity ceiling of the grounding inputs, and ensures
     * every output field of {@code targetType} preserves at least that sensitivity ceiling.
     *
     * @param groundingType descriptor of the grounding message sent to the model
     * @param targetType descriptor of the structured output form filled by the model
     * @throws MetadataPropagationException if grounding is prohibited, contextual without rebind,
     *         or exceeds the target form's sensitivity ceiling
     */
    public static void verifyInferenceGrounding(Descriptor groundingType, Descriptor targetType) {
        Objects.requireNonNull(groundingType, "groundingType");
        Objects.requireNonNull(targetType, "targetType");
        requireMessageNotProhibited(
                PropagationOperation.PROPAGATION_OPERATION_INFERENCE,
                targetType,
                targetType.getFullName());

        List<FieldDescriptor> groundingFields = new ArrayList<>();
        collectReachableFields(groundingType, groundingFields, new HashSet<>());
        requireMessageNotProhibited(
                PropagationOperation.PROPAGATION_OPERATION_INFERENCE,
                groundingType,
                groundingType.getFullName());

        List<String> sensitivities = new ArrayList<>();
        String msgSens = OptionPropagationCatalog.effectiveMessageSensitivity(groundingType);
        if (!msgSens.isEmpty()) {
            sensitivities.add(msgSens);
        }
        boolean targetAllowsAllContextual = targetType.getFields().stream()
                .allMatch(f -> allowsContextualFrom(f, groundingType.getFullName(), ""));
        for (FieldDescriptor field : groundingFields) {
            requireNotProhibited(PropagationOperation.PROPAGATION_OPERATION_INFERENCE, field);
            if (OptionPropagationCatalog.effectiveClassification(field)
                    == PropagationClass.PROPAGATION_CLASS_CONTEXTUAL
                    && !groundingType.getFullName().equals(targetType.getFullName())
                    && (targetType.getFields().isEmpty() || !targetAllowsAllContextual)) {
                throw new MetadataPropagationException(
                        PropagationOperation.PROPAGATION_OPERATION_INFERENCE,
                        field.getFullName(),
                        PropagationClass.PROPAGATION_CLASS_CONTEXTUAL,
                        "Contextual grounding field '" + field.getFullName()
                                + "' cannot ground '" + targetType.getFullName()
                                + "' without explicit contextual rebind on the target");
            }
            sensitivities.add(OptionPropagationCatalog.effectiveSensitivity(field));
        }

        SensitivityLattice lattice = latticeFor(targetType);
        String ceiling = lattice.join(
                PropagationOperation.PROPAGATION_OPERATION_INFERENCE,
                targetType.getFullName(),
                sensitivities);
        if (ceiling.isEmpty()) {
            return;
        }
        String targetMessageSensitivity = OptionPropagationCatalog.effectiveMessageSensitivity(targetType);
        if (lattice.isAtLeastAsRestrictive(targetMessageSensitivity, ceiling)) {
            return;
        }
        if (targetType.getFields().isEmpty()) {
            throw new MetadataPropagationException(
                    PropagationOperation.PROPAGATION_OPERATION_INFERENCE,
                    targetType.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_DERIVED,
                    "Structured inference target '" + targetType.getFullName()
                            + "' cannot hold grounding sensitivity ceiling '" + ceiling + "'");
        }
        for (FieldDescriptor outField : targetType.getFields()) {
            String fieldSens = OptionPropagationCatalog.effectiveSensitivity(outField);
            if (!lattice.isAtLeastAsRestrictive(fieldSens, ceiling)) {
                throw new MetadataPropagationException(
                        PropagationOperation.PROPAGATION_OPERATION_INFERENCE,
                        outField.getFullName(),
                        PropagationClass.PROPAGATION_CLASS_DERIVED,
                        "Structured inference output field '" + outField.getFullName()
                                + "' ('" + (fieldSens.isEmpty() ? "unclassified" : fieldSens)
                                + "') downgrades grounding sensitivity ceiling '" + ceiling + "'");
            }
        }
    }

    /**
     * Verifies fan-out / unnest / collect propagation across repeated items and collected branch
     * outputs.
     *
     * @param itemsChain traversed fields along the fan-out {@code items} path (may be empty if
     *        already resolved separately)
     * @param itemType element message descriptor iterated by the fan-out
     * @param branchOutputType output descriptor of each branch (may be null for unnest)
     * @param collectIntoField repeated target field receiving branch outputs (may be null for unnest)
     */
    public static void verifyFanOut(
            List<FieldDescriptor> itemsChain,
            Descriptor itemType,
            Descriptor branchOutputType,
            FieldDescriptor collectIntoField) {
        Objects.requireNonNull(itemsChain, "itemsChain");
        for (FieldDescriptor step : itemsChain) {
            requireNotProhibited(PropagationOperation.PROPAGATION_OPERATION_FAN_OUT, step);
            if (OptionPropagationCatalog.effectiveClassification(step)
                    == PropagationClass.PROPAGATION_CLASS_CONTEXTUAL
                    && collectIntoField != null
                    && !allowsContextualFrom(
                            collectIntoField,
                            step.getContainingType().getFullName(),
                            step.getFullName())) {
                throw new MetadataPropagationException(
                        PropagationOperation.PROPAGATION_OPERATION_FAN_OUT,
                        step.getFullName(),
                        PropagationClass.PROPAGATION_CLASS_CONTEXTUAL,
                        "Contextual repeated field '" + step.getFullName()
                                + "' cannot fan out into '" + collectIntoField.getFullName()
                                + "' without explicit contextual rebind");
            }
        }
        if (itemType != null) {
            verifyTypeNotProhibitedForFanOut(itemType);
        }
        if (branchOutputType != null && collectIntoField != null) {
            requireNotProhibited(PropagationOperation.PROPAGATION_OPERATION_FAN_OUT, collectIntoField);
            verifyTypeNotProhibitedForFanOut(branchOutputType);
            String branchMsgSens = OptionPropagationCatalog.effectiveMessageSensitivity(branchOutputType);
            if (!branchMsgSens.isEmpty()) {
                String collectSens = OptionPropagationCatalog.effectiveSensitivity(collectIntoField);
                SensitivityLattice lattice = latticeFor(collectIntoField.getContainingType());
                if (!lattice.isAtLeastAsRestrictive(collectSens, branchMsgSens)) {
                    throw new MetadataPropagationException(
                            PropagationOperation.PROPAGATION_OPERATION_FAN_OUT,
                            collectIntoField.getFullName(),
                            PropagationClass.PROPAGATION_CLASS_DERIVED,
                            "Fan-out collect field '" + collectIntoField.getFullName()
                                    + "' ('" + (collectSens.isEmpty() ? "unclassified" : collectSens)
                                    + "') downgrades branch output sensitivity '" + branchMsgSens + "'");
                }
            }
        }
    }

    /**
     * Verifies that a field chain being mapped for search indexing does not violate
     * {@code PROHIBITED} indexing rules or override a schema-declared indexing restriction,
     * and returns the effective lattice-joined sensitivity across the ancestor chain.
     *
     * @param fieldChain traversed field descriptors from root message to indexed field
     * @param resolvedIndexesField whether the resolved hint will index or store this field
     *        (i.e. not {@code SKIP})
     * @return the effective sensitivity class for the mapped index field
     * @throws MetadataPropagationException if indexing is prohibited or conflicts with
     *         the schema's declared indexing restriction
     */
    public static String verifyAndResolveIndexingSensitivity(
            List<FieldDescriptor> fieldChain,
            boolean resolvedIndexesField) {
        Objects.requireNonNull(fieldChain, "fieldChain");
        if (fieldChain.isEmpty()) {
            throw new IllegalArgumentException("fieldChain must not be empty");
        }
        FieldDescriptor leaf = fieldChain.getLast();
        String dottedPath = fieldChain.stream().map(FieldDescriptor::getName)
                .reduce((a, b) -> a + "." + b).orElse(leaf.getName());
        if (resolvedIndexesField) {
            for (FieldDescriptor step : fieldChain) {
                requireNotProhibited(PropagationOperation.PROPAGATION_OPERATION_INDEXING, step);
            }
            Optional<FieldPolicyComparison.IndexHintSummary> declaredHint =
                    FieldPolicyComparison.readIndexHint(leaf);
            if (declaredHint.isPresent() && declaredHint.get().isSkip()) {
                throw new MetadataPropagationException(
                        PropagationOperation.PROPAGATION_OPERATION_INDEXING,
                        dottedPath,
                        PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                        "Schema declares INDEX_FIELD_TYPE_SKIP / MAP_MODE_SKIP on '"
                                + leaf.getFullName()
                                + "', but resolved mapping attempts to index '" + dottedPath + "'");
            }
        }
        SensitivityLattice lattice = latticeFor(fieldChain.getFirst().getContainingType());
        List<String> chainSensitivities = new ArrayList<>(fieldChain.size());
        for (FieldDescriptor step : fieldChain) {
            chainSensitivities.add(OptionPropagationCatalog.effectiveSensitivity(step));
        }
        return lattice.join(
                PropagationOperation.PROPAGATION_OPERATION_INDEXING,
                dottedPath,
                chainSensitivities);
    }

    private static void verifyTypeNotProhibitedForFanOut(Descriptor type) {
        requireMessageNotProhibited(
                PropagationOperation.PROPAGATION_OPERATION_FAN_OUT, type, type.getFullName());
        List<FieldDescriptor> fields = new ArrayList<>();
        collectReachableFields(type, fields, new HashSet<>());
        for (FieldDescriptor field : fields) {
            requireNotProhibited(PropagationOperation.PROPAGATION_OPERATION_FAN_OUT, field);
        }
    }

    private static void collectReachableFields(
            Descriptor type, List<FieldDescriptor> out, Set<String> visited) {
        if (!visited.add(type.getFullName())) {
            return;
        }
        for (FieldDescriptor field : type.getFields()) {
            out.add(field);
            if (field.isMapField()) {
                FieldDescriptor valField = field.getMessageType().findFieldByNumber(2);
                if (valField != null && valField.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                    collectReachableFields(valField.getMessageType(), out, visited);
                }
            } else if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                collectReachableFields(field.getMessageType(), out, visited);
            }
        }
    }

    private static void requireMessageNotProhibited(
            PropagationOperation operation, Descriptor message, String subjectPath) {
        Optional<MessagePropagation> msgProp = DescriptorMetadata.messagePropagation(message);
        if (msgProp.isEmpty()) {
            return;
        }
        MessagePropagation mp = msgProp.get();
        if (mp.getProhibitedOperationsList().contains(operation)) {
            throw new MetadataPropagationException(
                    operation,
                    subjectPath,
                    PropagationClass.PROPAGATION_CLASS_PROHIBITED,
                    "Message '" + message.getFullName() + "' prohibits operation " + operation);
        }
    }

    private static void verifyContextualBoundary(
            PropagationOperation operation, FieldDescriptor source, FieldDescriptor target) {
        if (OptionPropagationCatalog.effectiveClassification(source)
                != PropagationClass.PROPAGATION_CLASS_CONTEXTUAL) {
            return;
        }
        String sourceMessageName = source.getContainingType().getFullName();
        String targetMessageName = target.getContainingType().getFullName();
        if (sourceMessageName.equals(targetMessageName)) {
            return;
        }
        if (allowsContextualFrom(target, sourceMessageName, source.getFullName())) {
            return;
        }
        throw new MetadataPropagationException(
                operation,
                target.getFullName(),
                PropagationClass.PROPAGATION_CLASS_CONTEXTUAL,
                "Contextual field '" + source.getFullName()
                        + "' is bound to '" + sourceMessageName
                        + "' and cannot propagate to '" + target.getFullName()
                        + "' without allow_contextual_rebind or contextual_sources");
    }

    private static boolean allowsContextualFrom(
            FieldDescriptor target, String sourceMessageFullName, String sourceFieldFullName) {
        return DescriptorMetadata.fieldPropagation(target)
                .map(fp -> fp.getAllowContextualRebind()
                        || fp.getContextualSourcesList().contains(sourceMessageFullName)
                        || (!sourceFieldFullName.isEmpty()
                                && fp.getContextualSourcesList().contains(sourceFieldFullName)))
                .orElse(false);
    }

    private static boolean isTargetDerived(FieldDescriptor target) {
        return DescriptorMetadata.fieldPropagation(target)
                .map(fp -> fp.getDerivedOutput()
                        || fp.getClassification() == PropagationClass.PROPAGATION_CLASS_DERIVED)
                .orElse(false);
    }
}
