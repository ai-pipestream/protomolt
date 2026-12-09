package ai.protomolt.proto.projection;

import ai.protomolt.proto.cel.CelCompilationException;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.cel.CelFieldReferences;
import ai.protomolt.proto.meta.MetadataPropagation;
import ai.protomolt.proto.meta.MetadataPropagation.ResolvedFieldPolicy;
import ai.protomolt.proto.meta.MetadataPropagationException;
import ai.protomolt.proto.meta.OptionPropagationCatalog;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationOperation;
import ai.protomolt.proto.meta.SensitivityLattice;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Enforces {@link MetadataPropagation} rules ({@code TRANSFERABLE}, {@code CONTEXTUAL},
 * {@code DERIVED}, {@code PROHIBITED}) over {@link MessageProjection} path, CEL, and literal
 * rules for each concrete source descriptor.
 */
final class ProjectionPropagationChecks {

    private static final ExtensionRegistry EXTENSIONS = buildExtensions();

    private static ExtensionRegistry buildExtensions() {
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        ProjectionProto.registerAllExtensions(registry);
        return registry;
    }

    static MessageOptions messageOptions(Descriptor target) {
        MessageOptions options = target.getOptions();
        if (options.hasExtension(ProjectionProto.sources)) {
            return options;
        }
        try {
            return MessageOptions.parseFrom(options.toByteString(), EXTENSIONS);
        } catch (InvalidProtocolBufferException e) {
            return options;
        }
    }

    static FieldOptions fieldOptions(FieldDescriptor field) {
        FieldOptions options = field.getOptions();
        if (options.hasExtension(ProjectionProto.from)
                || options.hasExtension(ProjectionProto.defaultFrom)) {
            return options;
        }
        try {
            return FieldOptions.parseFrom(options.toByteString(), EXTENSIONS);
        } catch (InvalidProtocolBufferException e) {
            return options;
        }
    }

    interface RuleSpec {
        FieldDescriptor field();

        List<String> primaryPaths();

        String primaryCel();

        boolean primaryLiteral();

        List<String> fallbackPaths();

        String fallbackCel();

        boolean fallbackLiteral();

        boolean hasChildProjection();
    }

    private ProjectionPropagationChecks() {
    }

    static Map<String, ResolvedFieldPolicy> verifySource(
            Descriptor targetType,
            Descriptor sourceType,
            List<? extends RuleSpec> rules,
            Function<Descriptor, CelEvaluator> evaluatorLookup) {
        Map<String, ResolvedFieldPolicy> policies = new LinkedHashMap<>();
        try {
            for (RuleSpec rule : rules) {
                ResolvedFieldPolicy resolved = verifyFieldRule(
                        targetType, sourceType, rule, evaluatorLookup);
                if (resolved != null) {
                    policies.put(rule.field().getName(), resolved);
                }
            }
        } catch (MetadataPropagationException e) {
            throw new ProjectionException(
                    "Projection " + targetType.getFullName() + " from " + sourceType.getFullName()
                            + " violates metadata propagation policy: " + e.getMessage(),
                    e);
        }
        return Map.copyOf(policies);
    }

    private record BranchSpec(
            List<String> paths,
            String celExpression,
            boolean literal,
            boolean hasChildProjection) {
    }

    private static ResolvedFieldPolicy verifyFieldRule(
            Descriptor targetType,
            Descriptor sourceType,
            RuleSpec rule,
            Function<Descriptor, CelEvaluator> evaluatorLookup) {
        FieldDescriptor targetField = rule.field();
        MetadataPropagation.requireNotProhibited(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION, targetField);

        List<ResolvedFieldPolicy> branches = new ArrayList<>(2);
        verifyProvenanceBranch(
                sourceType,
                targetField,
                new BranchSpec(
                        rule.primaryPaths(),
                        rule.primaryCel(),
                        rule.primaryLiteral(),
                        rule.hasChildProjection()),
                evaluatorLookup)
                .ifPresent(branches::add);
        verifyProvenanceBranch(
                sourceType,
                targetField,
                new BranchSpec(
                        rule.fallbackPaths(),
                        rule.fallbackCel(),
                        rule.fallbackLiteral(),
                        rule.hasChildProjection()),
                evaluatorLookup)
                .ifPresent(branches::add);

        if (branches.isEmpty()) {
            return null;
        }
        if (branches.size() == 1) {
            return branches.getFirst();
        }
        return combineBranches(targetType, targetField, branches);
    }

    private static Optional<ResolvedFieldPolicy> verifyProvenanceBranch(
            Descriptor sourceType,
            FieldDescriptor targetField,
            BranchSpec branch,
            Function<Descriptor, CelEvaluator> evaluatorLookup) {
        if (!branch.paths().isEmpty()) {
            return verifyPathCandidates(
                    sourceType, targetField, branch.paths(), branch.hasChildProjection());
        }
        if (branch.celExpression() != null) {
            return verifyCelCandidate(
                    sourceType,
                    targetField,
                    branch.celExpression(),
                    branch.hasChildProjection(),
                    evaluatorLookup);
        }
        if (branch.literal()) {
            String targetSens = OptionPropagationCatalog.effectiveSensitivity(targetField);
            return Optional.of(new ResolvedFieldPolicy(
                    PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                    targetSens,
                    false,
                    List.of()));
        }
        return Optional.empty();
    }

    private static Optional<ResolvedFieldPolicy> verifyPathCandidates(
            Descriptor sourceType,
            FieldDescriptor targetField,
            List<String> paths,
            boolean hasChildProjection) {
        List<ResolvedFieldPolicy> resolvedPaths = new ArrayList<>();
        for (String path : paths) {
            Optional<List<FieldDescriptor>> chainOpt =
                    SourcePathSupport.resolveFieldChain(sourceType, path);
            if (chainOpt.isEmpty()) {
                continue;
            }
            List<FieldDescriptor> chain = chainOpt.get();
            if (hasChildProjection) {
                for (FieldDescriptor step : chain) {
                    MetadataPropagation.requireNotProhibited(
                            PropagationOperation.PROPAGATION_OPERATION_PROJECTION, step);
                }
                String targetSens = OptionPropagationCatalog.effectiveSensitivity(targetField);
                resolvedPaths.add(new ResolvedFieldPolicy(
                        PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                        targetSens,
                        false,
                        List.of(chain.getLast().getFullName())));
            } else {
                resolvedPaths.add(MetadataPropagation.verifyPathToTarget(
                        PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                        chain,
                        targetField));
            }
        }
        if (resolvedPaths.isEmpty()) {
            return Optional.empty();
        }
        if (resolvedPaths.size() == 1) {
            return Optional.of(resolvedPaths.getFirst());
        }
        return Optional.of(combineBranches(
                targetField.getContainingType(), targetField, resolvedPaths));
    }

    private static Optional<ResolvedFieldPolicy> verifyCelCandidate(
            Descriptor sourceType,
            FieldDescriptor targetField,
            String expression,
            boolean hasChildProjection,
            Function<Descriptor, CelEvaluator> evaluatorLookup) {
        CelFieldReferences.Analysis analysis;
        try {
            var ast = evaluatorLookup.apply(sourceType).ast(expression);
            analysis = CelFieldReferences.analyze(ast, Map.of("source", sourceType));
        } catch (CelCompilationException e) {
            return Optional.empty();
        }
        if (hasChildProjection) {
            for (FieldDescriptor ref : analysis.fields()) {
                MetadataPropagation.requireNotProhibited(
                        PropagationOperation.PROPAGATION_OPERATION_PROJECTION, ref);
            }
            return Optional.of(new ResolvedFieldPolicy(
                    PropagationClass.PROPAGATION_CLASS_DERIVED,
                    OptionPropagationCatalog.effectiveSensitivity(targetField),
                    true,
                    analysis.fields().stream().map(FieldDescriptor::getFullName).toList()));
        }
        Set<FieldDescriptor> contributors = new LinkedHashSet<>(analysis.fields());
        if (analysis.wholeMessageVariables().contains("source")) {
            contributors.addAll(sourceType.getFields());
        }
        return Optional.of(MetadataPropagation.verifyDerivedToTarget(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                contributors,
                targetField));
    }

    private static ResolvedFieldPolicy combineBranches(
            Descriptor targetType,
            FieldDescriptor targetField,
            List<ResolvedFieldPolicy> branches) {
        SensitivityLattice lattice = MetadataPropagation.latticeFor(targetType);
        List<String> sensitivities = new ArrayList<>(branches.size());
        Set<String> contributors = new LinkedHashSet<>();
        boolean anyDerived = false;
        for (ResolvedFieldPolicy branch : branches) {
            sensitivities.add(branch.effectiveSensitivity());
            contributors.addAll(branch.contributingFields());
            anyDerived |= branch.derived();
        }
        String ceiling = lattice.join(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                targetField.getFullName(),
                sensitivities);
        PropagationClass cls = anyDerived || branches.size() > 1
                ? PropagationClass.PROPAGATION_CLASS_DERIVED
                : PropagationClass.PROPAGATION_CLASS_TRANSFERABLE;
        return new ResolvedFieldPolicy(
                cls,
                ceiling,
                cls == PropagationClass.PROPAGATION_CLASS_DERIVED,
                List.copyOf(contributors));
    }
}
