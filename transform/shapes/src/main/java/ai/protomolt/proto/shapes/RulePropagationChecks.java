package ai.protomolt.proto.shapes;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.cel.CelFieldReferences;
import ai.protomolt.proto.mapper.cel.CelMappingRule;
import ai.protomolt.proto.meta.MetadataPropagation;
import ai.protomolt.proto.meta.MetadataPropagationException;
import ai.protomolt.proto.meta.PropagationOperation;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import dev.cel.bundle.Cel;
import dev.cel.common.CelValidationResult;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Enforces {@link MetadataPropagation} rules over scoped and in-place text mapping rules,
 * CEL mapping rules, and boolean filter gates.
 */
final class RulePropagationChecks {

    record CheckScope(
            Map<String, Descriptor> sources,
            Descriptor target,
            boolean inPlace,
            Cel cel,
            PropagationOperation operation) {
    }

    private static final class WriteTracker {
        final Map<FieldDescriptor, List<FieldDescriptor>> contributors = new LinkedHashMap<>();
        final Map<FieldDescriptor, Integer> counts = new LinkedHashMap<>();

        void record(FieldDescriptor targetLeaf, List<FieldDescriptor> sourceFields) {
            counts.merge(targetLeaf, 1, Integer::sum);
            if (!sourceFields.isEmpty()) {
                contributors.computeIfAbsent(targetLeaf, k -> new ArrayList<>())
                        .addAll(sourceFields);
            }
        }
    }

    private RulePropagationChecks() {
    }

    static PropagationOperation operationFor(Map<String, Descriptor> sources, boolean inPlace) {
        return (!inPlace && sources.size() > 1)
                ? PropagationOperation.PROPAGATION_OPERATION_JOIN
                : PropagationOperation.PROPAGATION_OPERATION_PROJECTION;
    }

    static void requireValid(
            Map<String, Descriptor> sources,
            Descriptor target,
            boolean inPlace,
            List<String> rules,
            List<CelMappingRule> celRules) {
        CelEnvironmentFactory factory = CelEnvironmentFactory.builder();
        sources.forEach(factory::addMessageVar);
        if (!inPlace) {
            factory.addMessageVar("target", target);
        }
        CheckScope scope = new CheckScope(
                sources, target, inPlace, factory.build(), operationFor(sources, inPlace));

        WriteTracker tracker = new WriteTracker();
        for (String rule : rules) {
            verifyTextRuleOrThrow(scope, rule, tracker);
        }
        for (Map.Entry<FieldDescriptor, Integer> countEntry : tracker.counts.entrySet()) {
            if (countEntry.getValue() > 1) {
                FieldDescriptor targetLeaf = countEntry.getKey();
                List<FieldDescriptor> contribs =
                        tracker.contributors.getOrDefault(targetLeaf, List.of());
                if (!contribs.isEmpty()) {
                    MetadataPropagation.verifyDerivedToTarget(
                            scope.operation(), contribs, targetLeaf);
                }
            }
        }
        for (CelMappingRule celRule : celRules) {
            verifyCelRuleOrThrow(scope, celRule);
        }
    }

    static List<RuleChecker.Finding> check(
            CheckScope scope,
            List<String> rules,
            List<CelMappingRule> celRules,
            List<String> filters) {
        List<RuleChecker.Finding> findings = new ArrayList<>();
        WriteTracker tracker = new WriteTracker();
        Map<FieldDescriptor, Integer> lastRuleIndex = new LinkedHashMap<>();

        for (int i = 0; i < rules.size(); i++) {
            String rule = rules.get(i);
            try {
                FieldDescriptor targetLeaf = verifyTextRuleOrThrow(scope, rule, tracker);
                if (targetLeaf != null) {
                    lastRuleIndex.put(targetLeaf, i);
                }
            } catch (MetadataPropagationException e) {
                findings.add(new RuleChecker.Finding("rule", i, rule, e.getMessage()));
            }
        }
        for (Map.Entry<FieldDescriptor, Integer> countEntry : tracker.counts.entrySet()) {
            FieldDescriptor targetLeaf = countEntry.getKey();
            if (countEntry.getValue() > 1) {
                List<FieldDescriptor> contribs =
                        tracker.contributors.getOrDefault(targetLeaf, List.of());
                if (!contribs.isEmpty()) {
                    try {
                        MetadataPropagation.verifyDerivedToTarget(
                                scope.operation(), contribs, targetLeaf);
                    } catch (MetadataPropagationException e) {
                        int idx = lastRuleIndex.getOrDefault(targetLeaf, 0);
                        findings.add(new RuleChecker.Finding(
                                "rule", idx, rules.get(idx), e.getMessage()));
                    }
                }
            }
        }

        for (int i = 0; i < celRules.size(); i++) {
            CelMappingRule celRule = celRules.get(i);
            try {
                verifyCelRuleOrThrow(scope, celRule);
            } catch (MetadataPropagationException e) {
                findings.add(new RuleChecker.Finding(
                        "celRule", i, celRule.targetPath(), e.getMessage()));
            }
        }

        for (int i = 0; i < filters.size(); i++) {
            String filter = filters.get(i);
            try {
                verifyFilterOrThrow(scope, filter);
            } catch (MetadataPropagationException e) {
                findings.add(new RuleChecker.Finding("filter", i, filter, e.getMessage()));
            }
        }
        return findings;
    }

    private static FieldDescriptor verifyTextRuleOrThrow(
            CheckScope scope, String rule, WriteTracker tracker) {
        PropagationOperation op = scope.operation();
        String trimmed = rule.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.startsWith("-")) {
            Optional<List<FieldDescriptor>> cleared =
                    resolveChain(scope.target(), trimmed.substring(1).trim());
            cleared.ifPresent(chain ->
                    chain.forEach(step -> MetadataPropagation.requireNotProhibited(op, step)));
            return null;
        }
        boolean append = trimmed.contains("+=");
        String[] sides = ShapeText.sides(trimmed, append);
        if (sides.length != 2 || sides[0].isBlank() || sides[1].isBlank()) {
            return null;
        }
        Optional<List<FieldDescriptor>> targetChainOpt =
                resolveChain(scope.target(), sides[0].trim());
        if (targetChainOpt.isEmpty()) {
            return null;
        }
        List<FieldDescriptor> targetChain = targetChainOpt.get();
        for (FieldDescriptor step : targetChain) {
            MetadataPropagation.requireNotProhibited(op, step);
        }
        FieldDescriptor targetLeaf = targetChain.getLast();
        String rhs = sides[1].trim();
        if (Literals.isLiteral(rhs)) {
            tracker.record(targetLeaf, List.of());
            return targetLeaf;
        }

        if (!scope.inPlace() && rhs.indexOf('.') < 0) {
            Descriptor wholeSource = scope.sources().get(rhs);
            if (wholeSource != null) {
                verifyWholeMessageAssignment(op, wholeSource, targetLeaf);
                tracker.record(targetLeaf, wholeSource.getFields());
                return targetLeaf;
            }
        }

        Optional<List<FieldDescriptor>> sourceChainOpt = scope.inPlace()
                ? resolveChain(scope.sources().values().iterator().next(), rhs)
                : resolveScopedChain(scope.sources(), rhs);
        if (sourceChainOpt.isEmpty()) {
            return targetLeaf;
        }
        List<FieldDescriptor> sourceChain = sourceChainOpt.get();
        MetadataPropagation.verifyPathToTarget(op, sourceChain, targetLeaf);
        tracker.record(targetLeaf, List.of(sourceChain.getLast()));
        return targetLeaf;
    }

    private static void verifyWholeMessageAssignment(
            PropagationOperation op, Descriptor wholeSource, FieldDescriptor targetLeaf) {
        for (FieldDescriptor field : wholeSource.getFields()) {
            MetadataPropagation.requireNotProhibited(op, field);
        }
        if (targetLeaf.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                && targetLeaf.getMessageType().getFullName().equals(wholeSource.getFullName())) {
            return;
        }
        MetadataPropagation.verifyDerivedToTarget(op, wholeSource.getFields(), targetLeaf);
    }

    private static void verifyCelRuleOrThrow(CheckScope scope, CelMappingRule celRule) {
        PropagationOperation op = scope.operation();
        if (celRule.filterExpression() != null && !celRule.filterExpression().isBlank()) {
            verifyFilterOrThrow(scope, celRule.filterExpression());
        }
        Optional<List<FieldDescriptor>> targetChainOpt =
                resolveChain(scope.target(), celRule.targetPath());
        if (targetChainOpt.isPresent()) {
            List<FieldDescriptor> targetChain = targetChainOpt.get();
            for (FieldDescriptor step : targetChain) {
                MetadataPropagation.requireNotProhibited(op, step);
            }
            FieldDescriptor targetLeaf = targetChain.getLast();
            if (celRule.selectorExpression() != null
                    && !celRule.selectorExpression().isBlank()) {
                CelValidationResult compiled =
                        compileQuietly(scope.cel(), celRule.selectorExpression());
                if (compiled != null && !compiled.hasError()) {
                    Set<FieldDescriptor> contributors =
                            extractCelContributors(compiled, scope.sources());
                    MetadataPropagation.verifyDerivedToTarget(op, contributors, targetLeaf);
                }
            }
        }
        WriteTracker fbTracker = new WriteTracker();
        for (String fallback : celRule.textRuleFallback()) {
            verifyTextRuleOrThrow(scope, fallback, fbTracker);
        }
    }

    private static void verifyFilterOrThrow(CheckScope scope, String expression) {
        CelValidationResult compiled = compileQuietly(scope.cel(), expression);
        if (compiled == null || compiled.hasError()) {
            return;
        }
        Set<FieldDescriptor> referenced = extractCelContributors(compiled, scope.sources());
        for (FieldDescriptor field : referenced) {
            MetadataPropagation.requireNotProhibited(scope.operation(), field);
        }
    }

    private static Set<FieldDescriptor> extractCelContributors(
            CelValidationResult compiled, Map<String, Descriptor> sources) {
        CelFieldReferences.Analysis analysis;
        try {
            analysis = CelFieldReferences.analyze(compiled.getAst(), sources);
        } catch (Exception e) {
            return Set.of();
        }
        Set<FieldDescriptor> contributors = new LinkedHashSet<>(analysis.fields());
        for (String wholeVar : analysis.wholeMessageVariables()) {
            Descriptor root = sources.get(wholeVar);
            if (root != null) {
                contributors.addAll(root.getFields());
            }
        }
        return contributors;
    }

    private static CelValidationResult compileQuietly(Cel cel, String expression) {
        try {
            return cel.compile(expression);
        } catch (Exception e) {
            return null;
        }
    }

    private static Optional<List<FieldDescriptor>> resolveScopedChain(
            Map<String, Descriptor> sources, String path) {
        int dot = path.indexOf('.');
        if (dot < 0) {
            return Optional.empty();
        }
        Descriptor source = sources.get(path.substring(0, dot));
        if (source == null) {
            return Optional.empty();
        }
        return resolveChain(source, path.substring(dot + 1));
    }

    private static Optional<List<FieldDescriptor>> resolveChain(Descriptor root, String dotted) {
        if (dotted.isEmpty()) {
            return Optional.empty();
        }
        String[] segments = ShapeText.splitPath(dotted);
        if (segments.length == 0) {
            return Optional.empty();
        }
        Descriptor current = root;
        List<FieldDescriptor> chain = new ArrayList<>(segments.length);
        for (int i = 0; i < segments.length; i++) {
            String fullName = current.getFullName();
            if (fullName.equals("google.protobuf.Struct")
                    || fullName.equals("google.protobuf.Any")
                    || fullName.equals("google.protobuf.Value")) {
                return chain.isEmpty() ? Optional.empty() : Optional.of(List.copyOf(chain));
            }
            FieldDescriptor field = current.findFieldByName(segments[i]);
            if (field == null) {
                return Optional.empty();
            }
            chain.add(field);
            if (i == segments.length - 1 || field.isMapField()) {
                return Optional.of(List.copyOf(chain));
            }
            if (field.isRepeated() || field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                return Optional.empty();
            }
            current = field.getMessageType();
        }
        return Optional.of(List.copyOf(chain));
    }
}
