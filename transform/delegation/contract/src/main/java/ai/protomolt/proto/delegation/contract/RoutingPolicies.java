package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingOffer;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import dev.cel.bundle.Cel;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.CelContainer;
import dev.cel.common.CelValidationResult;
import dev.cel.common.types.SimpleType;
import dev.cel.runtime.CelEvaluationException;
import dev.cel.runtime.CelRuntime;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Compiles and type-checks {@link RoutingPolicy} definitions against the typed
 * {@link RoutingOffer} ({@code offer}) and {@link ModelProfile} ({@code profile}) protobuf
 * descriptors using the shared CEL compiler.
 */
public final class RoutingPolicies {

    private static final String DELEGATION_PACKAGE = "ai.protomolt.proto.delegation.v1";
    private static final ProtoValidator VALIDATOR = ProtoValidator.create();
    private static final Cel CEL = CelEnvironmentFactory.builder()
            .addMessageVar("offer", RoutingOffer.getDescriptor())
            .addMessageVar("profile", ModelProfile.getDescriptor())
            .addVar("NONE", SimpleType.INT)
            .addVar("PROMPTED", SimpleType.INT)
            .addVar("ENFORCED", SimpleType.INT)
            .addVar("FAST", SimpleType.INT)
            .addVar("STANDARD", SimpleType.INT)
            .addVar("DEEP", SimpleType.INT)
            .advisoryBuilder()
            .setContainer(CelContainer.ofName(DELEGATION_PACKAGE))
            .build();

    private static final Map<String, Object> ENUM_CONSTANTS = Map.of(
            "NONE", (long) StructuredOutput.STRUCTURED_OUTPUT_NONE_VALUE,
            "PROMPTED", (long) StructuredOutput.STRUCTURED_OUTPUT_PROMPTED_VALUE,
            "ENFORCED", (long) StructuredOutput.STRUCTURED_OUTPUT_ENFORCED_VALUE,
            "FAST", (long) LatencyClass.LATENCY_CLASS_FAST_VALUE,
            "STANDARD", (long) LatencyClass.LATENCY_CLASS_STANDARD_VALUE,
            "DEEP", (long) LatencyClass.LATENCY_CLASS_DEEP_VALUE);

    private static final CompiledPolicy EMPTY = compile(RoutingPolicy.getDefaultInstance());

    private RoutingPolicies() {
    }

    /** Returns an empty compiled policy that filters nothing and adds zero weights. */
    public static CompiledPolicy empty() {
        return EMPTY;
    }

    /** Returns the shared typed CEL environment used to compile and evaluate routing rules. */
    public static Cel celEnvironment() {
        return CEL;
    }

    /**
     * Validates and compiles {@code policy}, failing fast if any rule violates schema bounds,
     * references an undeclared field on {@code offer} or {@code profile}, or returns a
     * non-boolean CEL type.
     */
    public static CompiledPolicy compile(RoutingPolicy policy) {
        Objects.requireNonNull(policy, "policy");
        DelegationValidation.validate(policy);
        ValidationResult validated = VALIDATOR.validate(policy);
        if (!validated.valid()) {
            throw new IllegalArgumentException("invalid routing policy: "
                    + validated.violations().stream()
                    .map(v -> v.path() + ": " + v.message())
                    .collect(Collectors.joining("; ")));
        }
        List<CompiledRule> compiledRules = new ArrayList<>(policy.getRulesCount());
        for (int i = 0; i < policy.getRulesCount(); i++) {
            RoutingRule rule = policy.getRules(i);
            compiledRules.add(compileRule(rule, i));
        }
        return new CompiledPolicy(policy, List.copyOf(compiledRules));
    }

    private static CompiledRule compileRule(RoutingRule rule, int index) {
        CelValidationResult check = CEL.compile(rule.getWhen());
        if (check.hasError()) {
            throw new IllegalArgumentException("rules[" + index + "] (" + rule.getId()
                    + "): invalid CEL predicate: " + check.getErrorString());
        }
        CelAbstractSyntaxTree ast;
        CelRuntime.Program program;
        try {
            ast = check.getAst();
            if (!SimpleType.BOOL.equals(ast.getResultType())) {
                throw new IllegalArgumentException("rules[" + index + "] (" + rule.getId()
                        + "): CEL predicate must return bool, got " + ast.getResultType());
            }
            program = CEL.createProgram(ast);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("rules[" + index + "] (" + rule.getId()
                    + "): failed to compile CEL predicate: " + e.getMessage(), e);
        }
        String reason = rule.getMessage().isBlank()
                ? "rule '" + rule.getId() + "' filtered profile"
                : rule.getMessage();
        return new CompiledRule(
                rule.getId(), rule.getAction(), rule.getWeight(), reason, program);
    }

    /** One compiled, type-checked routing rule ready for repeated evaluation. */
    public static final class CompiledRule {
        private final String id;
        private final RoutingAction action;
        private final double weight;
        private final String reason;
        private final CelRuntime.Program program;

        private CompiledRule(String id, RoutingAction action, double weight, String reason,
                             CelRuntime.Program program) {
            this.id = id;
            this.action = action;
            this.weight = weight;
            this.reason = reason;
            this.program = program;
        }

        public String id() {
            return id;
        }

        public RoutingAction action() {
            return action;
        }

        public double weight() {
            return weight;
        }

        public String reason() {
            return reason;
        }

        boolean matches(RoutingOffer offer, ModelProfile profile) {
            Map<String, Object> bindings = new HashMap<>(ENUM_CONSTANTS.size() + 2);
            bindings.putAll(ENUM_CONSTANTS);
            bindings.put("offer", offer);
            bindings.put("profile", profile);
            Object evaluated;
            try {
                evaluated = program.eval(bindings);
            } catch (CelEvaluationException e) {
                throw new IllegalStateException(
                        "routing rule '" + id + "' evaluation failed: " + e.getMessage(), e);
            }
            if (evaluated instanceof Boolean verdict) {
                return verdict;
            }
            throw new IllegalStateException(
                    "routing rule '" + id + "' did not return a boolean");
        }
    }

    /** Immutable precompiled representation of a validated {@link RoutingPolicy}. */
    public record CompiledPolicy(RoutingPolicy source, List<CompiledRule> rules) {
        public CompiledPolicy {
            Objects.requireNonNull(source, "source");
            rules = List.copyOf(Objects.requireNonNull(rules, "rules"));
        }
    }
}
