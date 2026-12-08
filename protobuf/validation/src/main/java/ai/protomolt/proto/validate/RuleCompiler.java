package ai.protomolt.proto.validate;

import ai.protomolt.proto.cel.CelCompilationException;
import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.cel.CelEvaluationException;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.validate.cel.ValidationCelFunctions;
import ai.protomolt.proto.validate.model.CelConstraint;
import ai.protomolt.proto.validate.model.FieldConstraints;
import ai.protomolt.proto.validate.model.MessageConstraints;
import ai.protomolt.proto.validate.model.RepeatedConstraints;
import ai.protomolt.proto.validate.spi.ValidationRuleSource;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import dev.cel.bundle.Cel;
import dev.cel.common.CelValidationException;
import dev.cel.common.types.CelKind;
import dev.cel.common.types.CelType;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Translates, eagerly compiles, and caches field- and message-level validation rules per
 * {@link Descriptor}, and prepares bounded schema closures ahead of validation.
 *
 * <p>Regex patterns and CEL programs compile eagerly when a descriptor's rules are assembled,
 * surfacing malformed rules as {@link RuleCompilationException} regardless of which fields a
 * candidate message populates. Caches use a fixed clear-on-threshold bound so dynamically built
 * descriptor sets cannot grow memory without limit.
 */
final class RuleCompiler {

    // Clear-on-threshold bound: wiped and repopulated on demand to stay thread-safe and
    // dependency-free while preventing unbounded growth across dynamically generated types.
    private static final int MAX_CACHED_TYPES = 256;
    private static final String THIS_VAR = "this";
    private static final String NOW_VAR = "now";
    private static final String RULE_VAR = "rule";
    private static final String MAP_VALUE_FIELD = "value";

    /**
     * A CEL environment paired with its evaluator. The raw {@link Cel} handle enables static
     * checks (compile errors, result type) when built internally; it is null for caller-supplied
     * evaluators, where compilation is triggered through the evaluator.
     */
    private record CelHandle(Cel cel, CelEvaluator evaluator) {
    }

    /**
     * The translated and eagerly compiled rules for one message type: per-field constraints from
     * every source, non-empty message-level constraints, and field names governed by a
     * message-level oneof rule.
     */
    record CompiledRules(
            Map<FieldDescriptor, List<FieldConstraints>> fields,
            List<MessageConstraints> messages,
            Set<String> oneofMembers) {
    }

    private final CelHandle fieldCel;
    private final List<ValidationRuleSource> sources;
    // Message-level CEL types `this` as the message under validation so nested messages see their
    // own fields; built lazily and cached per descriptor.
    private final Map<Descriptor, CelHandle> messageCelByType = new ConcurrentHashMap<>();
    private final Map<Descriptor, CompiledRules> rulesByType = new ConcurrentHashMap<>();

    RuleCompiler(CelEvaluator fieldCel, List<ValidationRuleSource> sources) {
        this(new CelHandle(null, Objects.requireNonNull(fieldCel, "fieldCel")), sources);
    }

    private RuleCompiler(CelHandle fieldCel, List<ValidationRuleSource> sources) {
        this.fieldCel = fieldCel;
        this.sources = List.copyOf(Objects.requireNonNull(sources, "sources"));
    }

    static RuleCompiler withDefaultCel(List<ValidationRuleSource> sources) {
        List<ValidationRuleSource> copy = List.copyOf(Objects.requireNonNull(sources, "sources"));
        Cel fieldEnv = celEnv().build();
        return new RuleCompiler(new CelHandle(fieldEnv, new CelEvaluator(fieldEnv)), copy);
    }

    /**
     * A CEL environment with {@code this}, {@code now}, and {@code rule} bound and the format
     * standard-library functions (isHostname/isEmail/isIp/isIpPrefix/isUri/isUriRef/
     * isHostAndPort/isNan/isInf) registered. {@code rule} carries a predefined rule's configured
     * value; it is unbound for ordinary custom rules.
     */
    private static CelEnvironmentFactory celEnv() {
        return CelEnvironmentFactory.builder()
                .addVar(THIS_VAR)
                .addVar(NOW_VAR)
                .addVar(RULE_VAR)
                .addFunctions(
                        ValidationCelFunctions.declarations(),
                        ValidationCelFunctions.bindings());
    }

    CelEvaluator fieldEvaluator() {
        return fieldCel.evaluator();
    }

    CelEvaluator messageEvaluator(Descriptor descriptor) {
        return messageCelFor(descriptor).evaluator();
    }

    /** A message-level CEL environment whose {@code this} is typed as {@code descriptor}. */
    private CelHandle messageCelFor(Descriptor descriptor) {
        return cached(messageCelByType, MAX_CACHED_TYPES, descriptor, d -> {
            Cel env = celEnv().addMessageVar(THIS_VAR, d).build();
            return new CelHandle(env, new CelEvaluator(env));
        });
    }

    CompiledRules rulesFor(Descriptor descriptor) {
        return cached(rulesByType, MAX_CACHED_TYPES, descriptor, this::compileRules);
    }

    /**
     * Compiles rules for every message type reachable through ordinary message fields, including
     * map entries, regardless of candidate presence or ignore settings. Bounds the graph before
     * rule compilation with cooperative {@code control} checks between steps.
     */
    void prepareSchema(Descriptor root, int maxMessageTypes, int maxFields, Runnable control) {
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(control, "control");
        if (maxMessageTypes < 1 || maxFields < 1) {
            throw new IllegalArgumentException("schema limits must be positive");
        }
        Set<Descriptor> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        List<Descriptor> types = new ArrayList<>();
        seen.add(root);
        types.add(root);
        long fields = 0;
        for (int i = 0; i < types.size(); i++) {
            control.run();
            Descriptor type = types.get(i);
            fields += type.getFields().size();
            if (fields > maxFields) {
                throw new IllegalArgumentException("schema field count exceeds limit");
            }
            for (FieldDescriptor field : type.getFields()) {
                control.run();
                if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                    continue;
                }
                Descriptor child = field.getMessageType();
                if (!seen.contains(child)) {
                    if (types.size() == maxMessageTypes) {
                        throw new IllegalArgumentException("schema message count exceeds limit");
                    }
                    seen.add(child);
                    types.add(child);
                }
            }
        }
        for (Descriptor type : types) {
            control.run();
            rulesFor(type);
        }
        for (Descriptor type : types) {
            for (FieldDescriptor field : type.getFields()) {
                control.run();
                checkNoConceptSchemesUnderMap(field, control);
            }
        }
        control.run();
    }

    /**
     * A concept_schemes-bound ConceptRef must not sit at any depth under a map value. Tag
     * occurrences are identified by a field path with concrete indices for repeated ancestors
     * ({@code sections[0].tags}); map ancestors are not traversed for that identity, so a binding
     * below one could never be located and is a schema error.
     */
    private void checkNoConceptSchemesUnderMap(FieldDescriptor field, Runnable control) {
        if (!field.isMapField()) {
            return;
        }
        FieldDescriptor value = field.getMessageType().findFieldByName(MAP_VALUE_FIELD);
        if (value.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
            return;
        }
        Set<Descriptor> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        ArrayDeque<Descriptor> pending = new ArrayDeque<>();
        seen.add(value.getMessageType());
        pending.add(value.getMessageType());
        while (!pending.isEmpty()) {
            control.run();
            Descriptor type = pending.poll();
            for (Map.Entry<FieldDescriptor, List<FieldConstraints>> entry
                    : rulesFor(type).fields().entrySet()) {
                FieldDescriptor child = entry.getKey();
                if (entry.getValue().stream().anyMatch(c -> !c.conceptSchemes().isEmpty())) {
                    throw CatalogChecks.conceptSchemesUnderMap(
                            child.getFullName(), "map field " + field.getFullName());
                }
                if (child.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                        && seen.add(child.getMessageType())) {
                    pending.add(child.getMessageType());
                }
            }
        }
    }

    /**
     * Translates every source's rules for {@code descriptor} and compiles them up front: regex
     * patterns and CEL programs compile here, and oneof/skip_when declarations are verified
     * against the descriptor so malformed rules fail on the first validation of the type.
     */
    private CompiledRules compileRules(Descriptor descriptor) {
        Map<FieldDescriptor, List<FieldConstraints>> fields = new LinkedHashMap<>();
        for (FieldDescriptor field : descriptor.getFields()) {
            List<FieldConstraints> collected = sources.stream()
                    .map(source -> source.fieldConstraints(field))
                    .flatMap(Optional::stream)
                    .toList();
            for (FieldConstraints constraints : collected) {
                compileFieldConstraints(constraints);
                CatalogChecks.checkTaxonomy(field, constraints);
                CatalogChecks.checkConceptSchemes(field, constraints);
            }
            fields.put(field, collected);
        }
        List<MessageConstraints> messages = new ArrayList<>();
        Set<String> oneofMembers = new HashSet<>();
        for (ValidationRuleSource source : sources) {
            MessageConstraints constraints = source.messageConstraints(descriptor).orElse(null);
            if (constraints == null || constraints.isEmpty()) {
                continue;
            }
            messages.add(constraints);
            validateMessageConstraintSchema(descriptor, constraints, oneofMembers);
            CelHandle handle = messageCelFor(descriptor);
            for (CelConstraint rule : constraints.cel()) {
                compileCel(handle, rule);
            }
        }
        return new CompiledRules(fields, List.copyOf(messages), Set.copyOf(oneofMembers));
    }

    private static void validateMessageConstraintSchema(
            Descriptor descriptor, MessageConstraints constraints, Set<String> oneofMembers) {
        // Unknown names in oneof rules are schema errors: silently treating them as unpopulated
        // (or ignoring the rule) would hide typos in third-party rule sources.
        for (MessageConstraints.Oneof oneof : constraints.oneofs()) {
            for (String name : oneof.fields()) {
                if (descriptor.findFieldByName(name) == null) {
                    throw new RuleCompilationException(
                            "field " + name + " not found in message " + descriptor.getFullName());
                }
                oneofMembers.add(name);
            }
        }
        for (String oneofName : constraints.requiredOneofs()) {
            if (descriptor.getRealOneofs().stream().noneMatch(o -> o.getName().equals(oneofName))) {
                throw new RuleCompilationException(
                        "oneof " + oneofName + " not found in message " + descriptor.getFullName());
            }
        }
        // skip_when names the boolean field that suspends field-level rules. An unknown or
        // wrongly-typed name is a schema error so a producer cannot declare incompleteness while
        // the validator silently holds every field to its rules.
        if (!constraints.skipWhen().isEmpty()) {
            FieldDescriptor skipField = descriptor.findFieldByName(constraints.skipWhen());
            if (skipField == null) {
                throw new RuleCompilationException(
                        "skip_when field " + constraints.skipWhen()
                                + " not found in message " + descriptor.getFullName());
            }
            if (skipField.isRepeated() || skipField.getJavaType() != FieldDescriptor.JavaType.BOOLEAN) {
                throw new RuleCompilationException(
                        "skip_when field " + constraints.skipWhen() + " in message "
                                + descriptor.getFullName() + " must be a singular boolean field");
            }
        }
    }

    /** Compiles every pattern and CEL rule in {@code constraints}, including nested element rules. */
    private void compileFieldConstraints(FieldConstraints constraints) {
        constraints.string().ifPresent(s -> s.pattern().ifPresent(ValueChecks::compiledPattern));
        constraints.bytes().ifPresent(b -> b.pattern().ifPresent(ValueChecks::compiledPattern));
        for (CelConstraint rule : constraints.cel()) {
            compileCel(fieldCel, rule);
        }
        constraints.repeated().flatMap(RepeatedConstraints::items)
                .ifPresent(this::compileFieldConstraints);
        constraints.map().ifPresent(m -> {
            m.keys().ifPresent(this::compileFieldConstraints);
            m.values().ifPresent(this::compileFieldConstraints);
        });
    }

    /**
     * Compiles a CEL rule eagerly. With a {@link Cel} handle the expression is type-checked and
     * its static result type verified (protovalidate rejects rules that return neither bool nor
     * string at compile time); with only an evaluator, compilation is triggered through it and
     * evaluation errors from unbound variables are ignored because they are not compile errors.
     */
    private static void compileCel(CelHandle handle, CelConstraint rule) {
        if (rule.expression().isBlank()) {
            return;
        }
        if (handle.cel() != null) {
            CelType result;
            try {
                result = handle.cel().compile(rule.expression()).getAst().getResultType();
            } catch (CelValidationException e) {
                throw new RuleCompilationException("Invalid CEL expression: " + e.getMessage(), e);
            }
            CelKind kind = result.kind();
            if (kind != CelKind.BOOL && kind != CelKind.STRING
                    && kind != CelKind.DYN && kind != CelKind.ANY && kind != CelKind.ERROR) {
                throw new RuleCompilationException(
                        "CEL rule must return bool or string, got " + result.name());
            }
        } else {
            try {
                handle.evaluator().evaluateValue(rule.expression(), Map.of());
            } catch (CelCompilationException e) {
                throw new RuleCompilationException(e.getMessage(), e);
            } catch (CelEvaluationException ignored) {
                // Compiled cleanly; failing on unbound `this`/`now`/`rule` is expected.
            }
        }
    }

    /** Clear-on-threshold cache lookup. */
    private static <K, V> V cached(
            Map<K, V> cache, int maxSize, K key, Function<K, V> compute) {
        V existing = cache.get(key);
        if (existing != null) {
            return existing;
        }
        if (cache.size() >= maxSize) {
            cache.clear();
        }
        return cache.computeIfAbsent(key, compute);
    }
}
