package ai.protomolt.proto.projection;

import ai.protomolt.proto.cel.CelCompilationException;
import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.cel.CelEvaluationException;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.helpers.TypeConverter;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.FieldMask;
import com.google.protobuf.Message;
import com.google.protobuf.Value;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A compiled projection: builds instances of one message type (the target) from
 * instances of other message types (the declared sources), driven entirely by
 * descriptor options on the target's own {@code .proto} file.
 *
 * <p>The target message declares its sources with
 * {@code option (ai.protomolt.proto.projection.v1.sources)} and each mapped
 * field carries {@code (ai.protomolt.proto.projection.v1.from)} with one of
 * three provenance kinds: candidate source paths (first present value wins), a
 * CEL expression (evaluated with the source bound as {@code source}), or a
 * literal constant. A field may also carry {@code (default_from)}; that rule is
 * evaluated only when {@code from} produces no value. Fields without either
 * option are left unset.</p>
 *
 * <p>Semantics across multiple source types:</p>
 * <ul>
 *   <li>A path that does not resolve against the source type counts as absent,
 *       so candidate lists fall through to the next path.</li>
 *   <li>A CEL expression that does not compile against the source type counts
 *       as absent. An expression that compiles for no declared source fails
 *       projection construction — that is a typo, not a join.</li>
 *   <li>A CEL expression that compiles but fails at evaluation fails the
 *       projection; guard presence-dependent logic with {@code has()}.</li>
 * </ul>
 *
 * <p>A mapped message field — singular, {@code repeated}, or {@code map<K, V>}
 * value — whose message type declares {@code (sources)} gets a child
 * projection, compiled with this one. A source value of another message type is
 * projected through the child when the child declares that type; a value of the
 * field's own type is copied as is; any other message type fails the
 * projection. Child CEL rules are validated with the parent. One
 * {@link #project(Message)} call refuses to re-enter a (target type, source
 * value) pair it is still projecting, and refuses more than
 * {@value #MAX_NESTING_DEPTH} open projections, so a schema whose child
 * mapping does not descend fails with a {@link ProjectionException} instead
 * of exhausting the stack.</p>
 *
 * <p>The mapping also derives {@link FieldMask}s: {@link #targetMask()} names
 * every populated target field (partial-response/update masks), and
 * {@link #sourceMask(Descriptor)} names what a source type must supply
 * (read pruning).</p>
 *
 * <p>Instances are immutable and thread-safe. Descriptors linked without the
 * projection extensions registered carry the options only as unknown fields;
 * they are re-read against a knowing registry, so runtime descriptor sets work
 * without any setup.</p>
 */
public final class MessageProjection {

    private final Descriptor targetType;
    private final List<String> declaredSources;
    private final List<FieldRule> rules;
    private final ProtoFieldMapper fieldMapper;
    // Child projections per mapped message field. Filled while the projection is
    // compiled (a recursive type needs this instance before its children exist) and
    // never changed after; the concurrent map makes those entries safely visible.
    private final Map<FieldDescriptor, MessageProjection> children = new ConcurrentHashMap<>();
    private final TypeConverter typeConverter = new TypeConverter();
    // A retention budget for compiled evaluators, not a limit on accepted source schemas.
    static final int MAX_CACHED_EVALUATORS = 128;
    /**
     * The most projections one {@link #project(Message)} call may have open at
     * once, the root included. A cycle that re-enters an open (target, source)
     * pair fails sooner; this bound stops chains that never repeat, such as CEL
     * building a new value at every level.
     */
    static final int MAX_NESTING_DEPTH = 64;
    private final Map<Descriptor, CelEvaluator> evaluators = new LinkedHashMap<>(16, 0.75f, true);
    private final Map<Descriptor, Map<String, ai.protomolt.proto.meta.MetadataPropagation.ResolvedFieldPolicy>>
            verifiedPolicies = new ConcurrentHashMap<>();

    private MessageProjection(
            Descriptor targetType,
            List<String> declaredSources,
            List<FieldRule> rules,
            ProtoFieldMapper fieldMapper) {
        this.targetType = targetType;
        this.declaredSources = List.copyOf(declaredSources);
        this.rules = List.copyOf(rules);
        this.fieldMapper = fieldMapper;
    }

    /** Registers the projection extensions for runtime-parsed descriptor sets. */
    public static void registerExtensions(ExtensionRegistry registry) {
        ProjectionProto.registerAllExtensions(registry);
    }

    /**
     * Builds a projection for {@code target} when it declares projection
     * sources, using {@code registry} both to resolve source types for eager
     * validation and to back path extraction.
     *
     * @return the projection, or empty when the target carries no
     *         {@code (sources)} option
     * @throws ProjectionException when a CEL rule compiles against no
     *         resolvable declared source
     */
    public static Optional<MessageProjection> forTarget(Descriptor target, DescriptorRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        return forTarget(target, SourceResolver.of(registry), new ProtoFieldMapperImpl(registry));
    }

    /**
     * Builds a projection for {@code target} when it declares projection
     * sources. The resolver feeds eager CEL validation only; projection itself
     * works against any message whose type is named in {@code (sources)},
     * resolvable or not.
     *
     * @return the projection, or empty when the target carries no
     *         {@code (sources)} option
     * @throws ProjectionException when a CEL rule, of this target or of a child
     *         projection, compiles against no resolvable declared source
     */
    public static Optional<MessageProjection> forTarget(Descriptor target, SourceResolver sources) {
        return forTarget(target, sources, new ProtoFieldMapperImpl(DescriptorRegistry.create(false)));
    }

    private static Optional<MessageProjection> forTarget(
            Descriptor target, SourceResolver sources, ProtoFieldMapper fieldMapper) {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(sources, "sources");
        return Optional.ofNullable(compile(target, sources, fieldMapper, new HashMap<>()));
    }

    /**
     * Compiles {@code target} and, recursively, a child projection for every
     * mapped message field whose type declares sources. {@code compiled} holds
     * the projections of this compilation by target type, so a recursive type
     * reuses its own instance instead of compiling forever.
     *
     * @return the projection, or {@code null} when {@code target} declares no sources
     */
    private static MessageProjection compile(
            Descriptor target,
            SourceResolver sources,
            ProtoFieldMapper fieldMapper,
            Map<Descriptor, MessageProjection> compiled) {
        MessageProjection existing = compiled.get(target);
        if (existing != null) {
            return existing;
        }
        var messageOptions = ProjectionPropagationChecks.messageOptions(target);
        if (!messageOptions.hasExtension(ProjectionProto.sources)) {
            return null;
        }
        List<String> declared = messageOptions.getExtension(ProjectionProto.sources).getSourceList();
        if (declared.isEmpty()) {
            throw new ProjectionException(
                    "Projection target " + target.getFullName() + " declares no source types");
        }

        List<FieldRule> rules = new ArrayList<>();
        for (FieldDescriptor field : target.getFields()) {
            var fieldOptions = ProjectionPropagationChecks.fieldOptions(field);
            boolean hasFrom = fieldOptions.hasExtension(ProjectionProto.from);
            boolean hasDefault = fieldOptions.hasExtension(ProjectionProto.defaultFrom);
            if (!hasFrom && !hasDefault) {
                continue;
            }
            Rule from = hasFrom
                    ? toRule(field, "from", fieldOptions.getExtension(ProjectionProto.from))
                    : null;
            Rule defaultFrom = hasDefault
                    ? toRule(field, "default_from",
                            fieldOptions.getExtension(ProjectionProto.defaultFrom))
                    : null;
            rules.add(new FieldRule(field, from, defaultFrom));
        }

        MessageProjection projection = new MessageProjection(target, declared, rules, fieldMapper);
        compiled.put(target, projection);
        for (FieldRule rule : rules) {
            FieldDescriptor field = rule.field();
            FieldDescriptor valueField = field.isMapField()
                    ? MapFieldProjector.valueFieldOf(field)
                    : field;
            if (valueField.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            MessageProjection child = compile(
                    valueField.getMessageType(), sources, fieldMapper, compiled);
            if (child != null) {
                projection.children.put(field, child);
            }
        }
        projection.validateCel(sources);
        return projection;
    }

    private static Rule toRule(
            FieldDescriptor field, String optionName, FieldProjection provenance) {
        return switch (provenance.getProvenanceCase()) {
            case PATHS -> {
                List<String> paths = provenance.getPaths().getPathList();
                if (paths.isEmpty()) {
                    throw new ProjectionException(
                            "Projection field " + field.getFullName() + " declares an empty "
                                    + optionName + " paths list");
                }
                yield new PathRule(field, paths);
            }
            case CEL -> {
                String expression = provenance.getCel();
                if (expression.isBlank()) {
                    throw new ProjectionException(
                            "Projection field " + field.getFullName() + " declares a blank "
                                    + optionName + " CEL expression");
                }
                yield new CelRule(field, expression);
            }
            case LITERAL -> new LiteralRule(field, provenance.getLiteral());
            case PROVENANCE_NOT_SET -> throw new ProjectionException(
                    "Projection field " + field.getFullName() + " declares no provenance for "
                            + optionName);
        };
    }

    /**
     * Pre-compiles every CEL rule against each resolvable declared source type.
     * A rule that compiles nowhere is a authoring error and fails fast; a rule
     * that compiles for some sources is absent for the others at project time.
     */
    private void validateCel(SourceResolver sources) {
        List<Descriptor> resolvable = declaredSources.stream()
                .map(sources::resolve)
                .flatMap(Optional::stream)
                .toList();
        if (resolvable.isEmpty()) {
            return;
        }
        for (FieldRule fieldRule : rules) {
            validateCelRule(fieldRule.from(), resolvable);
            validateCelRule(fieldRule.defaultFrom(), resolvable);
        }
        for (Descriptor sourceType : resolvable) {
            fieldPolicies(sourceType);
        }
    }

    /**
     * Resolves and verifies metadata propagation policies ({@code TRANSFERABLE},
     * {@code CONTEXTUAL}, {@code DERIVED}, {@code PROHIBITED}) for every populated target field
     * when projecting from {@code sourceType}.
     *
     * @param sourceType a declared source message descriptor
     * @return immutable map from target field name to its resolved propagation policy
     * @throws ProjectionException when {@code sourceType} is not declared or violates policy
     */
    public Map<String, ai.protomolt.proto.meta.MetadataPropagation.ResolvedFieldPolicy> fieldPolicies(
            Descriptor sourceType) {
        Objects.requireNonNull(sourceType, "sourceType");
        if (!supports(sourceType)) {
            throw new ProjectionException("Type " + sourceType.getFullName()
                    + " is not a declared source of projection " + targetType.getFullName());
        }
        var cached = verifiedPolicies.get(sourceType);
        if (cached != null) {
            return cached;
        }
        var verified = ProjectionPropagationChecks.verifySource(
                targetType, sourceType, toRuleSpecs(), this::evaluatorFor);
        verifiedPolicies.put(sourceType, verified);
        return verified;
    }

    private List<ProjectionPropagationChecks.RuleSpec> toRuleSpecs() {
        return rules.stream()
                .map(r -> (ProjectionPropagationChecks.RuleSpec) new RuleAdapter(
                        r, children.containsKey(r.field())))
                .toList();
    }

    private void validateCelRule(Rule rule, List<Descriptor> resolvable) {
        if (!(rule instanceof CelRule celRule)) {
            return;
        }
        boolean compilesSomewhere = false;
        for (Descriptor sourceType : resolvable) {
            try {
                evaluatorFor(sourceType).precompile(celRule.expression());
                compilesSomewhere = true;
            } catch (CelCompilationException e) {
                // Absent for this source type; join semantics, not an error.
            }
        }
        if (!compilesSomewhere) {
            throw new ProjectionException("CEL for projection field "
                    + celRule.field().getFullName() + " compiles against no declared source of "
                    + targetType.getFullName() + ": " + celRule.expression());
        }
    }

    /** The message type this projection builds. */
    public Descriptor targetType() {
        return targetType;
    }

    /** The declared source type names, as written in the {@code (sources)} option. */
    public List<String> declaredSources() {
        return declaredSources;
    }

    /** Whether {@code sourceType} is one of the declared sources (by full name). */
    public boolean supports(Descriptor sourceType) {
        return declaredSources.contains(sourceType.getFullName());
    }

    /**
     * A {@link FieldMask} over the target type naming every field this
     * projection populates. Derived from the mapping itself, so it stays in
     * sync with the {@code .proto}; usable as a partial-response or update
     * mask on APIs that serve the target type.
     */
    public FieldMask targetMask() {
        FieldMask.Builder mask = FieldMask.newBuilder();
        for (FieldRule rule : rules) {
            mask.addPaths(rule.field().getName());
        }
        return mask.build();
    }

    /**
     * What this projection reads from {@code sourceType}, as a {@link FieldMask}
     * over the source message: every candidate path that resolves against that
     * type. Use it to prune source fetches to the fields the mapping consumes.
     *
     * <p>The result is exact for path and literal provenance. CEL field
     * references are not statically enumerable, so when any CEL rule compiles
     * against this source type the mask is a lower bound and
     * {@link SourceMask#complete()} is {@code false} — do not prune on it.</p>
     *
     * <p>A path that feeds a child projection stays in the mask as written,
     * not narrowed to the child's reads. A {@link FieldMask} path names the
     * whole subtree below it, and a path ending in a repeated field cannot be
     * extended, so the parent path already covers every field the child reads,
     * CEL included; child rules never make the parent mask incomplete.</p>
     *
     * @throws ProjectionException when {@code sourceType} is not a declared source
     */
    public SourceMask sourceMask(Descriptor sourceType) {
        if (!supports(sourceType)) {
            throw new ProjectionException("Type " + sourceType.getFullName()
                    + " is not a declared source of projection " + targetType.getFullName());
        }
        Set<String> paths = new LinkedHashSet<>();
        boolean complete = true;
        for (FieldRule rule : rules) {
            complete &= addSourceReads(rule.from(), sourceType, paths);
            complete &= addSourceReads(rule.defaultFrom(), sourceType, paths);
        }
        return new SourceMask(FieldMask.newBuilder().addAllPaths(paths).build(), complete);
    }

    private boolean addSourceReads(Rule rule, Descriptor sourceType, Set<String> paths) {
        if (rule instanceof PathRule pathRule) {
            for (String path : pathRule.paths()) {
                SourcePathSupport.sourceMaskPath(sourceType, path).ifPresent(paths::add);
            }
        } else if (rule instanceof CelRule celRule
                && compilesFor(sourceType, celRule.expression())) {
            return false;
        }
        return true;
    }

    private boolean compilesFor(Descriptor sourceType, String expression) {
        try {
            evaluatorFor(sourceType).precompile(expression);
            return true;
        } catch (CelCompilationException e) {
            return false;
        }
    }

    /**
     * Whether a dotted path resolves against {@code type}. Surrounding
     * whitespace is ignored; an empty segment (a leading, trailing or doubled
     * dot) does not resolve. Map fields end descriptor traversal once segment
     * syntax is checked.
     */
    static boolean resolves(Descriptor type, String path) {
        return SourcePathSupport.resolves(type, path);
    }

    /**
     * Projects one source message into a new target instance.
     *
     * @throws ProjectionException when the source type is not declared, when a
     *         CEL rule fails at evaluation, when a value cannot be coerced
     *         to its target field type, when a message value is neither its
     *         field's type nor a declared source of that field's child projection,
     *         or when child projections re-enter a (target, source) pair still
     *         being projected or nest deeper than {@value #MAX_NESTING_DEPTH}
     */
    public DynamicMessage project(Message source) {
        Objects.requireNonNull(source, "source");
        return project(source, new ArrayDeque<>());
    }

    /**
     * Projects {@code source} with {@code open} holding the (target, source)
     * pairs of the projections this call is inside, innermost first. Projection
     * is deterministic, so meeting an open pair again means the recursion would
     * never end. Source values compare by protobuf field equality (with map
     * entries compared order-independently by key), so a CEL-built copy of an
     * open source counts as the same value. A pair leaves the stack when its
     * projection returns, so siblings may project equal values. The depth bound
     * is checked before any source is compared, and comparison never hashes or
     * recursively compares a source, so a source nested far deeper than the
     * bound fails with a {@link ProjectionException} rather than overflowing
     * the stack.
     */
    private DynamicMessage project(Message source, ArrayDeque<OpenProjection> open) {
        Descriptor sourceType = source.getDescriptorForType();
        if (!supports(sourceType)) {
            throw new ProjectionException("Type " + sourceType.getFullName()
                    + " is not a declared source of projection " + targetType.getFullName()
                    + " (declared: " + String.join(", ", declaredSources) + ")");
        }
        fieldPolicies(sourceType);
        if (open.size() >= MAX_NESTING_DEPTH) {
            throw new ProjectionException("Projection " + targetType.getFullName()
                    + " would open more than " + MAX_NESTING_DEPTH
                    + " nested projections; a child mapping does not descend");
        }
        for (OpenProjection pair : open) {
            if (pair.target() == targetType
                    && MessageValueEquality.sameValue(pair.source(), source)) {
                throw new ProjectionException("Projection " + targetType.getFullName()
                        + " re-enters itself with an equal " + sourceType.getFullName()
                        + " source; a child mapping does not descend");
            }
        }
        open.push(new OpenProjection(targetType, source));
        try {
            DynamicMessage.Builder out = DynamicMessage.newBuilder(targetType);
            for (FieldRule rule : rules) {
                Rule activeRule = rule.from();
                Object value = resolve(activeRule, source, sourceType);
                if (value == null) {
                    activeRule = rule.defaultFrom();
                    value = resolve(activeRule, source, sourceType);
                }
                if (value != null) {
                    assign(out, rule.field(), value, activeRule instanceof LiteralRule, open);
                }
            }
            return out.build();
        } finally {
            open.pop();
        }
    }

    private Object resolve(Rule rule, Message source, Descriptor sourceType) {
        // Rule is sealed: the switch is exhaustive, so a new rule kind fails
        // the compile here instead of surfacing as an unknown-kind throw.
        return switch (rule) {
            case null -> null;
            case PathRule pathRule -> {
                for (String path : pathRule.paths()) {
                    Object value = SourcePathSupport.tryRead(source, path, fieldMapper);
                    if (value != null) {
                        yield value;
                    }
                }
                yield null;
            }
            case CelRule celRule -> {
                try {
                    yield MapFieldProjector.normalizeCelResult(
                            evaluatorFor(sourceType)
                                    .evaluateValue(celRule.expression(), Map.of("source", source)));
                } catch (CelCompilationException e) {
                    // Does not compile against this source type: absent, per the join semantics.
                    yield null;
                } catch (CelEvaluationException e) {
                    throw new ProjectionException("CEL failed for projection field "
                            + celRule.field().getFullName() + " on source "
                            + sourceType.getFullName() + ": " + celRule.expression(), e);
                }
            }
            case LiteralRule literalRule -> resolveLiteral(literalRule);
        };
    }

    private Object resolveLiteral(LiteralRule literalRule) {
        Value literal = literalRule.literal();
        FieldDescriptor field = literalRule.field();
        if (field.isMapField()) {
            return switch (literal.getKindCase()) {
                case NULL_VALUE -> null;
                case STRUCT_VALUE -> new MapInput.StructLiteral(literal.getStructValue());
                default -> throw new ProjectionException("Literal for map projection field "
                        + field.getFullName() + " must be a struct_value, got "
                        + literal.getKindCase());
            };
        }
        return typeConverter.fromValue(literal);
    }

    private void assign(
            DynamicMessage.Builder out,
            FieldDescriptor field,
            Object value,
            boolean fromLiteral,
            ArrayDeque<OpenProjection> open) {
        if (field.isMapField()) {
            MapFieldProjector.assignMap(
                    out, field, value, typeConverter,
                    (ownerField, valueField, rawValue, literalEntry) ->
                            convertValue(ownerField, valueField, rawValue, literalEntry, open));
            return;
        }
        try {
            if (field.isRepeated()) {
                if (!(value instanceof List<?> elements)) {
                    throw new ProjectionException("Value for repeated projection field "
                            + field.getFullName() + " is not a list: " + value.getClass().getName());
                }
                for (Object element : elements) {
                    if (MapFieldProjector.isNullLike(element)) {
                        throw new ProjectionException(
                                "Null element for repeated projection field " + field.getFullName());
                    }
                    out.addRepeatedField(field, convertValue(field, field, element, fromLiteral, open));
                }
            } else {
                if (value instanceof List<?>) {
                    throw new ProjectionException("Value for singular projection field "
                            + field.getFullName() + " is a list");
                }
                if (value instanceof MapInput || value instanceof Map<?, ?>) {
                    throw new ProjectionException("Value for singular projection field "
                            + field.getFullName() + " is a map");
                }
                out.setField(field, convertValue(field, field, value, fromLiteral, open));
            }
        } catch (IllegalArgumentException e) {
            throw new ProjectionException(
                    "Cannot coerce value for projection field " + field.getFullName(), e);
        }
    }

    /**
     * Converts one value (singular, repeated element, or map entry value) for
     * {@code targetValueField}. A message of another type goes through
     * {@code ownerField}'s child projection; everything else, including a
     * message of the field's own type, follows {@link TypeConverter}.
     */
    private Object convertValue(
            FieldDescriptor ownerField,
            FieldDescriptor targetValueField,
            Object value,
            boolean fromLiteral,
            ArrayDeque<OpenProjection> open) {
        MapFieldProjector.rejectStructuredScalar(value, targetValueField, ownerField);
        if (targetValueField.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
            if (value instanceof List<?> || value instanceof Map<?, ?> || value instanceof MapInput) {
                throw new ProjectionException("Cannot coerce collection of type "
                        + value.getClass().getName() + " into message projection field "
                        + ownerField.getFullName());
            }
            MessageProjection child = children.get(ownerField);
            if (child != null && value instanceof Message message) {
                Descriptor valueType = message.getDescriptorForType();
                if (!valueType.getFullName().equals(targetValueField.getMessageType().getFullName())) {
                    if (!child.supports(valueType)) {
                        throw new ProjectionException("Value of type " + valueType.getFullName()
                                + " for projection field " + ownerField.getFullName() + " is neither "
                                + targetValueField.getMessageType().getFullName()
                                + " nor a declared source of its projection (declared: "
                                + String.join(", ", child.declaredSources()) + ")");
                    }
                    return child.project(message, open);
                }
            }
            if (!fromLiteral
                    && value instanceof com.google.protobuf.Struct
                    && !SourcePathSupport.isStructDescriptor(targetValueField.getMessageType())) {
                throw new ProjectionException("Value of type google.protobuf.Struct for projection field "
                        + ownerField.getFullName() + " cannot implicitly populate "
                        + targetValueField.getMessageType().getFullName());
            }
        }
        return typeConverter.convertToFieldType(value, targetValueField);
    }

    private synchronized CelEvaluator evaluatorFor(Descriptor sourceType) {
        // Descriptors are immutable and use identity equality. The target is fixed for this projection.
        // Eviction releases both the descriptor and its compiled environment; projection remains valid.
        var evaluator = evaluators.get(sourceType);
        if (evaluator != null) return evaluator;
        evaluator = new CelEvaluator(CelEnvironmentFactory.builder().addMessageVar("source", sourceType).build());
        if (evaluators.size() == MAX_CACHED_EVALUATORS) evaluators.remove(evaluators.keySet().iterator().next());
        evaluators.put(sourceType, evaluator);
        return evaluator;
    }

    synchronized int cachedEvaluatorCount() { return evaluators.size(); }

    /**
     * The fields a projection reads from one source type, as a {@link FieldMask}
     * over the source message. {@code complete} is {@code false} when CEL rules
     * apply to that source type and the mask is therefore a lower bound.
     */
    public record SourceMask(FieldMask fieldMask, boolean complete) {
    }

    private sealed interface Rule {
        FieldDescriptor field();
    }

    private record FieldRule(FieldDescriptor field, Rule from, Rule defaultFrom) {
    }

    private record PathRule(FieldDescriptor field, List<String> paths) implements Rule {
    }

    private record CelRule(FieldDescriptor field, String expression) implements Rule {
    }

    private record LiteralRule(FieldDescriptor field, Value literal) implements Rule {
    }

    private record RuleAdapter(FieldRule rule, boolean hasChildProjection)
            implements ProjectionPropagationChecks.RuleSpec {
        @Override public FieldDescriptor field() { return rule.field(); }
        @Override public List<String> primaryPaths() { return rule.from() instanceof PathRule p ? p.paths() : List.of(); }
        @Override public String primaryCel() { return rule.from() instanceof CelRule c ? c.expression() : null; }
        @Override public boolean primaryLiteral() { return rule.from() instanceof LiteralRule; }
        @Override public List<String> fallbackPaths() { return rule.defaultFrom() instanceof PathRule p ? p.paths() : List.of(); }
        @Override public String fallbackCel() { return rule.defaultFrom() instanceof CelRule c ? c.expression() : null; }
        @Override public boolean fallbackLiteral() { return rule.defaultFrom() instanceof LiteralRule; }
    }

    /**
     * A projection in progress: its target type (descriptors compare by
     * identity) and its source value (compared by {@link #sameValue}, never by
     * the record's own {@code equals} or {@code hashCode}).
     */
    private record OpenProjection(Descriptor target, Message source) {
    }
}
