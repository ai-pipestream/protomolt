package ai.protomolt.proto.metric.spi;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.metric.spi.CompiledMetricQuery.RowPredicate;
import ai.protomolt.proto.metric.spi.MetricMapping.FieldKind;
import ai.protomolt.proto.metric.spi.MetricMapping.MetricMember;
import ai.protomolt.proto.metric.spi.MetricRowPredicates.ResolvedTarget;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.TimestampProto;
import dev.cel.bundle.Cel;
import dev.cel.bundle.CelBuilder;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.CelValidationException;
import dev.cel.common.types.CelKind;
import dev.cel.common.types.CelType;
import dev.cel.common.types.SimpleType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Per-{@link MetricMapping} synthetic CEL row-context schema, type-checking
 * environment, and bounded expression compilation cache.
 */
final class MetricRowSchemaContext {

    private static final String TIMESTAMP_FULL_NAME = "google.protobuf.Timestamp";
    private static final String TIMESTAMP_TYPE_NAME = ".google.protobuf.Timestamp";
    private static final String TREE_PATH_FULL_NAME = "ai.protomolt.proto.types.v1.TreePath";
    private static final String CEL_SOURCE_DESCRIPTION = "row_filter";
    private static final String CEL_ROW_CONTEXT_MESSAGE = "CelRowContext";
    private static final String CEL_ROW_CONTEXT_FILE = "protomolt/metric/cel_row_context.proto";
    private static final String CEL_ROW_CONTEXT_PACKAGE = "ai.protomolt.metric.cel";
    private static final String PROTO3_SYNTAX = "proto3";
    private static final String THIS_VAR = "this";
    private static final String THIS_PREFIX = "this.";
    private static final int MAX_SCHEMA_CACHE_SIZE = 256;
    private static final int MAX_EXPRESSION_CACHE_SIZE = 512;

    private static final BoundedFifoCache<SchemaKey, MetricRowSchemaContext> SCHEMA_CACHE =
            new BoundedFifoCache<>(MAX_SCHEMA_CACHE_SIZE);

    private final Cel cel;
    private final Map<String, ResolvedTarget> targets;
    private final BoundedFifoCache<String, CachedExpression> expressions;

    private MetricRowSchemaContext(
            Cel cel,
            Map<String, ResolvedTarget> targets,
            BoundedFifoCache<String, CachedExpression> expressions) {
        this.cel = cel;
        this.targets = targets;
        this.expressions = expressions;
    }

    static MetricRowSchemaContext forMapping(MetricMapping mapping) {
        return SCHEMA_CACHE.computeIfAbsent(
                new SchemaKey(mapping, mapping.memberNames()), key -> build(key.mapping()));
    }

    static int schemaCacheSize() {
        return SCHEMA_CACHE.size();
    }

    static int expressionCacheSize(MetricMapping mapping) {
        MetricRowSchemaContext context =
                SCHEMA_CACHE.getIfPresent(new SchemaKey(mapping, mapping.memberNames()));
        return context == null ? 0 : context.expressions.size();
    }

    static void resetCacheAndStats() {
        SCHEMA_CACHE.clear();
        MetricRowPredicateStats.reset();
    }

    CachedExpression resolveExpression(MetricMapping mapping, String expression) {
        return expressions.computeIfAbsent(expression, expr -> analyze(mapping, expr));
    }

    private CachedExpression analyze(MetricMapping mapping, String expression) {
        MetricRowPredicateStats.recordCelCompilation();
        CelAbstractSyntaxTree parsedAst;
        try {
            parsedAst = cel.parse(expression, CEL_SOURCE_DESCRIPTION).getAst();
        } catch (CelValidationException e) {
            return new CachedExpression(
                    Set.of(),
                    null,
                    RefusalSpec.from(classifyValidationFailure(mapping, expression, e)));
        }
        Set<String> members = MetricRowPredicateTranslator.collectReferencedMembers(
                mapping, targets, parsedAst.getExpr());

        CelAbstractSyntaxTree checkedAst;
        try {
            checkedAst = cel.check(parsedAst).getAst();
        } catch (CelValidationException e) {
            return new CachedExpression(
                    members,
                    null,
                    RefusalSpec.from(classifyValidationFailure(mapping, expression, e)));
        }
        if (checkedAst.getResultType().kind() != CelKind.BOOL) {
            MetricRefusal nonBool = new MetricRefusal(
                    MetricRefusal.UNSUPPORTED_FILTER,
                    "CEL row filter '" + expression + "' on '" + mapping.subject()
                            + "' must return bool, got " + checkedAst.getResultType().kind(),
                    List.of());
            return new CachedExpression(members, null, RefusalSpec.from(nonBool));
        }
        try {
            RowPredicate predicate = MetricRowPredicateTranslator.translate(
                    mapping, expression, targets, checkedAst.getExpr());
            return new CachedExpression(members, predicate, null);
        } catch (MetricRefusal refusal) {
            return new CachedExpression(members, null, RefusalSpec.from(refusal));
        }
    }

    private static MetricRefusal classifyValidationFailure(
            MetricMapping mapping, String expression, CelValidationException e) {
        String message = e.getMessage() == null ? "invalid CEL" : e.getMessage();
        if (message.contains("undeclared reference") || message.contains("undefined field")) {
            return new MetricRefusal(MetricRefusal.UNKNOWN_MEMBER,
                    "CEL row filter '" + expression + "' on '" + mapping.subject()
                            + "' references an unknown member or field: " + message,
                    mapping.memberNames());
        }
        return new MetricRefusal(MetricRefusal.UNSUPPORTED_FILTER,
                "CEL row filter '" + expression + "' on '" + mapping.subject()
                        + "' failed type checking: " + message,
                List.of());
    }

    private static MetricRowSchemaContext build(MetricMapping mapping) {
        Map<String, ResolvedTarget> targets = new LinkedHashMap<>();
        Map<String, CelType> topLevelTypes = new LinkedHashMap<>();
        Set<String> untypedNumericNames = new LinkedHashSet<>();

        if (mapping.descriptor() != null) {
            Set<String> visiting = new LinkedHashSet<>();
            visiting.add(mapping.descriptor().getFullName());
            collectDescriptorTargets(
                    mapping.descriptor(),
                    "",
                    "",
                    new DescriptorTargetCollector(visiting, targets, topLevelTypes));
        }

        var descriptorTargets = Map.copyOf(targets);
        for (MetricMember member : mapping.members().values()) {
            FieldKind effectiveKind = member.kind() != null
                    ? member.kind()
                    : FieldKind.NUMERIC;
            if (member.calculated() || member.fieldName().isEmpty()
                    || effectiveKind == FieldKind.TREE_PATH
                    || effectiveKind == FieldKind.SYNTHETIC) {
                topLevelTypes.put(member.name(), celTypeFor(effectiveKind, true));
                continue;
            }
            ResolvedTarget existingByPath = descriptorTargets.get(member.fieldPath());
            boolean floating = existingByPath != null && existingByPath.floating();
            boolean untypedNumeric = existingByPath == null && effectiveKind == FieldKind.NUMERIC;
            ResolvedTarget resolved = new ResolvedTarget(
                    member.name(),
                    member.fieldName(),
                    member.fieldPath().isEmpty() ? member.fieldName() : member.fieldPath(),
                    effectiveKind,
                    floating);
            targets.put(member.name(), resolved);
            if (!member.fieldPath().isEmpty()) {
                targets.putIfAbsent(member.fieldPath(), resolved);
            }
            if (!member.fieldName().isEmpty()) {
                targets.putIfAbsent(member.fieldName(), resolved);
            }
            topLevelTypes.put(member.name(), untypedNumeric
                    ? SimpleType.DYN : celTypeFor(effectiveKind, floating));
            if (untypedNumeric) {
                untypedNumericNames.add(member.name());
                if (!member.fieldPath().isEmpty()) {
                    untypedNumericNames.add(member.fieldPath());
                }
                if (!member.fieldName().isEmpty()) {
                    untypedNumericNames.add(member.fieldName());
                }
            }
        }

        Descriptor celDescriptor = buildCelDescriptor(mapping, targets);
        CelEnvironmentFactory env = CelEnvironmentFactory.builder()
                .addMessageType(TimestampProto.getDescriptor().getMessageTypes().get(0))
                .addMessageVar(THIS_VAR, celDescriptor);
        for (Map.Entry<String, CelType> entry : topLevelTypes.entrySet()) {
            if (!THIS_VAR.equals(entry.getKey()) && !entry.getKey().contains(".")) {
                env.addVar(entry.getKey(), entry.getValue());
            }
        }
        // A synthetic NUMERIC member does not declare int versus double. Declare
        // its qualified aliases as dyn instead of guessing from other literals.
        // Translation still enforces NUMERIC operands and lowers each literal
        // without converting int64 to double. Descriptor-backed fields stay typed.
        for (String name : untypedNumericNames) {
            env.addVar(name, SimpleType.DYN);
            env.addVar(THIS_PREFIX + name, SimpleType.DYN);
        }
        CelBuilder compiler = env.advisoryBuilder();
        addNumericComparisonOverloads(compiler);
        return new MetricRowSchemaContext(
                compiler.build(),
                Collections.unmodifiableMap(new LinkedHashMap<>(targets)),
                new BoundedFifoCache<>(MAX_EXPRESSION_CACHE_SIZE));
    }

    private static void collectDescriptorTargets(
            Descriptor type,
            String flatPrefix,
            String dotPrefix,
            DescriptorTargetCollector collector) {
        for (FieldDescriptor field : type.getFields()) {
            if (field.isMapField() || field.isRepeated()) {
                continue;
            }
            String flatName = flatPrefix.isEmpty()
                    ? field.getName()
                    : flatPrefix + "_" + field.getName();
            String dotPath = dotPrefix.isEmpty()
                    ? field.getName()
                    : dotPrefix + "." + field.getName();
            if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                String msgName = field.getMessageType().getFullName();
                if (TIMESTAMP_FULL_NAME.equals(msgName)) {
                    ResolvedTarget target = new ResolvedTarget(
                            dotPath, flatName, dotPath, FieldKind.DATE, false);
                    collector.targets().put(dotPath, target);
                    if (dotPrefix.isEmpty()) {
                        collector.topLevelTypes().put(field.getName(), SimpleType.TIMESTAMP);
                    }
                } else if (!TREE_PATH_FULL_NAME.equals(msgName)
                        && collector.visiting().add(msgName)) {
                    collectDescriptorTargets(
                            field.getMessageType(), flatName, dotPath, collector);
                    collector.visiting().remove(msgName);
                }
                continue;
            }
            FieldKind kind = switch (field.getJavaType()) {
                case STRING, ENUM -> FieldKind.KEYWORD;
                case BOOLEAN -> FieldKind.BOOLEAN;
                case INT, LONG, FLOAT, DOUBLE -> FieldKind.NUMERIC;
                default -> null;
            };
            if (kind == null) {
                continue;
            }
            boolean floating = field.getJavaType() == FieldDescriptor.JavaType.FLOAT
                    || field.getJavaType() == FieldDescriptor.JavaType.DOUBLE;
            ResolvedTarget target = new ResolvedTarget(
                    dotPath, flatName, dotPath, kind, floating);
            collector.targets().put(dotPath, target);
            if (dotPrefix.isEmpty()) {
                collector.topLevelTypes().put(field.getName(), celTypeFor(kind, floating));
            }
        }
    }

    private static CelType celTypeFor(FieldKind kind, boolean floating) {
        return switch (kind) {
            case KEYWORD, TREE_PATH -> SimpleType.STRING;
            case BOOLEAN -> SimpleType.BOOL;
            case NUMERIC, SYNTHETIC -> floating ? SimpleType.DOUBLE : SimpleType.INT;
            case DATE -> SimpleType.TIMESTAMP;
        };
    }

    private static Descriptor buildCelDescriptor(
            MetricMapping mapping, Map<String, ResolvedTarget> targets) {
        Descriptor base = mapping.descriptor();
        DescriptorProto.Builder msg = DescriptorProto.newBuilder()
                .setName(CEL_ROW_CONTEXT_MESSAGE);
        Set<String> presentTopLevel = new LinkedHashSet<>();
        int nextFieldNumber = 1;
        List<FileDescriptor> deps = new ArrayList<>();
        deps.add(TimestampProto.getDescriptor());

        if (base != null) {
            deps.add(base.getFile());
            for (FieldDescriptor f : base.getFields()) {
                msg.addField(f.toProto());
                presentTopLevel.add(f.getName());
                if (f.getNumber() >= nextFieldNumber) {
                    nextFieldNumber = f.getNumber() + 1;
                }
            }
        }

        for (MetricMember member : mapping.members().values()) {
            String name = member.name();
            if (name.contains(".") || !presentTopLevel.add(name)) {
                continue;
            }
            FieldKind kind = member.kind() != null ? member.kind() : FieldKind.NUMERIC;
            ResolvedTarget target = targets.get(name);
            boolean floating = target == null || target.floating();
            msg.addField(buildContextField(name, nextFieldNumber++, kind, floating));
        }

        for (Map.Entry<String, ResolvedTarget> entry : targets.entrySet()) {
            String name = entry.getKey();
            if (name.contains(".") || !presentTopLevel.add(name)) {
                continue;
            }
            ResolvedTarget target = entry.getValue();
            msg.addField(buildContextField(
                    name, nextFieldNumber++, target.kind(), target.floating()));
        }

        FileDescriptorProto.Builder file = FileDescriptorProto.newBuilder()
                .setName(CEL_ROW_CONTEXT_FILE)
                .setPackage(CEL_ROW_CONTEXT_PACKAGE)
                .setSyntax(PROTO3_SYNTAX)
                .addDependency(TimestampProto.getDescriptor().getName())
                .addMessageType(msg.build());
        if (base != null) {
            file.addDependency(base.getFile().getName());
        }
        try {
            MetricRowPredicateStats.recordDescriptorBuild();
            FileDescriptor built = FileDescriptor.buildFrom(
                    file.build(), deps.toArray(FileDescriptor[]::new));
            return built.findMessageTypeByName(CEL_ROW_CONTEXT_MESSAGE);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "failed to build CEL row context descriptor for " + mapping.subject(), e);
        }
    }

    private static FieldDescriptorProto buildContextField(
            String name, int fieldNumber, FieldKind kind, boolean floating) {
        FieldDescriptorProto.Builder fb = FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(fieldNumber)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL);
        switch (kind) {
            case KEYWORD, TREE_PATH -> fb.setType(FieldDescriptorProto.Type.TYPE_STRING);
            case BOOLEAN -> fb.setType(FieldDescriptorProto.Type.TYPE_BOOL);
            case NUMERIC, SYNTHETIC -> fb.setType(floating
                    ? FieldDescriptorProto.Type.TYPE_DOUBLE
                    : FieldDescriptorProto.Type.TYPE_INT64);
            case DATE -> fb.setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                    .setTypeName(TIMESTAMP_TYPE_NAME);
        }
        return fb.build();
    }

    private static void addNumericComparisonOverloads(CelBuilder compiler) {
        String[] ops = {"_<_", "_<=_", "_>_", "_>=_"};
        for (String op : ops) {
            String clean = op.replace("_", "")
                    .replace("<", "lt")
                    .replace(">", "gt")
                    .replace("=", "eq");
            compiler.addFunctionDeclarations(CelFunctionDecl.newFunctionDeclaration(
                    op,
                    CelOverloadDecl.newGlobalOverload(
                            clean + "_int_double",
                            SimpleType.BOOL,
                            List.of(SimpleType.INT, SimpleType.DOUBLE)),
                    CelOverloadDecl.newGlobalOverload(
                            clean + "_double_int",
                            SimpleType.BOOL,
                            List.of(SimpleType.DOUBLE, SimpleType.INT)),
                    CelOverloadDecl.newGlobalOverload(
                            clean + "_timestamp_string",
                            SimpleType.BOOL,
                            List.of(SimpleType.TIMESTAMP, SimpleType.STRING)),
                    CelOverloadDecl.newGlobalOverload(
                            clean + "_string_timestamp",
                            SimpleType.BOOL,
                            List.of(SimpleType.STRING, SimpleType.TIMESTAMP))));
        }
    }

    private record DescriptorTargetCollector(
            Set<String> visiting,
            Map<String, ResolvedTarget> targets,
            Map<String, CelType> topLevelTypes) {
    }

    private record SchemaKey(MetricMapping mapping, List<String> memberOrder) {
    }

    record RefusalSpec(String code, String message, List<String> legal) {
        RefusalSpec {
            legal = List.copyOf(legal);
        }

        static RefusalSpec from(MetricRefusal refusal) {
            return new RefusalSpec(refusal.code(), refusal.getMessage(), refusal.legal());
        }

        MetricRefusal toException() {
            return new MetricRefusal(code, message, legal);
        }
    }

    record CachedExpression(
            Set<String> referencedMembers,
            RowPredicate predicate,
            RefusalSpec refusal) {
    }
}
