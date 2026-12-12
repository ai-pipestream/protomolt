package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.cel.CelEvaluationException;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.cel.CelFieldReferences;
import ai.protomolt.proto.helpers.TypeConverter;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.protobuf.Value;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.types.CelKind;
import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Compiles and type-checks {@link IndexValueSource} definitions (protobuf field paths,
 * type-checked CEL expressions, and literals) and {@code filter_cel} predicates within an
 * {@link IndexShapeScope}.
 */
final class IndexShapeValueCompiler {

    record ValueCompileRequest(
            String shapeId,
            String location,
            IndexShapeScope scope,
            CelEvaluator celEvaluator,
            boolean allowRepeated,
            FieldIndexHint hint) {
    }

    record TypedValuePlan(
            CompiledIndexShape.ValueEvaluator evaluator,
            FieldDescriptorProto.Type protoType,
            Descriptor messageType,
            boolean repeated,
            boolean derivedSource,
            List<FieldDescriptor> contributingFields) {
    }

    private record ProtoMapping(FieldDescriptorProto.Type protoType, Descriptor messageType) {
    }

    private IndexShapeValueCompiler() {
    }

    static TypedValuePlan compile(IndexValueSource valueSource, ValueCompileRequest req) {
        return switch (valueSource.getSourceCase()) {
            case FIELD_PATH -> {
                IndexShapeScope.ResolvedPath resolved =
                        req.scope().resolvePath(req.location(), valueSource.getFieldPath(), req.allowRepeated());
                yield new TypedValuePlan(
                        resolved::read,
                        resolved.protoType(),
                        resolved.messageType(),
                        resolved.repeated(),
                        false,
                        resolved.contributingFields());
            }
            case CEL -> compileCelSource(valueSource.getCel(), req);
            case LITERAL -> compileLiteralSource(valueSource.getLiteral(), req);
            case SOURCE_NOT_SET -> throw new IndexShapeException(
                    req.shapeId(),
                    req.location(),
                    "IndexValueSource must set field_path, cel, or literal");
        };
    }

    static List<FieldDescriptor> compileFilterCel(
            String shapeId, String filterCel, IndexShapeScope scope, CelEvaluator celEvaluator) {
        CelAbstractSyntaxTree ast;
        try {
            ast = celEvaluator.ast(filterCel);
        } catch (CelEvaluationException e) {
            throw new IndexShapeException(
                    shapeId, "filter_cel", "Invalid filter_cel: " + e.getMessage(), e);
        }
        if (ast.getResultType().kind() != CelKind.BOOL) {
            throw new IndexShapeException(
                    shapeId,
                    "filter_cel",
                    "filter_cel must evaluate to bool, got " + ast.getResultType());
        }
        CelFieldReferences.Analysis analysis =
                CelFieldReferences.analyze(ast, scope.messageVariables());
        return analysis.fields();
    }

    private static TypedValuePlan compileCelSource(String expression, ValueCompileRequest req) {
        String trimmed = expression.trim();
        if (trimmed.isEmpty()) {
            throw new IndexShapeException(
                    req.shapeId(), req.location(), "CEL expression must not be blank");
        }
        CelAbstractSyntaxTree ast;
        try {
            ast = req.celEvaluator().ast(trimmed);
        } catch (CelEvaluationException e) {
            throw new IndexShapeException(
                    req.shapeId(), req.location(), "CEL compilation failed: " + e.getMessage(), e);
        }

        CelType resultType = ast.getResultType();
        boolean isList = resultType.kind() == CelKind.LIST;
        if (isList && !req.allowRepeated()) {
            throw new IndexShapeException(
                    req.shapeId(),
                    req.location(),
                    "CEL expression returns list type " + resultType
                            + " for singular target '" + req.location() + "'");
        }
        CelType elementCelType = isList ? ((ListType) resultType).elemType() : resultType;
        Map<String, Descriptor> msgVars = req.scope().messageVariables();
        ProtoMapping celProto = mapCelTypeToProto(
                req.shapeId(), req.location(), elementCelType, msgVars.values());

        List<FieldDescriptor> contributors = resolveCelContributors(ast, req.scope(), msgVars);
        CelEvaluator evaluatorHandle = req.celEvaluator();
        String shapeId = req.shapeId();
        String location = req.location();
        CompiledIndexShape.ValueEvaluator evaluator = scopeVars -> {
            try {
                return evaluatorHandle.evaluateValue(trimmed, scopeVars);
            } catch (CelEvaluationException e) {
                throw new IndexShapeException(
                        shapeId, location, "CEL evaluation failed: " + e.getMessage(), e);
            }
        };
        return new TypedValuePlan(
                evaluator,
                celProto.protoType(),
                celProto.messageType(),
                isList,
                true,
                contributors);
    }

    private static List<FieldDescriptor> resolveCelContributors(
            CelAbstractSyntaxTree ast, IndexShapeScope scope, Map<String, Descriptor> msgVars) {
        CelFieldReferences.Analysis analysis = CelFieldReferences.analyze(ast, msgVars);
        Set<FieldDescriptor> contributors = new LinkedHashSet<>(analysis.fields());
        for (FieldDescriptor field : analysis.fields()) {
            if (field.getContainingType().getOptions().getMapEntry()) {
                for (Map.Entry<String, Descriptor> entry : msgVars.entrySet()) {
                    if (entry.getValue() == field.getContainingType()) {
                        contributors.addAll(scope.lineageForVariable(entry.getKey()));
                    }
                }
            }
        }
        for (String wholeVar : analysis.wholeMessageVariables()) {
            contributors.addAll(scope.lineageForVariable(wholeVar));
            Descriptor msg = msgVars.get(wholeVar);
            if (msg != null) {
                contributors.addAll(msg.getFields());
            }
        }
        return List.copyOf(contributors);
    }

    private static ProtoMapping mapCelTypeToProto(
            String shapeId, String location, CelType celType, Collection<Descriptor> reachableMessages) {
        return switch (celType.kind()) {
            case STRING -> new ProtoMapping(FieldDescriptorProto.Type.TYPE_STRING, null);
            case BOOL -> new ProtoMapping(FieldDescriptorProto.Type.TYPE_BOOL, null);
            case INT -> new ProtoMapping(FieldDescriptorProto.Type.TYPE_INT64, null);
            case UINT -> new ProtoMapping(FieldDescriptorProto.Type.TYPE_UINT64, null);
            case DOUBLE -> new ProtoMapping(FieldDescriptorProto.Type.TYPE_DOUBLE, null);
            case BYTES -> new ProtoMapping(FieldDescriptorProto.Type.TYPE_BYTES, null);
            case TIMESTAMP -> new ProtoMapping(
                    FieldDescriptorProto.Type.TYPE_MESSAGE, Timestamp.getDescriptor());
            case DURATION -> new ProtoMapping(
                    FieldDescriptorProto.Type.TYPE_MESSAGE, Duration.getDescriptor());
            case STRUCT -> {
                Descriptor found = findReachableMessage(celType.name(), reachableMessages);
                if (found == null) {
                    throw new IndexShapeException(
                            shapeId,
                            location,
                            "CEL expression produces unresolved protobuf type '" + celType.name() + "'");
                }
                yield new ProtoMapping(FieldDescriptorProto.Type.TYPE_MESSAGE, found);
            }
            default -> throw new IndexShapeException(
                    shapeId,
                    location,
                    "CEL expression produces unsupported index field type '" + celType + "'");
        };
    }

    private static Descriptor findReachableMessage(String fullName, Collection<Descriptor> roots) {
        Set<String> visited = new LinkedHashSet<>();
        for (Descriptor root : roots) {
            Descriptor found = searchDescriptor(root, fullName, visited);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static Descriptor searchDescriptor(
            Descriptor current, String targetName, Set<String> visited) {
        if (!visited.add(current.getFullName())) {
            return null;
        }
        if (current.getFullName().equals(targetName)) {
            return current;
        }
        for (Descriptor nested : current.getNestedTypes()) {
            Descriptor found = searchDescriptor(nested, targetName, visited);
            if (found != null) {
                return found;
            }
        }
        for (FieldDescriptor field : current.getFields()) {
            if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                Descriptor found = searchDescriptor(field.getMessageType(), targetName, visited);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }

    private static TypedValuePlan compileLiteralSource(Value literal, ValueCompileRequest req) {
        TypeConverter converter = new TypeConverter();
        FieldIndexHint hint = req.hint();
        return switch (literal.getKindCase()) {
            case STRING_VALUE -> new TypedValuePlan(
                    vars -> literal.getStringValue(),
                    FieldDescriptorProto.Type.TYPE_STRING,
                    null,
                    false,
                    false,
                    List.of());
            case BOOL_VALUE -> new TypedValuePlan(
                    vars -> literal.getBoolValue(),
                    FieldDescriptorProto.Type.TYPE_BOOL,
                    null,
                    false,
                    false,
                    List.of());
            case NUMBER_VALUE -> {
                boolean integralHint = hint != null
                        && (hint.getType() == IndexFieldType.INDEX_FIELD_TYPE_INT32
                                || hint.getType() == IndexFieldType.INDEX_FIELD_TYPE_INT64);
                FieldDescriptorProto.Type type = integralHint
                        ? (hint.getType() == IndexFieldType.INDEX_FIELD_TYPE_INT32
                                ? FieldDescriptorProto.Type.TYPE_INT32
                                : FieldDescriptorProto.Type.TYPE_INT64)
                        : FieldDescriptorProto.Type.TYPE_DOUBLE;
                Object val = integralHint
                        ? (long) literal.getNumberValue()
                        : literal.getNumberValue();
                yield new TypedValuePlan(vars -> val, type, null, false, false, List.of());
            }
            case LIST_VALUE -> {
                if (!req.allowRepeated()) {
                    throw new IndexShapeException(
                            req.shapeId(),
                            req.location(),
                            "List literal requires repeated=true on IndexShapeField");
                }
                List<Value> values = literal.getListValue().getValuesList();
                if (values.isEmpty()) {
                    throw new IndexShapeException(
                            req.shapeId(), req.location(), "List literal must not be empty");
                }
                ValueCompileRequest elemReq = new ValueCompileRequest(
                        req.shapeId(), req.location(), req.scope(), req.celEvaluator(), false, hint);
                TypedValuePlan firstElem = compileLiteralSource(values.getFirst(), elemReq);
                Object converted = converter.fromValue(literal);
                yield new TypedValuePlan(
                        vars -> converted,
                        firstElem.protoType(),
                        null,
                        true,
                        false,
                        List.of());
            }
            default -> throw new IndexShapeException(
                    req.shapeId(),
                    req.location(),
                    "Unsupported literal kind " + literal.getKindCase());
        };
    }
}
