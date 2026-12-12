package ai.protomolt.proto.cel;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.ast.CelExpr;
import dev.cel.common.types.CelKind;
import dev.cel.common.types.CelType;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Statically extracts every protobuf {@link FieldDescriptor} referenced by a type-checked
 * {@link CelAbstractSyntaxTree}, including field accesses inside list/map comprehensions,
 * ternary branches, and helper calls.
 */
public final class CelFieldReferences {

    /**
     * Result of analyzing a checked CEL AST against bound root message descriptors.
     *
     * @param fields all protobuf fields accessed anywhere in the expression
     * @param wholeMessageVariables bound root message variable names used directly as whole
     *        message values rather than narrowed through field selection
     */
    public record Analysis(
            List<FieldDescriptor> fields,
            Set<String> wholeMessageVariables) {

        /** Validates and copies analysis collections. */
        public Analysis {
            fields = List.copyOf(Objects.requireNonNull(fields, "fields"));
            wholeMessageVariables = Set.copyOf(Objects.requireNonNull(
                    wholeMessageVariables, "wholeMessageVariables"));
        }
    }

    private CelFieldReferences() {
    }

    private record WalkContext(
            CelAbstractSyntaxTree ast,
            Map<String, Descriptor> rootVariables,
            Map<String, Descriptor> typesByFullName,
            Set<FieldDescriptor> fields,
            Set<String> wholeVars) {
    }

    /**
     * Analyzes {@code ast} against the bound message variables {@code rootVariables}
     * (variable name to protobuf {@link Descriptor}).
     *
     * @param ast a type-checked CEL abstract syntax tree
     * @param rootVariables root message bindings declared in the CEL environment
     * @return the statically referenced protobuf fields and whole-message variable uses
     */
    public static Analysis analyze(
            CelAbstractSyntaxTree ast,
            Map<String, Descriptor> rootVariables) {
        Objects.requireNonNull(ast, "ast");
        Objects.requireNonNull(rootVariables, "rootVariables");
        Map<String, Descriptor> typesByFullName = new HashMap<>();
        for (Descriptor root : rootVariables.values()) {
            indexReachableTypes(root, typesByFullName);
        }

        WalkContext ctx = new WalkContext(
                ast, rootVariables, typesByFullName, new LinkedHashSet<>(), new LinkedHashSet<>());
        walk(ast.getExpr(), ctx, false, new HashSet<>());
        return new Analysis(List.copyOf(ctx.fields()), ctx.wholeVars());
    }

    private static void walk(
            CelExpr expr,
            WalkContext ctx,
            boolean directSelectOperand,
            Set<String> shadowedVars) {
        switch (expr.getKind()) {
            case IDENT -> {
                String name = expr.ident().name();
                if (!directSelectOperand
                        && !shadowedVars.contains(name)
                        && ctx.rootVariables().containsKey(name)) {
                    ctx.wholeVars().add(name);
                }
            }
            case SELECT -> {
                CelExpr operand = expr.select().operand();
                CelType operandType = ctx.ast().getType(operand.id()).orElse(null);
                if (operandType != null && operandType.kind() == CelKind.STRUCT) {
                    Descriptor messageType = ctx.typesByFullName().get(operandType.name());
                    if (messageType != null) {
                        FieldDescriptor field = messageType.findFieldByName(expr.select().field());
                        if (field != null) {
                            ctx.fields().add(field);
                        }
                    }
                }
                walk(operand, ctx, true, shadowedVars);
            }
            case CALL -> {
                expr.call().target().ifPresent(target -> walk(target, ctx, false, shadowedVars));
                for (CelExpr arg : expr.call().args()) {
                    walk(arg, ctx, false, shadowedVars);
                }
            }
            case LIST -> {
                for (CelExpr element : expr.list().elements()) {
                    walk(element, ctx, false, shadowedVars);
                }
            }
            case STRUCT -> {
                String typeName = expr.struct().messageName();
                Descriptor createdType = ctx.typesByFullName().get(typeName);
                for (CelExpr.CelStruct.Entry entry : expr.struct().entries()) {
                    if (createdType != null) {
                        FieldDescriptor targetField = createdType.findFieldByName(entry.fieldKey());
                        if (targetField != null) {
                            ctx.fields().add(targetField);
                        }
                    }
                    walk(entry.value(), ctx, false, shadowedVars);
                }
            }
            case MAP -> {
                for (CelExpr.CelMap.Entry entry : expr.map().entries()) {
                    walk(entry.key(), ctx, false, shadowedVars);
                    walk(entry.value(), ctx, false, shadowedVars);
                }
            }
            case COMPREHENSION -> {
                var comp = expr.comprehension();
                walk(comp.iterRange(), ctx, false, shadowedVars);
                walk(comp.accuInit(), ctx, false, shadowedVars);
                Set<String> innerShadowed = new HashSet<>(shadowedVars);
                if (!comp.iterVar().isEmpty()) {
                    innerShadowed.add(comp.iterVar());
                }
                if (!comp.iterVar2().isEmpty()) {
                    innerShadowed.add(comp.iterVar2());
                }
                if (!comp.accuVar().isEmpty()) {
                    innerShadowed.add(comp.accuVar());
                }
                walk(comp.loopCondition(), ctx, false, innerShadowed);
                walk(comp.loopStep(), ctx, false, innerShadowed);
                walk(comp.result(), ctx, false, innerShadowed);
            }
            default -> {
            }
        }
    }

    private static void indexReachableTypes(Descriptor type, Map<String, Descriptor> out) {
        if (out.putIfAbsent(type.getFullName(), type) != null) {
            return;
        }
        for (Descriptor nested : type.getNestedTypes()) {
            indexReachableTypes(nested, out);
        }
        for (FieldDescriptor field : type.getFields()) {
            if (field.isMapField()) {
                FieldDescriptor valField = field.getMessageType().findFieldByNumber(2);
                if (valField != null && valField.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                    indexReachableTypes(valField.getMessageType(), out);
                }
            } else if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                indexReachableTypes(field.getMessageType(), out);
            }
        }
    }
}
