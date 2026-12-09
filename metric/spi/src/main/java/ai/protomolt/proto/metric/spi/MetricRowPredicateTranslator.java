package ai.protomolt.proto.metric.spi;

import ai.protomolt.proto.metric.spi.CompiledMetricQuery.DateRangeFilter;
import ai.protomolt.proto.metric.spi.CompiledMetricQuery.DimensionKind;
import ai.protomolt.proto.metric.spi.CompiledMetricQuery.EqualsFilter;
import ai.protomolt.proto.metric.spi.CompiledMetricQuery.NumericRangeFilter;
import ai.protomolt.proto.metric.spi.CompiledMetricQuery.RowPredicate;
import ai.protomolt.proto.metric.spi.MetricMapping.FieldKind;
import ai.protomolt.proto.metric.spi.MetricMapping.MetricMember;
import ai.protomolt.proto.metric.spi.MetricRowPredicates.ResolvedTarget;
import dev.cel.common.ast.CelConstant;
import dev.cel.common.ast.CelExpr;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Inspects parsed CEL row-filter ASTs for referenced public members and lowers
 * type-checked boolean CEL expressions into engine-neutral {@link RowPredicate}
 * trees.
 */
final class MetricRowPredicateTranslator {

    private static final String THIS_VAR = "this";
    private static final String THIS_PREFIX = "this.";
    private static final String TRUE_LITERAL = "true";
    private static final String FALSE_LITERAL = "false";
    private static final String NULL_LITERAL = "null";
    private static final String OP_AND = "_&&_";
    private static final String OP_OR = "_||_";
    private static final String OP_NOT = "!_";
    private static final String OP_EQ = "_==_";
    private static final String OP_NE = "_!=_";
    private static final String OP_LT = "_<_";
    private static final String OP_LE = "_<=_";
    private static final String OP_GT = "_>_";
    private static final String OP_GE = "_>=_";
    private static final String OP_NEGATE = "-_";
    private static final String FN_IN_MACRO = "@in";
    private static final String FN_IN = "_in_";
    private static final String FN_TIMESTAMP = "timestamp";

    private final MetricMapping mapping;
    private final String source;
    private final Map<String, ResolvedTarget> targets;

    private MetricRowPredicateTranslator(
            MetricMapping mapping, String source, Map<String, ResolvedTarget> targets) {
        this.mapping = mapping;
        this.source = source;
        this.targets = targets;
    }

    static Set<String> collectReferencedMembers(
            MetricMapping mapping, Map<String, ResolvedTarget> targets, CelExpr expr) {
        Set<String> referenced = new LinkedHashSet<>();
        collectReferencedMembersInto(mapping, targets, expr, referenced);
        return Set.copyOf(referenced);
    }

    static RowPredicate translate(
            MetricMapping mapping,
            String source,
            Map<String, ResolvedTarget> targets,
            CelExpr expr) {
        return new MetricRowPredicateTranslator(mapping, source, targets).translateExpr(expr);
    }

    private static void collectReferencedMembersInto(
            MetricMapping mapping,
            Map<String, ResolvedTarget> targets,
            CelExpr expr,
            Set<String> out) {
        switch (expr.getKind()) {
            case SELECT, IDENT -> {
                String path = extractReferencePath(expr);
                if (path != null) {
                    ResolvedTarget target = targets.get(path);
                    if (target != null) {
                        out.add(target.member());
                        for (MetricMember member : mapping.members().values()) {
                            if (!member.fieldPath().isEmpty()
                                    && (member.fieldPath().equals(target.fieldPath())
                                            || member.fieldName().equals(target.fieldName()))) {
                                out.add(member.name());
                            }
                        }
                    } else if (mapping.members().containsKey(path)) {
                        out.add(path);
                    }
                }
            }
            case CALL -> {
                CelExpr.CelCall call = expr.call();
                call.target().ifPresent(
                        t -> collectReferencedMembersInto(mapping, targets, t, out));
                for (CelExpr arg : call.args()) {
                    collectReferencedMembersInto(mapping, targets, arg, out);
                }
            }
            case LIST -> {
                for (CelExpr elem : expr.list().elements()) {
                    collectReferencedMembersInto(mapping, targets, elem, out);
                }
            }
            default -> {
            }
        }
    }

    private RowPredicate translateExpr(CelExpr expr) {
        return switch (expr.getKind()) {
            case CALL -> translateCall(expr.call());
            case SELECT, IDENT -> {
                ResolvedTarget target = resolveTarget(expr);
                if (target.kind() != FieldKind.BOOLEAN) {
                    throw new MetricRefusal(MetricRefusal.UNSUPPORTED_FILTER,
                            "CEL row filter '" + source + "' uses '" + target.member()
                                    + "' as a standalone predicate, but its type is "
                                    + target.kind() + ", not BOOLEAN",
                            List.of());
                }
                yield new RowPredicate.Terms(new EqualsFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        DimensionKind.BOOLEAN, List.of(TRUE_LITERAL)));
            }
            default -> throw new MetricRefusal(MetricRefusal.UNSUPPORTED_FILTER,
                    "CEL row filter '" + source + "' on '" + mapping.subject()
                            + "' must be a boolean predicate over mapping fields, got "
                            + expr.getKind(),
                    List.of());
        };
    }

    private RowPredicate translateCall(CelExpr.CelCall call) {
        String fn = call.function();
        return switch (fn) {
            case OP_AND -> {
                List<RowPredicate> children = new ArrayList<>();
                for (CelExpr arg : call.args()) {
                    RowPredicate child = translateExpr(arg);
                    if (child instanceof RowPredicate.And and) {
                        children.addAll(and.children());
                    } else {
                        children.add(child);
                    }
                }
                yield new RowPredicate.And(children);
            }
            case OP_OR -> {
                List<RowPredicate> children = new ArrayList<>();
                for (CelExpr arg : call.args()) {
                    RowPredicate child = translateExpr(arg);
                    if (child instanceof RowPredicate.Or or) {
                        children.addAll(or.children());
                    } else {
                        children.add(child);
                    }
                }
                yield new RowPredicate.Or(children);
            }
            case OP_NOT -> {
                if (call.args().size() != 1) {
                    throw unsupported("negation expects 1 argument");
                }
                RowPredicate inner = translateExpr(call.args().get(0));
                Set<String> fieldNames = new LinkedHashSet<>();
                List<String> fieldPaths = new ArrayList<>();
                collectFields(inner, fieldNames, fieldPaths);
                yield new RowPredicate.Not(inner, fieldNames, fieldPaths);
            }
            case OP_EQ, OP_NE -> translateEquality(call, OP_NE.equals(fn));
            case FN_IN_MACRO, FN_IN -> translateIn(call);
            case OP_LT, OP_LE, OP_GT, OP_GE -> translateComparison(call, fn);
            default -> throw unsupported("unsupported operator or function '" + fn + "'");
        };
    }

    private RowPredicate translateEquality(CelExpr.CelCall call, boolean negated) {
        if (call.args().size() != 2) {
            throw unsupported("equality expects 2 arguments");
        }
        CelExpr left = call.args().get(0);
        CelExpr right = call.args().get(1);
        CelExpr refExpr;
        CelExpr litExpr;
        if (isReference(left) && !isReference(right)) {
            refExpr = left;
            litExpr = right;
        } else if (!isReference(left) && isReference(right)) {
            refExpr = right;
            litExpr = left;
        } else {
            throw unsupported("equality must compare a field or member to a literal value");
        }
        ResolvedTarget target = resolveTarget(refExpr);
        RowPredicate positive = switch (target.kind()) {
            case KEYWORD -> {
                String value = expectStringLiteral(litExpr, target.member());
                if (value.isEmpty()) {
                    throw unsupported(
                            "string literal on '" + target.member() + "' must not be empty");
                }
                yield new RowPredicate.Terms(new EqualsFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        DimensionKind.TERM, List.of(value)));
            }
            case BOOLEAN -> {
                boolean value = expectBoolLiteral(litExpr, target.member());
                yield new RowPredicate.Terms(new EqualsFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        DimensionKind.BOOLEAN, List.of(Boolean.toString(value))));
            }
            case NUMERIC -> {
                NumericLiteral num = expectNumericLiteral(litExpr, target.member());
                yield new RowPredicate.NumericRange(exactNumericRange(target, num));
            }
            case DATE -> {
                long epochMillis = expectTimestampMillis(litExpr, target.member());
                yield new RowPredicate.DateRange(new DateRangeFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        epochMillis, epochMillis));
            }
            case TREE_PATH -> throw unsupported(
                    "TREE_PATH member '" + target.member()
                            + "' filters by prefix, not CEL equality");
            case SYNTHETIC -> throw unsupported(
                    "synthetic member '" + target.member() + "' cannot be filtered in CEL");
        };
        if (!negated) {
            return positive;
        }
        return new RowPredicate.Not(
                positive, Set.of(target.fieldName()), List.of(target.fieldPath()));
    }

    private RowPredicate translateIn(CelExpr.CelCall call) {
        if (call.args().size() != 2) {
            throw unsupported("'in' expects a field and a literal list");
        }
        CelExpr left = call.args().get(0);
        CelExpr right = call.args().get(1);
        if (!isReference(left) || right.getKind() != CelExpr.ExprKind.Kind.LIST) {
            throw unsupported("'in' must test a field or member against a literal list");
        }
        List<CelExpr> elements = right.list().elements();
        if (elements.isEmpty()) {
            throw unsupported("'in' list must not be empty");
        }
        ResolvedTarget target = resolveTarget(left);
        return switch (target.kind()) {
            case KEYWORD -> {
                List<String> values = new ArrayList<>(elements.size());
                for (CelExpr elem : elements) {
                    String val = expectStringLiteral(elem, target.member());
                    if (val.isEmpty()) {
                        throw unsupported("'in' list on '" + target.member()
                                + "' contains an empty string");
                    }
                    values.add(val);
                }
                yield new RowPredicate.Terms(new EqualsFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        DimensionKind.TERM, values));
            }
            case BOOLEAN -> {
                List<String> values = new ArrayList<>(elements.size());
                for (CelExpr elem : elements) {
                    boolean val = expectBoolLiteral(elem, target.member());
                    values.add(Boolean.toString(val));
                }
                yield new RowPredicate.Terms(new EqualsFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        DimensionKind.BOOLEAN, values));
            }
            case NUMERIC -> {
                List<RowPredicate> branches = new ArrayList<>(elements.size());
                for (CelExpr elem : elements) {
                    NumericLiteral num = expectNumericLiteral(elem, target.member());
                    branches.add(new RowPredicate.NumericRange(exactNumericRange(target, num)));
                }
                yield branches.size() == 1 ? branches.get(0) : new RowPredicate.Or(branches);
            }
            default -> throw unsupported(
                    "'in' is not supported on " + target.kind()
                            + " member '" + target.member() + "'");
        };
    }

    private RowPredicate translateComparison(CelExpr.CelCall call, String operator) {
        if (call.args().size() != 2) {
            throw unsupported("comparison expects 2 arguments");
        }
        CelExpr left = call.args().get(0);
        CelExpr right = call.args().get(1);
        CelExpr refExpr;
        CelExpr litExpr;
        String op;
        if (isReference(left) && !isReference(right)) {
            refExpr = left;
            litExpr = right;
            op = operator;
        } else if (!isReference(left) && isReference(right)) {
            refExpr = right;
            litExpr = left;
            op = flipOperator(operator);
        } else {
            throw unsupported("comparison must compare a field or member to a literal value");
        }
        ResolvedTarget target = resolveTarget(refExpr);
        return switch (target.kind()) {
            case NUMERIC -> translateNumericComparison(target, litExpr, op);
            case DATE -> translateDateComparison(target, litExpr, op);
            default -> throw unsupported(
                    "ordered comparison is only supported on NUMERIC or DATE members, got "
                            + target.kind() + " on '" + target.member() + "'");
        };
    }

    private RowPredicate translateNumericComparison(
            ResolvedTarget target, CelExpr litExpr, String op) {
        NumericLiteral num = expectNumericLiteral(litExpr, target.member());
        if (!target.floating() && num.integral()) {
            long bound = num.longValue();
            try {
                NumericRangeFilter filter = switch (op) {
                    case OP_GE -> NumericRangeFilter.ofLong(
                            target.member(), target.fieldName(), target.fieldPath(),
                            bound, null);
                    case OP_GT -> NumericRangeFilter.ofLong(
                            target.member(), target.fieldName(), target.fieldPath(),
                            Math.addExact(bound, 1L), null);
                    case OP_LE -> NumericRangeFilter.ofLong(
                            target.member(), target.fieldName(), target.fieldPath(),
                            null, bound);
                    case OP_LT -> NumericRangeFilter.ofLong(
                            target.member(), target.fieldName(), target.fieldPath(),
                            null, Math.subtractExact(bound, 1L));
                    default -> throw unsupported("unexpected operator " + op);
                };
                return new RowPredicate.NumericRange(filter);
            } catch (ArithmeticException e) {
                throw unsupported("integer comparison bound overflows 64-bit integer range");
            }
        }
        double bound = num.doubleValue();
        NumericRangeFilter filter = switch (op) {
            case OP_GE -> NumericRangeFilter.ofDouble(
                    target.member(), target.fieldName(), target.fieldPath(),
                    bound, true, null, true);
            case OP_GT -> NumericRangeFilter.ofDouble(
                    target.member(), target.fieldName(), target.fieldPath(),
                    bound, false, null, true);
            case OP_LE -> NumericRangeFilter.ofDouble(
                    target.member(), target.fieldName(), target.fieldPath(),
                    null, true, bound, true);
            case OP_LT -> NumericRangeFilter.ofDouble(
                    target.member(), target.fieldName(), target.fieldPath(),
                    null, true, bound, false);
            default -> throw unsupported("unexpected operator " + op);
        };
        return new RowPredicate.NumericRange(filter);
    }

    private RowPredicate translateDateComparison(
            ResolvedTarget target, CelExpr litExpr, String op) {
        long epochMillis = expectTimestampMillis(litExpr, target.member());
        DateRangeFilter filter;
        try {
            filter = switch (op) {
                case OP_GE -> new DateRangeFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        epochMillis, null);
                case OP_GT -> new DateRangeFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        Math.addExact(epochMillis, 1L), null);
                case OP_LE -> new DateRangeFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        null, epochMillis);
                case OP_LT -> new DateRangeFilter(
                        target.member(), target.fieldName(), target.fieldPath(),
                        null, Math.subtractExact(epochMillis, 1L));
                default -> throw unsupported("unexpected operator " + op);
            };
        } catch (ArithmeticException e) {
            throw unsupported(
                    "timestamp comparison bound overflows the epoch-millisecond range");
        }
        return new RowPredicate.DateRange(filter);
    }

    private static NumericRangeFilter exactNumericRange(
            ResolvedTarget target, NumericLiteral num) {
        return (!target.floating() && num.integral())
                ? NumericRangeFilter.ofLong(
                        target.member(), target.fieldName(), target.fieldPath(),
                        num.longValue(), num.longValue())
                : NumericRangeFilter.ofDouble(
                        target.member(), target.fieldName(), target.fieldPath(),
                        num.doubleValue(), true, num.doubleValue(), true);
    }

    private static String flipOperator(String op) {
        return switch (op) {
            case OP_LT -> OP_GT;
            case OP_LE -> OP_GE;
            case OP_GT -> OP_LT;
            case OP_GE -> OP_LE;
            default -> op;
        };
    }

    private static void collectFields(
            RowPredicate predicate, Set<String> fieldNames, List<String> fieldPaths) {
        switch (predicate) {
            case RowPredicate.And and -> {
                for (RowPredicate child : and.children()) {
                    collectFields(child, fieldNames, fieldPaths);
                }
            }
            case RowPredicate.Or or -> {
                for (RowPredicate child : or.children()) {
                    collectFields(child, fieldNames, fieldPaths);
                }
            }
            case RowPredicate.Not not -> {
                fieldNames.addAll(not.fieldNames());
                for (String path : not.fieldPaths()) {
                    if (!fieldPaths.contains(path)) {
                        fieldPaths.add(path);
                    }
                }
            }
            case RowPredicate.Terms terms -> {
                fieldNames.add(terms.filter().fieldName());
                if (!fieldPaths.contains(terms.filter().fieldPath())) {
                    fieldPaths.add(terms.filter().fieldPath());
                }
            }
            case RowPredicate.NumericRange num -> {
                fieldNames.add(num.filter().fieldName());
                if (!fieldPaths.contains(num.filter().fieldPath())) {
                    fieldPaths.add(num.filter().fieldPath());
                }
            }
            case RowPredicate.DateRange date -> {
                fieldNames.add(date.filter().fieldName());
                if (!fieldPaths.contains(date.filter().fieldPath())) {
                    fieldPaths.add(date.filter().fieldPath());
                }
            }
        }
    }

    private static boolean isReference(CelExpr expr) {
        if (expr.getKind() == CelExpr.ExprKind.Kind.SELECT) {
            return extractReferencePath(expr) != null;
        }
        if (expr.getKind() == CelExpr.ExprKind.Kind.IDENT) {
            String name = expr.ident().name();
            return !TRUE_LITERAL.equals(name)
                    && !FALSE_LITERAL.equals(name)
                    && !NULL_LITERAL.equals(name);
        }
        return false;
    }

    private static String extractReferencePath(CelExpr expr) {
        if (expr.getKind() == CelExpr.ExprKind.Kind.IDENT) {
            String name = expr.ident().name();
            if (THIS_VAR.equals(name) || TRUE_LITERAL.equals(name)
                    || FALSE_LITERAL.equals(name) || NULL_LITERAL.equals(name)) {
                return null;
            }
            return name.startsWith(THIS_PREFIX) ? name.substring(THIS_PREFIX.length()) : name;
        }
        List<String> parts = new ArrayList<>();
        CelExpr current = expr;
        while (current.getKind() == CelExpr.ExprKind.Kind.SELECT) {
            CelExpr.CelSelect select = current.select();
            if (select.testOnly()) {
                return null;
            }
            parts.add(0, select.field());
            current = select.operand();
        }
        if (current.getKind() != CelExpr.ExprKind.Kind.IDENT) {
            return null;
        }
        String root = current.ident().name();
        if (!THIS_VAR.equals(root)) {
            parts.add(0, root);
        }
        return parts.isEmpty() ? null : String.join(".", parts);
    }

    private ResolvedTarget resolveTarget(CelExpr expr) {
        String path = extractReferencePath(expr);
        if (path == null) {
            throw unsupported("expected a member or field reference");
        }
        MetricMember directMember = mapping.members().get(path);
        if (directMember != null) {
            if (directMember.calculated() || directMember.fieldName().isEmpty()
                    || directMember.kind() == FieldKind.SYNTHETIC) {
                throw new MetricRefusal(MetricRefusal.UNSUPPORTED_FILTER,
                        "CEL row filter '" + source + "' on '" + mapping.subject()
                                + "' cannot filter on synthetic or calculated member '"
                                + directMember.name() + "'",
                        List.of());
            }
            if (directMember.kind() == FieldKind.TREE_PATH) {
                throw new MetricRefusal(MetricRefusal.UNSUPPORTED_FILTER,
                        "CEL row filter '" + source + "' on '" + mapping.subject()
                                + "' cannot filter on TREE_PATH member '" + directMember.name()
                                + "'; use a prefix filter",
                        List.of());
            }
        }
        ResolvedTarget target = targets.get(path);
        if (target == null) {
            throw new MetricRefusal(MetricRefusal.UNKNOWN_MEMBER,
                    "CEL row filter '" + source + "' on '" + mapping.subject()
                            + "' references unknown member or field '" + path + "'",
                    mapping.memberNames());
        }
        return target;
    }

    private String expectStringLiteral(CelExpr expr, String member) {
        if (expr.getKind() == CelExpr.ExprKind.Kind.CONSTANT
                && expr.constant().getKind() == CelConstant.Kind.STRING_VALUE) {
            return expr.constant().stringValue();
        }
        throw unsupported("expected a string literal for '" + member + "'");
    }

    private boolean expectBoolLiteral(CelExpr expr, String member) {
        if (expr.getKind() == CelExpr.ExprKind.Kind.CONSTANT
                && expr.constant().getKind() == CelConstant.Kind.BOOLEAN_VALUE) {
            return expr.constant().booleanValue();
        }
        throw unsupported("expected a boolean literal for '" + member + "'");
    }

    private NumericLiteral expectNumericLiteral(CelExpr expr, String member) {
        if (expr.getKind() == CelExpr.ExprKind.Kind.CONSTANT) {
            CelConstant constant = expr.constant();
            return switch (constant.getKind()) {
                case INT64_VALUE -> new NumericLiteral(
                        true, constant.int64Value(), constant.int64Value());
                case UINT64_VALUE -> {
                    long raw = constant.uint64Value().longValue();
                    if (raw < 0) {
                        throw unsupported("numeric literal for '" + member
                                + "' exceeds the signed 64-bit integer range");
                    }
                    yield new NumericLiteral(true, raw, raw);
                }
                case DOUBLE_VALUE -> {
                    double d = constant.doubleValue();
                    if (!Double.isFinite(d)) {
                        throw unsupported(
                                "numeric literal for '" + member + "' must be finite");
                    }
                    yield new NumericLiteral(false, 0L, d);
                }
                default -> throw unsupported("expected a numeric literal for '" + member + "'");
            };
        }
        if (expr.getKind() == CelExpr.ExprKind.Kind.CALL
                && OP_NEGATE.equals(expr.call().function())
                && expr.call().args().size() == 1) {
            NumericLiteral inner = expectNumericLiteral(expr.call().args().get(0), member);
            if (inner.integral()) {
                long neg;
                try {
                    neg = Math.negateExact(inner.longValue());
                } catch (ArithmeticException e) {
                    throw unsupported("negated numeric literal for '" + member
                            + "' overflows the signed 64-bit integer range");
                }
                return new NumericLiteral(true, neg, neg);
            }
            return new NumericLiteral(false, 0L, -inner.doubleValue());
        }
        throw unsupported("expected a numeric literal for '" + member + "'");
    }

    private long expectTimestampMillis(CelExpr expr, String member) {
        String text = null;
        if (expr.getKind() == CelExpr.ExprKind.Kind.CALL
                && FN_TIMESTAMP.equals(expr.call().function())
                && expr.call().args().size() == 1) {
            text = expectStringLiteral(expr.call().args().get(0), member);
        } else if (expr.getKind() == CelExpr.ExprKind.Kind.CONSTANT
                && expr.constant().getKind() == CelConstant.Kind.STRING_VALUE) {
            text = expr.constant().stringValue();
        }
        if (text == null) {
            throw unsupported(
                    "expected timestamp(\"...\") or ISO-8601 date literal for '" + member + "'");
        }
        try {
            if (text.contains("T")) {
                return Instant.parse(text).toEpochMilli();
            }
            return LocalDate.parse(text).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        } catch (DateTimeParseException e) {
            throw unsupported(
                    "invalid timestamp or ISO date '" + text + "' for '" + member + "'");
        }
    }

    private MetricRefusal unsupported(String detail) {
        return new MetricRefusal(MetricRefusal.UNSUPPORTED_FILTER,
                "CEL row filter '" + source + "' on '" + mapping.subject()
                        + "' is not supported: " + detail,
                List.of());
    }

    private record NumericLiteral(boolean integral, long longValue, double doubleValue) {
    }
}
