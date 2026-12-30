package ai.protomolt.proto.graph;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.Triple;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.OpLib;
import org.apache.jena.sparql.algebra.OpVars;
import org.apache.jena.sparql.algebra.TransformCopy;
import org.apache.jena.sparql.algebra.Transformer;
import org.apache.jena.sparql.algebra.op.Op2;
import org.apache.jena.sparql.algebra.op.OpAssign;
import org.apache.jena.sparql.algebra.op.OpBGP;
import org.apache.jena.sparql.algebra.op.OpConditional;
import org.apache.jena.sparql.algebra.op.OpDisjunction;
import org.apache.jena.sparql.algebra.op.OpFilter;
import org.apache.jena.sparql.algebra.op.OpGraph;
import org.apache.jena.sparql.algebra.op.OpJoin;
import org.apache.jena.sparql.algebra.op.OpLeftJoin;
import org.apache.jena.sparql.algebra.op.OpPath;
import org.apache.jena.sparql.algebra.op.OpQuadPattern;
import org.apache.jena.sparql.algebra.op.OpSequence;
import org.apache.jena.sparql.algebra.op.OpTable;
import org.apache.jena.sparql.algebra.op.OpUnion;
import org.apache.jena.sparql.algebra.optimize.TransformFilterEquality;
import org.apache.jena.sparql.core.BasicPattern;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.core.VarExprList;
import org.apache.jena.sparql.engine.binding.BindingFactory;
import org.apache.jena.sparql.expr.E_Equals;
import org.apache.jena.sparql.expr.E_LogicalNot;
import org.apache.jena.sparql.expr.E_LogicalOr;
import org.apache.jena.sparql.expr.E_SameTerm;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunction2;
import org.apache.jena.sparql.expr.ExprLib;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.ExprVar;
import org.apache.jena.sparql.expr.NodeValue;

/**
 * The steps of Jena's optimizer that look up the values of a filter, such as {@code ?x = <a>} or
 * {@code ?x IN (<a>, <b>)}, instead of testing each row. In Jena 6.4.0 they give a row twice if two
 * alternatives are right for it, and they put values where {@link SparqlScopes} says that they may not go.
 */
final class SparqlLookups {
    private SparqlLookups() {
    }

    /** Looks up {@code ?x = <a>}, with the value in the pattern. */
    static final class Equality extends TransformFilterEquality {
        private final SparqlScopes scopes = new SparqlScopes();

        @Override
        public Op transform(OpFilter filter, Op pattern) {
            var tests = new ExprList();
            var others = new ExprList();
            boolean lookups = false;
            Op prepared = pattern;
            for (Expr condition : filter.getExprs()) {
                Lookup lookup = Lookup.of(condition);
                boolean possible = lookup != null && canLookUp(scopes, pattern, lookup.variable);
                if (possible) {
                    prepared = lookup.inConditionsOf(prepared, scopes);
                    lookups = true;
                }
                (lookup == null || possible ? others : tests).add(condition);
            }
            if (tests.isEmpty() && prepared == pattern) {
                return super.transform(filter, pattern);
            }
            return lookups
                    ? OpFilter.filterBy(tests, super.transform(OpFilter.filterDirect(others, prepared), prepared))
                    : filter;
        }
    }

    /**
     * Looks up each value of {@code ?x = <a> || ?x = <b>}, which is also how {@code ?x IN (<a>, <b>)}
     * comes here, with a copy of the pattern for each.
     */
    static final class Disjunction extends TransformCopy {
        private final SparqlScopes scopes = new SparqlScopes();

        @Override
        public Op transform(OpFilter filter, Op pattern) {
            // Jena tests these before the others, which can be an EXISTS.
            var tests = new ExprList();
            var others = new ExprList();
            Op result = pattern;
            for (Expr condition : filter.getExprs()) {
                boolean alternatives = condition instanceof E_LogicalOr;
                Op found = alternatives ? lookUp(condition, result) : null;
                if (found == null) {
                    (alternatives ? tests : others).add(condition);
                } else {
                    result = found;
                }
            }
            if (result == pattern && tests.isEmpty()) {
                return super.transform(filter, pattern);
            }
            tests.addAll(others);
            return tests.isEmpty() ? result : OpFilter.filterDirect(tests, result);
        }

        /** Returns null if a lookup of some values would save nothing. */
        private Op lookUp(Expr condition, Op pattern) {
            Predicate<Var> canLookUp = variable -> canLookUp(scopes, pattern, variable);
            if (pattern instanceof OpUnion union && !alternativesOf(condition).stream().map(Lookup::of)
                    .allMatch(lookup -> lookup != null && canLookUp.test(lookup.variable))) {
                Op left = lookUp(condition, union.getLeft());
                Op right = lookUp(condition, union.getRight());
                return left == null && right == null ? null : OpUnion.create(
                        left == null ? OpFilter.filterDirect(condition, union.getLeft()) : left,
                        right == null ? OpFilter.filterDirect(condition, union.getRight()) : right);
            }
            Alternatives alternatives = Alternatives.of(condition, pattern, scopes, canLookUp);
            if (alternatives.others.isEmpty()) {
                return alternatives.lookUp();
            }
            if (pattern instanceof OpJoin || pattern instanceof OpLeftJoin) {
                // The values may not go into the second part, but the first one can have them for each row.
                var join = (Op2) pattern;
                Alternatives first = Alternatives.of(
                        condition, join.getLeft(), scopes, variable -> scopes.canPutInto(join.getLeft(), variable));
                if (first.others.isEmpty() && !canPutInto(pattern, first)) {
                    return join.copy(first.lookUp(), join.getRight());
                }
            }
            // The others can be true for a row that has no value.
            return !alternatives.found.isEmpty() && canPutInto(pattern, alternatives)
                    ? OpDisjunction.create(alternatives.lookUp(), alternatives.testOthers(pattern)) : null;
        }

        private boolean canPutInto(Op pattern, Alternatives values) {
            return values.found.keySet().stream().allMatch(variable -> scopes.canPutInto(pattern, variable));
        }
    }

    /**
     * The alternatives of a condition.
     *
     * @param found the pattern with the value in it, for each value that can be looked up
     * @param others the alternatives for which each row has to be tested
     */
    private record Alternatives(Map<Var, Map<Node, Op>> found, List<Expr> others) {
        private static Alternatives of(
                Expr condition, Op pattern, SparqlScopes scopes, Predicate<Var> canLookUp) {
            var found = new LinkedHashMap<Var, Map<Node, Op>>();
            var others = new ArrayList<Expr>();
            for (Expr alternative : alternativesOf(condition)) {
                Lookup lookup = Lookup.of(alternative);
                Op rows = lookup == null || !canLookUp.test(lookup.variable) ? null
                        : lookup.in(lookup.inConditionsOf(pattern, scopes));
                if (rows == null) {
                    others.add(alternative);
                } else {
                    found.computeIfAbsent(lookup.variable, variable -> new LinkedHashMap<>()).putIfAbsent(lookup.value, rows);
                }
            }
            return new Alternatives(found, others);
        }

        private Op lookUp() {
            Op all = null;
            var before = new ExprList();
            for (var values : found.entrySet()) {
                Op rows = null;
                for (Op one : values.getValue().values()) {
                    rows = OpDisjunction.create(rows, one);
                }
                // A row that one of the other variables has found already.
                all = OpDisjunction.create(all, before.isEmpty() ? rows : OpFilter.filterDirect(ExprList.copy(before), rows));
                before.addAll(notAgain(values.getKey()));
            }
            return all;
        }

        /**
         * The filter is in an assignment of nothing. For a bare one, Jena takes the conditions from outside
         * out of a list that the other side of a {@code UNION} still needs, and they are lost.
         */
        private Op testOthers(Op pattern) {
            var tests = new ExprList(others.stream().reduce(E_LogicalOr::new).orElseThrow());
            found.keySet().forEach(variable -> tests.addAll(notAgain(variable)));
            return OpAssign.create(OpFilter.filterDirect(tests, pattern), new VarExprList());
        }

        private ExprList notAgain(Var variable) {
            return new ExprList(found.get(variable).keySet().stream().<Expr>map(value ->
                    new NotAgain(new E_SameTerm(new ExprVar(variable), NodeValue.makeNode(value)))).toList());
        }
    }

    /**
     * Looks up a value in a group that begins with more than one {@code OPTIONAL}, such as
     * {@code OPTIONAL { A } OPTIONAL { B } FILTER (?x = <a>)}. The rows are those of A with the value, and
     * only if A has no row at all, those of B with the value. Jena looks it up in both, and then finds
     * rows of B also where A has rows with other values.
     */
    static final class LeadingOptionals extends TransformCopy {
        /** Each one is copied for all that come after it. */
        private static final int MOST = 10;

        private final Set<OpFilter> insideExists;

        /** Not for the filters in an {@code EXISTS}, where the tested row can give the variable its value. */
        LeadingOptionals(Set<OpFilter> insideExists) {
            this.insideExists = insideExists;
        }

        @Override
        public Op transform(OpFilter filter, Op pattern) {
            List<OpLeftJoin> optionals = insideExists.contains(filter) ? List.of() : leadingOptionals(pattern);
            if (!optionals.isEmpty()) {
                var others = new ExprList();
                Op found = null;
                for (Expr condition : filter.getExprs()) {
                    Op rows = found == null ? lookUp(condition, optionals) : null;
                    if (rows == null) {
                        others.add(condition);
                    } else {
                        found = rows;
                    }
                }
                if (found != null) {
                    return others.isEmpty() ? found : OpFilter.filterDirect(others, found);
                }
            }
            return super.transform(filter, pattern);
        }

        /** Returns the first one first, or nothing if copies of them could contain copies again. */
        private static List<OpLeftJoin> leadingOptionals(Op pattern) {
            var optionals = new ArrayList<OpLeftJoin>();
            Op first = pattern;
            while (first instanceof OpLeftJoin join) {
                optionals.addFirst(join);
                first = join.getLeft();
            }
            return optionals.size() > 1 && optionals.size() <= MOST
                    && first instanceof OpTable nothing && nothing.isJoinIdentity()
                    && optionals.stream().allMatch(join -> isPlain(join.getExprs()) && isPlain(join.getRight()))
                    ? optionals : List.of();
        }

        private static boolean isPlain(Op pattern) {
            return switch (pattern) {
                case OpBGP _, OpQuadPattern _, OpPath _ -> true;
                case OpFilter filter -> isPlain(filter.getExprs()) && isPlain(filter.getSubOp());
                case OpGraph _, OpSequence _ -> SparqlScopes.partsOf(pattern).stream().allMatch(LeadingOptionals::isPlain);
                default -> false;
            };
        }

        /** Each copy of a test with {@code RAND()} would give another answer. */
        private static boolean isPlain(ExprList conditions) {
            return conditions == null || SparqlOptimizer.existsIn(conditions) == 0
                    && conditions.getList().stream().allMatch(ExprLib::isStable);
        }

        private static Op lookUp(Expr condition, List<OpLeftJoin> optionals) {
            List<Lookup> lookups = alternativesOf(condition).stream().map(Lookup::of).toList();
            if (lookups.contains(null) || lookups.stream().map(Lookup::variable).distinct().count() > 1) {
                return null;
            }
            Var variable = lookups.getFirst().variable;
            Op all = OpLib.unit();
            Op found = null;
            // One empty row if no optional pattern has a row up to here, or null if a row could lack the variable.
            Op none = OpLib.unit();
            for (OpLeftJoin join : optionals) {
                Op optional = join.getRight();
                if (!OpVars.visibleVars(optional).contains(variable)) {
                    found = found == null ? null : optional(found, join);
                    none = null;
                } else if (found != null && none == null || lookups.stream().anyMatch(lookup -> lookup.in(optional) == null)) {
                    return null;
                } else {
                    Op value = OpFilter.filterDirect(condition, optional);
                    found = found == null ? with(join.getExprs(), OpJoin.createReduce(all, value))
                            : OpUnion.create(optional(found, join), OpSequence.create(none, with(join.getExprs(), value)));
                    none = none == null ? null
                            : OpFilter.filterDirect(SparqlExists.not(with(join.getExprs(), optional)), none);
                }
                all = optional(all, join);
            }
            return found;
        }

        private static Op optional(Op rows, OpLeftJoin join) {
            return OpLeftJoin.create(rows, join.getRight(), join.getExprs());
        }

        private static Op with(ExprList conditions, Op pattern) {
            return conditions == null ? pattern : OpFilter.filterDirect(conditions, pattern);
        }
    }

    /**
     * Leaves out a row that another alternative has found. {@link SparqlOptimizer} keeps it out of the
     * triples, because Jena could not begin with the triple that has the value then.
     */
    static final class NotAgain extends E_LogicalNot {
        private NotAgain(Expr found) {
            super(found);
        }
    }

    /** How many copies of its pattern {@link Disjunction} makes if it can look up each value in {@code condition}. */
    static long copies(Expr condition) {
        return alternativesOf(condition).stream().map(Lookup::of)
                .map(lookup -> lookup == null ? null : Map.entry(lookup.variable, lookup.value)).distinct().count();
    }

    private static List<Expr> alternativesOf(Expr condition) {
        var alternatives = new ArrayList<Expr>();
        var left = new ArrayDeque<>(List.of(condition));
        while (!left.isEmpty()) {
            Expr next = left.pop();
            if (next instanceof E_LogicalOr or) {
                left.push(or.getArg2());
                left.push(or.getArg1());
            } else {
                alternatives.add(next);
            }
        }
        return alternatives;
    }

    /**
     * An {@code OPTIONAL} with nothing in front of it is fine, too. Jena leaves the test in place there,
     * and a row without the optional pattern does not get past it.
     */
    private static boolean canLookUp(SparqlScopes scopes, Op pattern, Var variable) {
        return scopes.canPutInto(pattern, variable)
                || (pattern instanceof OpLeftJoin || pattern instanceof OpConditional)
                && ((Op2) pattern).getLeft() instanceof OpTable nothing && nothing.isJoinIdentity()
                && scopes.canPutInto(((Op2) pattern).getRight(), variable);
    }

    /** A test whether a variable has a value. */
    private record Lookup(Var variable, Node value, Expr test) {
        /** Returns null for any other expression. */
        private static Lookup of(Expr condition) {
            if (!(condition instanceof E_Equals || condition instanceof E_SameTerm)) {
                return null;
            }
            var test = (ExprFunction2) condition;
            boolean first = test.getArg1().isVariable();
            Expr variable = first ? test.getArg1() : test.getArg2();
            Expr constant = first ? test.getArg2() : test.getArg1();
            if (!variable.isVariable() || !constant.isConstant()) {
                return null;
            }
            return new Lookup(variable.asVar(), constant.getConstant().asNode(), test);
        }

        /** Returns {@code pattern} with the value in it, or null if Jena tests each row, as for a number, because 1 = 01. */
        private Op in(Op pattern) {
            Op found = new TransformFilterEquality().transform(OpFilter.filterDirect(test, pattern), pattern);
            return found instanceof OpFilter filter && filter.getSubOp() == pattern ? null : found;
        }

        /**
         * Returns {@code pattern} with the value in the condition of each {@code OPTIONAL}. Jena puts it into the
         * patterns only, and then such a condition finds no value for the variable any more.
         */
        private Op inConditionsOf(Op pattern, SparqlScopes scopes) {
            var anyRow = new OpBGP(BasicPattern.wrap(List.of(Triple.create(variable, variable, variable))));
            boolean number = in(anyRow) == null;
            return number ? pattern : Transformer.transform(new TransformCopy() {
                @Override
                public Op transform(OpLeftJoin join, Op left, Op right) {
                    return join.getExprs() == null || !scopes.isInEachRow(join.getLeft(), variable)
                            ? super.transform(join, left, right)
                            : OpLeftJoin.create(left, right,
                                    join.getExprs().copySubstitute(BindingFactory.binding(variable, value)));
                }
            }, pattern);
        }
    }
}
