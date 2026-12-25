package ai.protomolt.proto.graph;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.jena.graph.Node;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.TransformCopy;
import org.apache.jena.sparql.algebra.op.Op2;
import org.apache.jena.sparql.algebra.op.OpConditional;
import org.apache.jena.sparql.algebra.op.OpDisjunction;
import org.apache.jena.sparql.algebra.op.OpFilter;
import org.apache.jena.sparql.algebra.op.OpLeftJoin;
import org.apache.jena.sparql.algebra.op.OpTable;
import org.apache.jena.sparql.algebra.op.OpUnion;
import org.apache.jena.sparql.algebra.optimize.TransformFilterEquality;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.expr.E_Equals;
import org.apache.jena.sparql.expr.E_LogicalNot;
import org.apache.jena.sparql.expr.E_LogicalOr;
import org.apache.jena.sparql.expr.E_SameTerm;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunction2;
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
            for (Expr condition : filter.getExprs()) {
                Lookup lookup = Lookup.of(condition);
                boolean possible = lookup != null && canLookUp(scopes, pattern, lookup.variable);
                lookups |= possible;
                (lookup == null || possible ? others : tests).add(condition);
            }
            if (tests.isEmpty()) {
                return super.transform(filter, pattern);
            }
            return lookups
                    ? OpFilter.filterBy(tests, super.transform(OpFilter.filterDirect(others, pattern), pattern))
                    : filter.copy(pattern);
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
            var tests = new ExprList();
            Op result = pattern;
            for (Expr condition : filter.getExprs()) {
                Op found = condition instanceof E_LogicalOr ? lookUp(condition, result) : null;
                if (found == null) {
                    tests.add(condition);
                } else {
                    result = found;
                }
            }
            return result == pattern ? super.transform(filter, pattern) : OpFilter.filterBy(tests, result);
        }

        /** Returns null if one of the values cannot be looked up, because all rows have to be tested then. */
        private Op lookUp(Expr condition, Op pattern) {
            Map<Var, Map<Node, Lookup>> lookups = lookupsIn(condition);
            if (lookups == null) {
                return null;
            }
            if (lookups.keySet().stream().allMatch(variable -> canLookUp(scopes, pattern, variable))) {
                return lookUp(lookups, pattern);
            }
            if (!(pattern instanceof OpUnion union)) {
                return null;
            }
            Op left = lookUp(condition, union.getLeft());
            Op right = lookUp(condition, union.getRight());
            return left == null && right == null ? null : OpUnion.create(
                    left == null ? OpFilter.filterDirect(condition, union.getLeft()) : left,
                    right == null ? OpFilter.filterDirect(condition, union.getRight()) : right);
        }

        private static Op lookUp(Map<Var, Map<Node, Lookup>> lookups, Op pattern) {
            Op all = null;
            var before = new ExprList();
            for (Map<Node, Lookup> values : lookups.values()) {
                Op rows = null;
                var notAgain = ExprList.copy(before);
                for (Lookup lookup : values.values()) {
                    OpFilter test = OpFilter.filterDirect(lookup.test, pattern);
                    Op found = new TransformFilterEquality().transform(test, pattern);
                    // Jena does not look up a number, because 1 = 01.
                    if (found instanceof OpFilter filter && filter.getSubOp() == pattern) {
                        return null;
                    }
                    rows = OpDisjunction.create(rows, found);
                    before.add(new E_LogicalNot(new E_SameTerm(
                            new ExprVar(lookup.variable), NodeValue.makeNode(lookup.value))));
                }
                // A row that one of the other variables has found already.
                all = OpDisjunction.create(all, notAgain.isEmpty() ? rows : OpFilter.filterDirect(notAgain, rows));
            }
            return all;
        }
    }

    /** How many copies of its pattern {@link Disjunction} makes at most for {@code condition}. */
    static int copies(Expr condition) {
        var lookups = condition instanceof E_LogicalOr ? lookupsIn(condition) : null;
        return lookups == null ? 1 : lookups.values().stream().mapToInt(Map::size).sum();
    }

    /** The different values of {@code ?x = <a> || ?y = <b> || ...}, or null if there is another alternative. */
    private static Map<Var, Map<Node, Lookup>> lookupsIn(Expr condition) {
        var lookups = new LinkedHashMap<Var, Map<Node, Lookup>>();
        return addLookups(condition, lookups) ? lookups : null;
    }

    private static boolean addLookups(Expr condition, Map<Var, Map<Node, Lookup>> lookups) {
        if (condition instanceof E_LogicalOr or) {
            return addLookups(or.getArg1(), lookups) && addLookups(or.getArg2(), lookups);
        }
        Lookup lookup = Lookup.of(condition);
        if (lookup == null) {
            return false;
        }
        lookups.computeIfAbsent(lookup.variable, variable -> new LinkedHashMap<>()).putIfAbsent(lookup.value, lookup);
        return true;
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
    }
}
