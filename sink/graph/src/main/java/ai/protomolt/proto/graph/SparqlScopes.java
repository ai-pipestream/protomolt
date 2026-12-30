package ai.protomolt.proto.graph;

import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.OpLib;
import org.apache.jena.sparql.algebra.OpVars;
import org.apache.jena.sparql.algebra.op.Op1;
import org.apache.jena.sparql.algebra.op.Op2;
import org.apache.jena.sparql.algebra.op.OpDisjunction;
import org.apache.jena.sparql.algebra.op.OpExtendAssign;
import org.apache.jena.sparql.algebra.op.OpFilter;
import org.apache.jena.sparql.algebra.op.OpGraph;
import org.apache.jena.sparql.algebra.op.OpGroup;
import org.apache.jena.sparql.algebra.op.OpJoin;
import org.apache.jena.sparql.algebra.op.OpLateral;
import org.apache.jena.sparql.algebra.op.OpLeftJoin;
import org.apache.jena.sparql.algebra.op.OpN;
import org.apache.jena.sparql.algebra.op.OpPropFunc;
import org.apache.jena.sparql.algebra.op.OpSequence;
import org.apache.jena.sparql.algebra.op.OpSlice;
import org.apache.jena.sparql.algebra.op.OpTopN;
import org.apache.jena.sparql.algebra.op.OpUnfold;
import org.apache.jena.sparql.algebra.op.OpUnion;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.main.VarFinder;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprList;

/**
 * Knows whether a value may be put into a pattern. SPARQL finds the rows of a pattern first and
 * compares them with a value afterwards. With the value already in the pattern this is much faster,
 * but it can give other rows, for example if a row has no value there, or if only the first rows count.
 */
final class SparqlScopes {
    /** A step of the optimizer asks for the same pattern again and again, and does not change it. */
    private final Map<Op, Scope> known = new IdentityHashMap<>();

    /**
     * What is known of a pattern.
     *
     * @param inEachRow the variables that have a value in each row
     * @param closed the variables for which a value in the pattern can give other rows
     */
    private record Scope(Set<Var> inEachRow, Set<Var> closed) {
    }

    /** Whether each row of the pattern has a value for {@code variable}. */
    boolean isInEachRow(Op pattern, Var variable) {
        return of(pattern).inEachRow.contains(variable);
    }

    /** Whether the rows with a value for {@code variable} are those of the pattern with this value in it. */
    boolean canPutInto(Op pattern, Var variable) {
        return isInEachRow(pattern, variable) && !of(pattern).closed.contains(variable);
    }

    /** Whether the values of each row of {@code first} can be put into {@code second} to join the two. */
    boolean canPutRowsInto(Op second, Op first) {
        Set<Var> closed = of(second).closed;
        return closed.isEmpty() || OpVars.visibleVars(first).stream().noneMatch(closed::contains);
    }

    /** Whether {@code pattern} has a LIMIT. Jena would count the rows for all rows of a join together. */
    static boolean hasLimit(Op pattern) {
        return pattern instanceof OpSlice || pattern instanceof OpTopN
                || partsOf(pattern).stream().anyMatch(SparqlScopes::hasLimit);
    }

    /**
     * Returns the variables that Jena takes for set in one part of {@code pattern}, where they can have
     * no value and get it from another part. A condition on them is right only after both.
     */
    Set<Var> setLater(Op pattern) {
        List<Op> parts = partsOf(pattern);
        var later = new HashSet<Var>();
        parts.forEach(part -> later.addAll(setLater(part)));
        if (parts.size() < 2 || pattern instanceof OpUnion || pattern instanceof OpDisjunction) {
            return later;
        }
        for (Op part : parts) {
            Set<Var> unset = OpVars.visibleVars(part);
            unset.removeAll(of(part).inEachRow);
            if (!unset.isEmpty()) {
                var others = new HashSet<Var>();
                parts.stream().filter(other -> other != part).forEach(other -> OpVars.visibleVars(other, others));
                unset.retainAll(others);
                unset.retainAll(OpVars.fixedVars(part));
                later.addAll(unset);
            }
        }
        return later;
    }

    static List<Op> partsOf(Op pattern) {
        return switch (pattern) {
            case Op1 one -> List.of(one.getSubOp());
            case Op2 two -> List.of(two.getLeft(), two.getRight());
            case OpN more -> more.getElements();
            default -> List.of();
        };
    }

    private Scope of(Op pattern) {
        Scope scope = known.get(pattern);
        if (scope == null) {
            scope = find(pattern);
            known.put(pattern, scope);
        }
        return scope;
    }

    private Scope find(Op pattern) {
        return switch (pattern) {
            case OpFilter filter -> with(of(filter.getSubOp()), filter.getExprs());
            case OpUnfold unfold -> with(of(unfold.getSubOp()), new ExprList(unfold.getExpr()));
            case OpExtendAssign assign -> assigned(assign);
            case OpGraph graph -> inGraph(graph);
            case OpSlice slice -> firstRows(slice);
            case OpTopN slice -> firstRows(slice);
            case OpPropFunc function -> new Scope(VarFinder.fixed(function), Set.of());
            case OpGroup group -> grouped(group);
            case Op1 other -> of(other.getSubOp());
            case OpJoin _, OpSequence _, OpLateral _ -> joined(partsOf(pattern));
            case OpUnion _, OpDisjunction _ -> either(partsOf(pattern));
            case OpLeftJoin join -> optional(join);
            // The right side of the others gives no value to each row.
            case Op2 other -> of(other.getLeft());
            default -> new Scope(VarFinder.fixed(pattern), Set.of());
        };
    }

    /** An expression must not see a value where its own pattern has none. */
    private static Scope with(Scope scope, ExprList expressions) {
        var closed = new HashSet<Var>();
        OpVars.mentionedVars(OpFilter.filterDirect(expressions, OpLib.unit()), closed);
        closed.removeAll(scope.inEachRow);
        return closed.isEmpty() ? scope : new Scope(scope.inEachRow, union(scope.closed, closed));
    }

    private Scope assigned(OpExtendAssign assign) {
        Scope scope = of(assign.getSubOp());
        for (Var variable : assign.getVarExprList().getVars()) {
            Expr value = assign.getVarExprList().getExpr(variable);
            if (value == null) {
                continue;
            }
            scope = with(scope, new ExprList(value));
            // Any other expression can fail, and then the row has no value.
            if (value.isConstant() || value.isVariable() && scope.inEachRow.contains(value.asVar())) {
                scope = new Scope(union(scope.inEachRow, Set.of(variable)), scope.closed);
            }
        }
        return scope;
    }

    /** Only the variables of the {@code GROUP BY} are left. An expression can use the name of another one again. */
    private Scope grouped(OpGroup group) {
        Scope all = of(group.getSubOp());
        var inEachRow = new HashSet<Var>();
        for (Var variable : group.getGroupVars().getVars()) {
            if (group.getGroupVars().getExpr(variable) == null && all.inEachRow.contains(variable)) {
                inEachRow.add(variable);
            }
        }
        return new Scope(inEachRow, all.closed);
    }

    /** Jena puts the name of the graph into the pattern in any case. */
    private Scope inGraph(OpGraph graph) {
        Scope scope = of(graph.getSubOp());
        if (!Var.isVar(graph.getNode())) {
            return scope;
        }
        Var name = Var.alloc(graph.getNode());
        var closed = new HashSet<>(scope.closed);
        closed.remove(name);
        return new Scope(union(scope.inEachRow, Set.of(name)), closed);
    }

    /** With a value in the pattern, other rows would be the first ones. */
    private Scope firstRows(Op1 slice) {
        Scope all = of(slice.getSubOp());
        return new Scope(all.inEachRow, union(all.closed, OpVars.visibleVars(slice)));
    }

    private Scope joined(List<Op> patterns) {
        var inEachRow = new HashSet<Var>();
        var closed = new HashSet<Var>();
        for (Op pattern : patterns) {
            inEachRow.addAll(of(pattern).inEachRow);
            closed.addAll(of(pattern).closed);
        }
        return new Scope(inEachRow, closed);
    }

    private Scope either(List<Op> patterns) {
        Scope all = joined(patterns);
        patterns.forEach(pattern -> all.inEachRow.retainAll(of(pattern).inEachRow));
        return all;
    }

    /** A value that only the optional pattern has decides whether it has a row at all. */
    private Scope optional(OpLeftJoin join) {
        Scope left = of(join.getLeft());
        Set<Var> decide = OpVars.visibleVars(join.getRight());
        decide.removeAll(left.inEachRow);
        return new Scope(left.inEachRow, union(left.closed, union(decide, of(join.getRight()).closed)));
    }

    private static Set<Var> union(Set<Var> some, Set<Var> others) {
        var all = new HashSet<>(some);
        all.addAll(others);
        return all;
    }
}
