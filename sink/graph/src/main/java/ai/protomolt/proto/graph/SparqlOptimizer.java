package ai.protomolt.proto.graph;

import java.util.IdentityHashMap;
import java.util.Map;
import org.apache.jena.query.ARQ;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.OpLib;
import org.apache.jena.sparql.algebra.Transform;
import org.apache.jena.sparql.algebra.TransformCopy;
import org.apache.jena.sparql.algebra.TransformWrapper;
import org.apache.jena.sparql.algebra.Transformer;
import org.apache.jena.sparql.algebra.op.Op1;
import org.apache.jena.sparql.algebra.op.Op2;
import org.apache.jena.sparql.algebra.op.OpBGP;
import org.apache.jena.sparql.algebra.op.OpFilter;
import org.apache.jena.sparql.algebra.op.OpLeftJoin;
import org.apache.jena.sparql.algebra.op.OpN;
import org.apache.jena.sparql.algebra.op.OpQuadPattern;
import org.apache.jena.sparql.algebra.op.OpUnfold;
import org.apache.jena.sparql.algebra.optimize.ExprTransformConstantFold;
import org.apache.jena.sparql.algebra.optimize.OptimizerStd;
import org.apache.jena.sparql.algebra.optimize.TransformExpandOneOf;
import org.apache.jena.sparql.algebra.optimize.TransformFilterDisjunction;
import org.apache.jena.sparql.algebra.optimize.TransformFilterPlacement;
import org.apache.jena.sparql.algebra.optimize.TransformFilterPlacementConservative;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunction1;
import org.apache.jena.sparql.expr.ExprFunction2;
import org.apache.jena.sparql.expr.ExprFunction3;
import org.apache.jena.sparql.expr.ExprFunctionN;
import org.apache.jena.sparql.expr.ExprFunctionOp;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.ExprTransform;
import org.apache.jena.sparql.expr.ExprTransformCopy;
import org.apache.jena.sparql.util.Context;

/**
 * Jena's optimizer, with a repair of the step that computes constant expressions ahead of time, and
 * with a limit for the steps that copy an {@code EXISTS}.
 *
 * <p>In Jena 6.4.0 the first one works through the pattern of an {@code EXISTS} twice, so each
 * {@code EXISTS} inside another one doubles its time, and 30 of them take minutes. Turning the step
 * off is no way out: {@code FILTER (?name = CONCAT("a", "b"))} would then test every triple instead
 * of looking up the value. The step is also where each {@code EXISTS} becomes a {@link SparqlExists}.
 */
final class SparqlOptimizer extends OptimizerStd {
    /**
     * What the copies of one step may cost, where a small {@code EXISTS} costs one. That is enough for
     * the longest {@code IN} that Jena turns into lookups, which has 249 values. Without the copies it
     * would read the whole graph.
     */
    private static final int MAX_COPIES = 250;

    private final Context context;

    SparqlOptimizer(Context context) {
        super(context);
        this.context = context;
    }

    @Override
    protected Op transformExprConstantFolding(Op op) {
        try {
            return new ExistsRepair(new ExprTransformConstantFold()).repair(op);
        } catch (IllegalArgumentException changedUnfold) {
            // Jena refuses an UNFOLD whose expression this step has changed. Computing ahead only saves time.
            return new ExistsRepair(new ExprTransformCopy()).repair(op);
        }
    }

    /** A copy for each value of an {@code IN} saves nothing. It only runs the {@code EXISTS} again. */
    @Override
    protected Op transformFilterExpandOneOf(Op op) {
        return withFewCopies(new TransformExpandOneOf(), 0, op);
    }

    /** Copies the pattern of a filter for each value that it can look up. */
    @Override
    protected Op transformFilterDisjunction(Op op) {
        return withFewCopies(new TransformFilterDisjunction(), MAX_COPIES, op);
    }

    /** Copies a filter into each branch of a {@code UNION} and to both sides of a join. */
    @Override
    protected Op transformFilterPlacement(Op op) {
        return withFewCopies(context.isTrue(ARQ.optFilterPlacementConservative)
                ? new TransformFilterPlacementConservative()
                : new TransformFilterPlacement(context.isTrueOrUndef(ARQ.optFilterPlacementBGP)), MAX_COPIES, op);
    }

    private static Op withFewCopies(Transform step, int copies, Op op) {
        return apply(existsIn(op) == 0 ? step : new FewCopies(step, copies), op);
    }

    private static int existsIn(Op op) {
        int[] number = new int[1];
        SparqlDatasetAuthorizer.forEachExists(op, pattern -> number[0]++);
        return number[0];
    }

    /** Counts the operators and their triples, but not those of an {@code EXISTS} in an expression. */
    private static int operatorsIn(Op op) {
        return 1 + switch (op) {
            case OpBGP triples -> triples.getPattern().size();
            case OpQuadPattern quads -> quads.getBasicPattern().size();
            case Op1 one -> operatorsIn(one.getSubOp());
            case Op2 two -> operatorsIn(two.getLeft()) + operatorsIn(two.getRight());
            case OpN many -> many.getElements().stream().mapToInt(SparqlOptimizer::operatorsIn).sum();
            case null, default -> 0;
        };
    }

    /** One for a small {@code EXISTS}, more for a big one, and ten more for each {@code EXISTS} inside. */
    private static int costOfCopy(Op pattern) {
        return 1 + operatorsIn(pattern) / 10 + 10 * existsIn(pattern);
    }

    /**
     * Applies a step to one filter after the other, but leaves out what copies an {@code EXISTS} too
     * often. A pattern that runs for each row, like the one of an {@code EXISTS}, costs each row time
     * for every copy in it. Copies of copies also multiply: with two of each, 30 {@code EXISTS}
     * inside each other would become a thousand million.
     */
    private static final class FewCopies extends TransformWrapper {
        private final Map<Op, Integer> costs = new IdentityHashMap<>();
        private int left;

        private FewCopies(Transform step, int copies) {
            super(step);
            this.left = copies;
        }

        @Override
        public Op transform(OpFilter filter, Op pattern) {
            int before = cost(filter);
            if (before == 0) {
                return super.transform(filter, pattern);
            }
            // A step may write into the filters that it is given, so it gets a new one.
            OpFilter whole = OpFilter.tidy(filter);
            Op result = super.transform(whole, whole.getSubOp());
            if (result == whole) {
                return filter;
            }
            if (accepts(before, cost(result))) {
                return result;
            }
            var withExists = new ExprList();
            var others = new ExprList();
            for (Expr condition : OpFilter.tidy(filter).getExprs()) {
                (cost(new ExprList(condition)) > 0 ? withExists : others).add(condition);
            }
            result = super.transform(OpFilter.filterDirect(others, whole.getSubOp()), whole.getSubOp());
            result = OpFilter.filterBy(withExists, result);
            return accepts(before, cost(result)) ? result : filter;
        }

        @Override
        public Op transform(OpLeftJoin join, Op left, Op right) {
            int before = cost(join.getExprs());
            Op result = super.transform(join, left, right);
            return before == 0 || accepts(before, cost(((OpLeftJoin) result).getExprs()))
                    ? result : OpLeftJoin.create(left, right, join.getExprs());
        }

        private boolean accepts(int before, int after) {
            int copies = Math.max(after - before, 0);
            if (copies > left) {
                return false;
            }
            left -= copies;
            return true;
        }

        private int cost(ExprList conditions) {
            return conditions == null ? 0 : cost(OpFilter.filterDirect(conditions, OpLib.unit()));
        }

        private int cost(Op op) {
            int[] cost = new int[1];
            SparqlDatasetAuthorizer.forEachExists(op, pattern ->
                    cost[0] += costs.computeIfAbsent(pattern, SparqlOptimizer::costOfCopy));
            return cost[0];
        }
    }

    /** Makes each {@code EXISTS} a {@link SparqlExists}, and leaves every other function to {@code others}. */
    private static final class ExistsRepair extends ExprTransformCopy {
        private final ExprTransform others;
        private final Map<Expr, Expr> results = new IdentityHashMap<>();

        private ExistsRepair(ExprTransform others) {
            this.others = others;
        }

        private Op repair(Op op) {
            return Transformer.transform(new TransformCopy() {
                /** Jena compares the new expression with the old one, and then keeps the old one. */
                @Override
                public Op transform(OpUnfold unfold, Op pattern) {
                    Expr expression = results.getOrDefault(unfold.getExpr(), unfold.getExpr());
                    return new OpUnfold(pattern, expression, unfold.getVar1(), unfold.getVar2());
                }
            }, this, op);
        }

        /** Takes the pattern as it comes. It has been through this step already. */
        @Override
        public Expr transform(ExprFunctionOp exists, ExprList arguments, Op pattern) {
            return remember(exists, SparqlExists.of(exists, pattern));
        }

        @Override
        public Expr transform(ExprFunction1 function, Expr argument) {
            return remember(function, others.transform(function, argument));
        }

        @Override
        public Expr transform(ExprFunction2 function, Expr first, Expr second) {
            return remember(function, others.transform(function, first, second));
        }

        @Override
        public Expr transform(ExprFunction3 function, Expr first, Expr second, Expr third) {
            return remember(function, others.transform(function, first, second, third));
        }

        @Override
        public Expr transform(ExprFunctionN function, ExprList arguments) {
            return remember(function, others.transform(function, arguments));
        }

        private Expr remember(Expr function, Expr result) {
            results.put(function, result);
            return result;
        }
    }
}
