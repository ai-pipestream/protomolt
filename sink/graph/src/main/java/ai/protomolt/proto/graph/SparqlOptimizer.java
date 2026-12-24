package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.SparqlDatasetAuthorizer.PatternVisitor;
import org.apache.jena.query.ARQ;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.Transform;
import org.apache.jena.sparql.algebra.TransformCopy;
import org.apache.jena.sparql.algebra.TransformWrapper;
import org.apache.jena.sparql.algebra.Transformer;
import org.apache.jena.sparql.algebra.op.OpFilter;
import org.apache.jena.sparql.algebra.optimize.ExprTransformConstantFold;
import org.apache.jena.sparql.algebra.optimize.OptimizerStd;
import org.apache.jena.sparql.algebra.optimize.TransformExpandOneOf;
import org.apache.jena.sparql.algebra.optimize.TransformFilterDisjunction;
import org.apache.jena.sparql.algebra.optimize.TransformFilterPlacement;
import org.apache.jena.sparql.algebra.optimize.TransformFilterPlacementConservative;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunctionOp;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.ExprTransformCopy;
import org.apache.jena.sparql.util.Context;

/**
 * Jena's optimizer, with a repair of the step that computes constant expressions ahead of time.
 *
 * <p>In Jena 6.4.0 that step works through the pattern of an {@code EXISTS} twice, so each
 * {@code EXISTS} inside another one doubles its time, and 30 of them take minutes. Turning the step
 * off is no way out: {@code FILTER (?name = CONCAT("a", "b"))} would then test every triple instead
 * of looking up the value. The step is also where each {@code EXISTS} becomes a {@link SparqlExists}.
 */
final class SparqlOptimizer extends OptimizerStd {
    /** More than a readable query has. The steps of Jena need less than a second for so many. */
    private static final int MAX_EXISTS = 10_000;

    private final Context context;

    SparqlOptimizer(Context context) {
        super(context);
        this.context = context;
    }

    @Override
    protected Op transformExprConstantFolding(Op op) {
        try {
            return Transformer.transform(new TransformCopy(), new ConstantFolding(), op);
        } catch (IllegalArgumentException changedUnfold) {
            // Jena refuses an UNFOLD whose expression this step has changed. Computing ahead only saves time.
            return Transformer.transform(new TransformCopy(), new ExprTransformCopy() {
                @Override
                public Expr transform(ExprFunctionOp exists, ExprList arguments, Op pattern) {
                    return SparqlExists.of(exists, pattern);
                }
            }, op);
        }
    }

    // Three steps copy an EXISTS: for each value of an IN, and for each branch of an OR.

    @Override
    protected Op transformFilterExpandOneOf(Op op) {
        return unlessCopiedTooOften(new TransformExpandOneOf(), op);
    }

    @Override
    protected Op transformFilterDisjunction(Op op) {
        return unlessCopiedTooOften(new TransformFilterDisjunction(), op);
    }

    @Override
    protected Op transformFilterPlacement(Op op) {
        return unlessCopiedTooOften(context.isTrue(ARQ.optFilterPlacementConservative)
                ? new TransformFilterPlacementConservative()
                : new TransformFilterPlacement(context.isTrueOrUndef(ARQ.optFilterPlacementBGP)), op);
    }

    /**
     * Applies a step, unless it leaves too many {@code EXISTS}. If they are inside each other, the
     * copies multiply, and the step itself and every later one work through each of them. The step
     * only saves time, so it can be left out.
     */
    private static Op unlessCopiedTooOften(Transform step, Op op) {
        var countingStep = new TransformWrapper(step) {
            @Override
            public Op transform(OpFilter filter, Op pattern) {
                requireFewExists(filter);
                return super.transform(filter, pattern);
            }
        };
        try {
            Op result = apply(countingStep, op);
            requireFewExists(result);
            return result;
        } catch (TooManyExists stop) {
            return op;
        }
    }

    private static void requireFewExists(Op op) {
        SparqlDatasetAuthorizer.walkEveryExpression(op, new PatternVisitor(false) {
            private int count;

            @Override
            void visitExists() {
                if (++count > MAX_EXISTS) {
                    throw new TooManyExists();
                }
            }
        });
    }

    /** Ends a step. */
    private static final class TooManyExists extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private TooManyExists() {
            super(null, null, false, false);
        }
    }

    private static final class ConstantFolding extends ExprTransformConstantFold {

        /** Takes the pattern as it comes. It has been through this step already. */
        @Override
        public Expr transform(ExprFunctionOp exists, ExprList arguments, Op pattern) {
            return SparqlExists.of(exists, pattern);
        }
    }
}
