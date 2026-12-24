package ai.protomolt.proto.graph;

import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.TransformCopy;
import org.apache.jena.sparql.algebra.Transformer;
import org.apache.jena.sparql.algebra.optimize.ExprTransformConstantFold;
import org.apache.jena.sparql.algebra.optimize.OptimizerStd;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunctionOp;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.util.Context;

/**
 * Jena's optimizer, with a repair of the step that computes constant expressions ahead of time.
 *
 * <p>In Jena 6.4.0 that step works through the pattern of an {@code EXISTS} twice, so each
 * {@code EXISTS} inside another one doubles its time, and 30 of them take minutes. Turning the step
 * off is no way out: {@code FILTER (?name = CONCAT("a", "b"))} would then test every triple instead
 * of looking up the value.
 */
final class SparqlOptimizer extends OptimizerStd {

    SparqlOptimizer(Context context) {
        super(context);
    }

    @Override
    protected Op transformExprConstantFolding(Op op) {
        try {
            return Transformer.transform(new TransformCopy(), new ConstantFolding(), op);
        } catch (IllegalArgumentException changedUnfold) {
            // Jena refuses an UNFOLD whose expression this step has changed. The step only saves time.
            return op;
        }
    }

    private static final class ConstantFolding extends ExprTransformConstantFold {

        /** Takes the arguments and the pattern as they come. They have been through this step already. */
        @Override
        public Expr transform(ExprFunctionOp exists, ExprList arguments, Op pattern) {
            return exists.copy(arguments, pattern);
        }
    }
}
