package ai.protomolt.proto.graph;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.jena.query.ARQ;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.OpLib;
import org.apache.jena.sparql.algebra.OpVisitor;
import org.apache.jena.sparql.algebra.OpVisitorBase;
import org.apache.jena.sparql.algebra.OpWalker;
import org.apache.jena.sparql.algebra.Transform;
import org.apache.jena.sparql.algebra.TransformCopy;
import org.apache.jena.sparql.algebra.TransformWrapper;
import org.apache.jena.sparql.algebra.Transformer;
import org.apache.jena.sparql.algebra.op.OpFilter;
import org.apache.jena.sparql.algebra.op.OpJoin;
import org.apache.jena.sparql.algebra.op.OpLeftJoin;
import org.apache.jena.sparql.algebra.op.OpTable;
import org.apache.jena.sparql.algebra.op.OpUnfold;
import org.apache.jena.sparql.algebra.optimize.ExprTransformConstantFold;
import org.apache.jena.sparql.algebra.optimize.OptimizerStd;
import org.apache.jena.sparql.algebra.optimize.TransformExpandOneOf;
import org.apache.jena.sparql.algebra.optimize.TransformFilterPlacement;
import org.apache.jena.sparql.algebra.optimize.TransformFilterPlacementConservative;
import org.apache.jena.sparql.algebra.optimize.TransformJoinStrategy;
import org.apache.jena.sparql.core.Var;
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
 * Jena's optimizer, with a repair of the step that computes constant expressions ahead of time, with
 * a limit for the steps that copy an {@code EXISTS}, and without the cases where a step changes the rows.
 *
 * <p>In Jena 6.4.0 the first one works through the pattern of an {@code EXISTS} twice, so each
 * {@code EXISTS} inside another one doubles its time, and 30 of them take minutes. Turning the step
 * off is no way out: {@code FILTER (?name = CONCAT("a", "b"))} would then test every triple instead
 * of looking up the value. The step is also where each {@code EXISTS} becomes a {@link SparqlExists}.
 *
 * <p>Some steps put a value or a condition where it changes the rows. {@link SparqlScopes} knows these places.
 */
final class SparqlOptimizer extends OptimizerStd {
    /** A step may copy a filter with so many {@code EXISTS}, also if the query itself has fewer. */
    private static final int FEW = 30;

    /** Outside of every {@code EXISTS}, a step may also copy copies, up to so many for one filter. */
    private static final int MANY = 10_000;

    private final Context context;
    private int existsInQuery;

    SparqlOptimizer(Context context) {
        super(context);
        this.context = context;
    }

    @Override
    public Op rewrite(Op query) {
        existsInQuery = existsIn(query);
        return super.rewrite(query);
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
        return withFewCopies(new TransformExpandOneOf(), 0, 0, op);
    }

    /** Copies the pattern of a filter for each value that it can look up. */
    @Override
    protected Op transformFilterDisjunction(Op op) {
        return withFewCopies(new SparqlLookups.Disjunction(), Math.max(FEW, existsInQuery), MANY,
                apply(new SparqlLookups.LeadingOptionals(filtersInsideExists(op)), op));
    }

    /** Copies a filter into each branch of a {@code UNION} and to both sides of a join. */
    @Override
    protected Op transformFilterPlacement(Op op) {
        return withFewCopies(context.isTrue(ARQ.optFilterPlacementConservative)
                ? new TransformFilterPlacementConservative()
                : new Placement(context.isTrueOrUndef(ARQ.optFilterPlacementBGP), op),
                Math.max(FEW, existsInQuery), MANY, op);
    }

    @Override
    protected Op transformFilterEquality(Op op) {
        return apply(new SparqlLookups.Equality(), op);
    }

    /** Joins two patterns by putting the values of each row of the first one into the second one. */
    @Override
    protected Op transformJoinStrategy(Op op) {
        return apply(new RowByRow(op), op);
    }

    private Op withFewCopies(Transform step, int few, int many, Op op) {
        return existsInQuery == 0 ? apply(step, op) : new FewCopies(step, few, many).rewrite(op);
    }

    private static int existsIn(Op op) {
        int[] number = new int[1];
        SparqlDatasetAuthorizer.forEachExists(op, pattern -> number[0]++);
        return number[0];
    }

    static int existsIn(ExprList conditions) {
        return conditions == null ? 0 : existsIn(OpFilter.filterDirect(conditions, OpLib.unit()));
    }

    private static void forEachStepInsideExists(Op query, OpVisitor visitor) {
        SparqlDatasetAuthorizer.forEachExists(query, pattern -> OpWalker.walk(pattern, visitor));
    }

    private static Set<OpFilter> filtersInsideExists(Op query) {
        Set<OpFilter> filters = Collections.newSetFromMap(new IdentityHashMap<>());
        forEachStepInsideExists(query, forEachFilter(filters::add));
        return filters;
    }

    private static OpVisitor forEachFilter(Consumer<OpFilter> action) {
        return new OpVisitorBase() {
            @Override
            public void visit(OpFilter filter) {
                action.accept(filter);
            }
        };
    }

    /**
     * Applies a step to one filter after the other, but copies no {@code EXISTS} of a filter that has
     * more than {@code few} of them, with those inside others. A filter can only have more than the
     * query itself if they are copies. Copying these again multiplies: with two of each, 30
     * {@code EXISTS} inside each other would become a thousand million. The first copies stay. They
     * let Jena look up each value of a list, where it would else read the whole graph.
     *
     * <p>A filter that is in no {@code EXISTS} is the last one that multiplies, and its list saves
     * the most. So it may have up to {@code many} after the step.
     */
    private static final class FewCopies extends TransformWrapper {
        private final int few;
        private final int many;
        private Set<OpFilter> insideExists = Set.of();

        /** The filters whose pattern is just worked on, as they are in the query. */
        private final Deque<OpFilter> filters = new ArrayDeque<>();

        private FewCopies(Transform step, int few, int many) {
            super(step);
            this.few = few;
            this.many = many;
        }

        private Op rewrite(Op query) {
            insideExists = filtersInsideExists(query);
            return Transformer.transformSkipService(this, null, query, forEachFilter(filters::push), null);
        }

        @Override
        public Op transform(OpFilter filter, Op pattern) {
            boolean inside = insideExists.contains(filters.pop());
            int before = existsIn(filter);
            if (before <= few) {
                return super.transform(filter, pattern);
            }
            int most = inside ? before : Math.max(before, many);
            OpFilter whole = OpFilter.tidy(filter);
            Op result = step(whole, most);
            if (result != null) {
                return result == whole ? filter : result;
            }
            var withExists = new ExprList();
            var others = new ExprList();
            for (Expr condition : whole.getExprs()) {
                (existsIn(new ExprList(condition)) > 0 ? withExists : others).add(condition);
            }
            if (withExists.isEmpty()) {
                return filter;
            }
            OpFilter first = OpFilter.filterDirect(others, whole.getSubOp());
            result = step(first, most - existsIn(withExists));
            return OpFilter.filterBy(withExists, result == null ? first : result);
        }

        /**
         * Returns {@code filter} if the step changes nothing, and null if it would have more than
         * {@code most} EXISTS after it.
         */
        private Op step(OpFilter filter, int most) {
            // Each copy with a value in it takes memory, so too many are not even made.
            if (transform instanceof SparqlLookups.Disjunction) {
                long copies = filter.getExprs().getList().stream().mapToLong(SparqlLookups::copies).max().orElse(1);
                if (copies * existsIn(filter.getSubOp()) > most) {
                    return null;
                }
            }
            // A step may write into the filter that it is given, so it gets a new one.
            OpFilter own = OpFilter.tidy(filter);
            Op result = super.transform(own, own.getSubOp());
            if (result == own) {
                return filter;
            }
            return existsIn(result) <= most ? result : null;
        }

        @Override
        public Op transform(OpLeftJoin join, Op left, Op right) {
            int before = existsIn(join.getExprs());
            Op result = super.transform(join, left, right);
            return before <= few || existsIn(((OpLeftJoin) result).getExprs()) <= before
                    ? result : OpLeftJoin.create(left, right, join.getExprs());
        }
    }

    /**
     * Tests a variable that can have no value in one part of a pattern only when all parts are joined,
     * and {@link SparqlLookups.NotAgain} as well.
     */
    private static final class Placement extends TransformFilterPlacement {
        /** Asked once for the whole query, because each filter has a new pattern when it is its turn. */
        private final Set<Var> later;

        private Placement(boolean intoTriples, Op query) {
            super(intoTriples);
            var scopes = new SparqlScopes();
            later = scopes.setLater(query);
            SparqlDatasetAuthorizer.forEachExists(query, pattern -> later.addAll(scopes.setLater(pattern)));
        }

        @Override
        public Op transform(OpFilter filter, Op pattern) {
            var last = new ExprList();
            var others = new ExprList();
            for (Expr condition : filter.getExprs()) {
                boolean now = !(condition instanceof SparqlLookups.NotAgain)
                        && Collections.disjoint(condition.getVarsMentioned(), later);
                (now ? others : last).add(condition);
            }
            if (last.isEmpty()) {
                return super.transform(filter, pattern);
            }
            return OpFilter.filterDirect(last, others.isEmpty()
                    ? pattern : super.transform(OpFilter.filterDirect(others, pattern), pattern));
        }
    }

    /**
     * Leaves out the joins where a value from outside of a group would change the rows of the group.
     * In an {@code EXISTS} the values of the row that is tested belong into each group, and only
     * these joins put them there.
     */
    private static final class RowByRow extends TransformJoinStrategy {
        private final SparqlScopes scopes = new SparqlScopes();
        private final Set<Op> insideExists = Collections.newSetFromMap(new IdentityHashMap<>());

        private RowByRow(Op query) {
            forEachStepInsideExists(query, new OpVisitorBase() {
                @Override
                public void visit(OpJoin join) {
                    insideExists.add(join);
                }

                @Override
                public void visit(OpLeftJoin join) {
                    insideExists.add(join);
                }
            });
        }

        @Override
        public Op transform(OpJoin join, Op left, Op right) {
            // Jena puts a table first, also if it is the second one.
            return insideExists.contains(join) || canPutInto(join.getRight(), join.getLeft())
                    && (!(join.getRight() instanceof OpTable) || canPutInto(join.getLeft(), join.getRight()))
                    ? super.transform(join, left, right) : join.copy(left, right);
        }

        private boolean canPutInto(Op second, Op first) {
            return !SparqlScopes.hasLimit(second) && scopes.canPutRowsInto(second, first);
        }

        @Override
        public Op transform(OpLeftJoin join, Op left, Op right) {
            return insideExists.contains(join) || scopes.canPutRowsInto(join.getRight(), join.getLeft())
                    ? super.transform(join, left, right) : join.copy(left, right);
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
