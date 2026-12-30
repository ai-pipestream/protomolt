package ai.protomolt.proto.graph;

import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.expr.E_Exists;
import org.apache.jena.sparql.expr.E_NotExists;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunctionOp;
import org.apache.jena.sparql.expr.ExprList;

/**
 * {@code EXISTS} and {@code NOT EXISTS} that take the values of a row once.
 *
 * <p>For each row, Jena puts the values into the pattern of an {@code OPTIONAL}, a {@code UNION}
 * or a {@code GRAPH}. It walks through the pattern for that, and also through the one of an
 * {@code EXISTS} in there, which it then copies with the values. In Jena 6.4.0 the copy puts them
 * in again, so each {@code EXISTS} inside another one doubles the time of a row. It also translates
 * its pattern back to SPARQL each time, which nothing reads and which fails for some patterns.
 */
final class SparqlExists {

    private SparqlExists() {}

    /** Returns {@code exists} with another pattern. */
    static ExprFunctionOp of(ExprFunctionOp exists, Op pattern) {
        return exists instanceof E_NotExists ? new NotExists(pattern) : new Exists(pattern);
    }

    /** Returns {@code NOT EXISTS} with {@code pattern}. */
    static ExprFunctionOp not(Op pattern) {
        return new NotExists(pattern);
    }

    private static final class Exists extends E_Exists {
        private Exists(Op pattern) {
            super(pattern);
        }

        /** The pattern has the values already. */
        @Override
        public Expr copySubstitute(Binding row) {
            return this;
        }

        @Override
        public ExprFunctionOp copy(ExprList arguments, Op pattern) {
            return new Exists(pattern);
        }
    }

    private static final class NotExists extends E_NotExists {
        private NotExists(Op pattern) {
            super(pattern);
        }

        /** The pattern has the values already. */
        @Override
        public Expr copySubstitute(Binding row) {
            return this;
        }

        @Override
        public ExprFunctionOp copy(ExprList arguments, Op pattern) {
            return new NotExists(pattern);
        }
    }
}
