package ai.protomolt.proto.graph;

import org.apache.jena.sparql.algebra.op.OpPath;
import org.apache.jena.sparql.algebra.op.OpPropFunc;
import org.apache.jena.sparql.engine.ExecutionContext;
import org.apache.jena.sparql.engine.QueryIterator;
import org.apache.jena.sparql.engine.iterator.QueryIterPath;
import org.apache.jena.sparql.engine.iterator.QueryIterProcedure;
import org.apache.jena.sparql.engine.main.OpExecutor;
import org.apache.jena.sparql.engine.main.OpExecutorFactory;
import org.apache.jena.sparql.engine.main.QC;
import org.apache.jena.sparql.procedure.ProcEval;
import org.apache.jena.sparql.util.Context;
import org.apache.jena.tdb2.solver.OpExecutorTDB2;

/**
 * Jena's executor, which can stop also in the middle of a path or a property function. Jena looks
 * between two rows whether it has to stop. It collects all ends of a path, and all members of an RDF
 * list, before it has the first row. That can take hours, and a list that comes back to its start never
 * ends.
 */
final class SparqlExecutor {
    private SparqlExecutor() {
    }

    /** Changes nothing if the program that runs the provider has set an executor of its own. */
    static void use(Context context) {
        OpExecutorFactory factory = QC.getFactory(context);
        if (factory == null || factory == OpExecutor.stdFactory) {
            QC.setFactory(context, General::new);
        } else if (factory == OpExecutorTDB2.OpExecFactoryTDB) {
            QC.setFactory(context, Tdb2::new);
        }
    }

    private static final class General extends OpExecutor {
        private General(ExecutionContext execution) {
            super(execution);
        }

        @Override
        protected QueryIterator execute(OpPath path, QueryIterator input) {
            return follow(path, input, execCxt);
        }

        @Override
        protected QueryIterator execute(OpPropFunc function, QueryIterator input) {
            return call(function, exec(function.getSubOp(), input), execCxt);
        }
    }

    private static final class Tdb2 extends OpExecutorTDB2 {
        private Tdb2(ExecutionContext execution) {
            super(execution);
        }

        @Override
        protected QueryIterator execute(OpPath path, QueryIterator input) {
            return follow(path, input, execCxt);
        }

        @Override
        protected QueryIterator execute(OpPropFunc function, QueryIterator input) {
            return call(function, exec(function.getSubOp(), input), execCxt);
        }
    }

    private static QueryIterator follow(OpPath path, QueryIterator input, ExecutionContext execution) {
        return new QueryIterPath(path.getTriplePath(), input, stoppable(execution));
    }

    private static QueryIterator call(OpPropFunc function, QueryIterator input, ExecutionContext execution) {
        ExecutionContext stoppable = stoppable(execution);
        return new QueryIterProcedure(input, ProcEval.build(function.getProperty(),
                function.getSubjectArgs(), function.getObjectArgs(), stoppable), stoppable);
    }

    /** Paths and property functions read all their data through the graph in here. */
    private static ExecutionContext stoppable(ExecutionContext execution) {
        return ExecutionContext.copyChangeActiveGraph(
                execution, new StoppableGraph(execution.getActiveGraph(), execution.getCancelSignal()));
    }
}
