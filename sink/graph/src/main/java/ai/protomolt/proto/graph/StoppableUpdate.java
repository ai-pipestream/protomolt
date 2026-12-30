package ai.protomolt.proto.graph;

import java.util.Iterator;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.query.Query;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphWrapper;
import org.apache.jena.sparql.core.DynamicDatasets;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.modify.UpdateEngineWorker;
import org.apache.jena.sparql.modify.request.UpdateModify;
import org.apache.jena.sparql.util.Context;

/**
 * Lets an update stop also while it writes. Jena looks between two rows of the pattern whether it has
 * to stop. It does not look while it writes what it has found, or copies or clears a graph. A
 * {@code DROP} still runs to its end, because some stores have a faster way for it.
 */
final class StoppableUpdate extends UpdateEngineWorker {
    private final DatasetGraph store;

    StoppableUpdate(DatasetGraph store, Context context) {
        super(new StoppableDataset(store, Context.getOrSetCancelSignal(context)), context);
        this.store = store;
    }

    /** A pattern reads the store itself, because Jena reads some stores in a way of their own. */
    @Override
    protected Iterator<Binding> evalBindings(Query query, DatasetGraph dataset, Context context) {
        return super.evalBindings(query, dataset == datasetGraph ? store : dataset, context);
    }

    @Override
    protected DatasetGraph processUsing(UpdateModify update) {
        return update.getUsing().isEmpty() && update.getUsingNamed().isEmpty() ? null
                : DynamicDatasets.dynamicDataset(update.getUsing(), update.getUsingNamed(), store, false);
    }

    private static final class StoppableDataset extends DatasetGraphWrapper {
        private final AtomicBoolean stop;

        private StoppableDataset(DatasetGraph store, AtomicBoolean stop) {
            super(store);
            this.stop = stop;
        }

        @Override
        public Graph getDefaultGraph() {
            return new StoppableGraph(super.getDefaultGraph(), stop);
        }

        @Override
        public Graph getGraph(Node name) {
            Graph graph = super.getGraph(name);
            return graph == null ? null : new StoppableGraph(graph, stop);
        }

        @Override
        public void add(Quad quad) {
            StoppableGraph.goOn(stop);
            super.add(quad);
        }

        @Override
        public void add(Node graph, Node subject, Node predicate, Node object) {
            StoppableGraph.goOn(stop);
            super.add(graph, subject, predicate, object);
        }

        @Override
        public void delete(Quad quad) {
            StoppableGraph.goOn(stop);
            super.delete(quad);
        }
    }
}
