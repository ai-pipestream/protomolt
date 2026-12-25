package ai.protomolt.proto.graph;

import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.GraphUtil;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.Triple;
import org.apache.jena.graph.impl.WrappedGraph;
import org.apache.jena.query.QueryCancelledException;
import org.apache.jena.util.iterator.ExtendedIterator;

/**
 * A graph that looks at each triple that is read, added or cleared whether the query or update has to
 * stop.
 */
final class StoppableGraph extends WrappedGraph {
    private final AtomicBoolean stop;

    StoppableGraph(Graph graph, AtomicBoolean stop) {
        super(graph);
        this.stop = stop;
    }

    /** Throws what Jena throws if it finds between two rows that it has to stop. */
    static void goOn(AtomicBoolean stop) {
        if (stop.get() || Thread.currentThread().isInterrupted()) {
            throw new QueryCancelledException();
        }
    }

    @Override
    public ExtendedIterator<Triple> find(Triple pattern) {
        return find(pattern.getSubject(), pattern.getPredicate(), pattern.getObject());
    }

    @Override
    public ExtendedIterator<Triple> find(Node subject, Node predicate, Node object) {
        return base.find(subject, predicate, object).filterKeep(triple -> {
            goOn(stop);
            return true;
        });
    }

    @Override
    public void add(Triple triple) {
        goOn(stop);
        super.add(triple);
    }

    @Override
    public void performAdd(Triple triple) {
        goOn(stop);
        super.performAdd(triple);
    }

    /** Jena removes the triples of its own stores one by one, too. */
    @Override
    public void clear() {
        GraphUtil.remove(this, Node.ANY, Node.ANY, Node.ANY);
    }
}
