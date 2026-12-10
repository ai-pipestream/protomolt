package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProvider.TransactionSession;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.ResourceFactory;
import org.apache.jena.riot.out.NodeFmtLib;

/**
 * Package-private O(1) point-read and transactional delta helpers for the
 * {@link SnapshotProjector#CONTROL_GRAPH} control store.
 */
final class ControlGraphStore {
    static final RdfTerm CONTROL_GRAPH_TERM = new RdfTerm.Iri(SnapshotProjector.CONTROL_GRAPH);
    static final Node CONTROL_GRAPH_NODE = NodeFactory.createURI(SnapshotProjector.CONTROL_GRAPH);
    static final RdfTerm EVENT_PROCESSED_TERM = new RdfTerm.Iri(SnapshotProjector.NS + "eventProcessed");
    static final RdfTerm PURGED_TERM = new RdfTerm.Iri(SnapshotProjector.NS + "purged");
    static final RdfTerm NEXT_OFFSET_TERM = new RdfTerm.Iri(SnapshotProjector.NS + "nextOffset");
    static final RdfTerm TRUE_TERM =
            PbRdfCodec.fromJenaNode(ResourceFactory.createTypedLiteral(true).asNode());

    private ControlGraphStore() {}

    static boolean hasControlQuad(
            TransactionSession session,
            String subjectIri,
            RdfTerm predicate,
            RdfTerm object,
            Cancellation cancellation) {
        GraphReadResult res = session.readGraph(
                new GraphReadSelection.QuadPattern(
                        CONTROL_GRAPH_TERM, new RdfTerm.Iri(subjectIri), predicate, object),
                cancellation);
        return !res.quads().isEmpty();
    }

    static OptionalLong readPartitionCheckpoint(
            TransactionSession session, String topic, int partition, Cancellation cancellation) {
        GraphReadResult res = session.readGraph(
                new GraphReadSelection.QuadPattern(
                        CONTROL_GRAPH_TERM,
                        new RdfTerm.Iri(checkpointIri(topic, partition)),
                        NEXT_OFFSET_TERM,
                        null),
                cancellation);
        return maxOffset(res.quads());
    }

    static Model loadSubjectModel(
            TransactionSession session, String subjectIri, Cancellation cancellation) {
        GraphReadResult read = session.readGraph(
                new GraphReadSelection.QuadPattern(
                        CONTROL_GRAPH_TERM, new RdfTerm.Iri(subjectIri), null, null),
                cancellation);
        Model model = ModelFactory.createDefaultModel();
        for (RdfQuad quad : read.quads()) {
            model.getGraph().add(PbRdfCodec.toJenaTriple(quad.asTriple()));
        }
        return model;
    }

    static Model loadNamedGraph(
            TransactionSession session, String graphIri, Cancellation cancellation) {
        GraphReadResult read = session.readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(graphIri), false),
                cancellation);
        return triplesToModel(read.triples());
    }

    static Model triplesToModel(List<RdfTriple> triples) {
        Model model = ModelFactory.createDefaultModel();
        for (RdfTriple triple : triples) {
            model.getGraph().add(PbRdfCodec.toJenaTriple(triple));
        }
        return model;
    }

    static List<RdfTriple> extractTriples(Model model) {
        var triples = new ArrayList<RdfTriple>();
        var iter = model.getGraph().find();
        try {
            while (iter.hasNext()) {
                triples.add(PbRdfCodec.fromJenaTriple(iter.next()));
            }
        } finally {
            iter.close();
        }
        return triples;
    }

    static void commitSubjectAndCheckpoint(
            GraphProvider provider,
            TransactionSession session,
            List<RdfTriple> beforeState,
            Model afterModel,
            EventCheckpoint checkpoint,
            Cancellation cancellation) {
        Set<RdfTriple> beforeSet = new LinkedHashSet<>(beforeState);
        Set<RdfTriple> afterSet = new LinkedHashSet<>(extractTriples(afterModel));
        var toDelete = new ArrayList<RdfTriple>();
        var toAdd = new ArrayList<RdfTriple>();
        for (RdfTriple t : beforeSet) {
            if (!afterSet.contains(t)) {
                toDelete.add(t);
            }
        }
        for (RdfTriple t : afterSet) {
            if (!beforeSet.contains(t)) {
                toAdd.add(t);
            }
        }
        planCheckpointDelta(session, checkpoint, toDelete, toAdd, cancellation);
        applyControlDelta(provider, session, toDelete, toAdd, cancellation);
    }

    static boolean planCheckpointDelta(
            TransactionSession session,
            EventCheckpoint checkpoint,
            List<RdfTriple> toDelete,
            List<RdfTriple> toAdd,
            Cancellation cancellation) {
        if (checkpoint == null) {
            return false;
        }
        boolean changed = false;
        String evtIri = eventIri(checkpoint.eventId());
        if (!hasControlQuad(session, evtIri, EVENT_PROCESSED_TERM, TRUE_TERM, cancellation)) {
            toAdd.add(new RdfTriple(new RdfTerm.Iri(evtIri), EVENT_PROCESSED_TERM, TRUE_TERM));
            changed = true;
        }
        if (checkpoint.hasPartitionOffset()) {
            RdfTerm cpTerm = new RdfTerm.Iri(checkpointIri(checkpoint.topic(), checkpoint.partition()));
            GraphReadResult existingOffsets = session.readGraph(
                    new GraphReadSelection.QuadPattern(CONTROL_GRAPH_TERM, cpTerm, NEXT_OFFSET_TERM, null),
                    cancellation);
            OptionalLong maxExisting = maxOffset(existingOffsets.quads());
            if (maxExisting.isEmpty() || checkpoint.nextOffset() > maxExisting.getAsLong()) {
                for (RdfQuad q : existingOffsets.quads()) {
                    toDelete.add(q.asTriple());
                }
                toAdd.add(new RdfTriple(cpTerm, NEXT_OFFSET_TERM, longTerm(checkpoint.nextOffset())));
                changed = true;
            }
        }
        return changed;
    }

    static void applyControlDelta(
            GraphProvider provider,
            TransactionSession session,
            List<RdfTriple> toDelete,
            List<RdfTriple> toAdd,
            Cancellation cancellation) {
        if (toDelete.isEmpty() && toAdd.isEmpty()) {
            return;
        }
        if (provider instanceof JenaGraphProvider jena) {
            Graph control = jena.dataset().asDatasetGraph().getGraph(CONTROL_GRAPH_NODE);
            for (RdfTriple t : toDelete) {
                control.delete(PbRdfCodec.toJenaTriple(t));
            }
            for (RdfTriple t : toAdd) {
                control.add(PbRdfCodec.toJenaTriple(t));
            }
            return;
        }
        if (toDelete.isEmpty()) {
            session.writeGraph(
                    GraphWriteCommand.appendNamedGraph(SnapshotProjector.CONTROL_GRAPH, toAdd),
                    cancellation);
            return;
        }
        if (provider.capabilities().getCapabilitiesList().contains(GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE)) {
            session.update(SparqlUpdateCall.of(buildDeltaUpdate(toDelete, toAdd)), cancellation);
            return;
        }
        Model full = loadNamedGraph(session, SnapshotProjector.CONTROL_GRAPH, cancellation);
        try {
            for (RdfTriple t : toDelete) {
                full.getGraph().delete(PbRdfCodec.toJenaTriple(t));
            }
            for (RdfTriple t : toAdd) {
                full.getGraph().add(PbRdfCodec.toJenaTriple(t));
            }
            session.writeGraph(
                    GraphWriteCommand.replaceNamedGraph(SnapshotProjector.CONTROL_GRAPH, extractTriples(full)),
                    cancellation);
        } finally {
            full.close();
        }
    }

    static String eventIri(String eventId) {
        return SnapshotProjector.NS + "event:" + encodeToken(eventId);
    }

    static String checkpointIri(String topic, int partition) {
        return SnapshotProjector.NS + "checkpoint:" + encodeToken(topic) + ":" + partition;
    }

    private static String buildDeltaUpdate(List<RdfTriple> toDelete, List<RdfTriple> toAdd) {
        var sb = new StringBuilder();
        if (!toDelete.isEmpty()) {
            sb.append("DELETE DATA { GRAPH <").append(SnapshotProjector.CONTROL_GRAPH).append("> {\n");
            for (RdfTriple t : toDelete) {
                sb.append(NodeFmtLib.strNT(PbRdfCodec.toJenaTriple(t))).append('\n');
            }
            sb.append("} }");
        }
        if (!toAdd.isEmpty()) {
            if (!sb.isEmpty()) {
                sb.append(" ;\n");
            }
            sb.append("INSERT DATA { GRAPH <").append(SnapshotProjector.CONTROL_GRAPH).append("> {\n");
            for (RdfTriple t : toAdd) {
                sb.append(NodeFmtLib.strNT(PbRdfCodec.toJenaTriple(t))).append('\n');
            }
            sb.append("} }");
        }
        return sb.toString();
    }

    private static OptionalLong maxOffset(List<RdfQuad> quads) {
        boolean found = false;
        long max = 0L;
        for (RdfQuad q : quads) {
            if (q.object() instanceof RdfTerm.Literal lit) {
                long value = Long.parseLong(lit.lexicalForm());
                if (!found || value > max) {
                    max = value;
                    found = true;
                }
            }
        }
        return found ? OptionalLong.of(max) : OptionalLong.empty();
    }

    private static RdfTerm longTerm(long value) {
        return PbRdfCodec.fromJenaNode(ResourceFactory.createTypedLiteral(value).asNode());
    }

    private static String encodeToken(String text) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }
}
