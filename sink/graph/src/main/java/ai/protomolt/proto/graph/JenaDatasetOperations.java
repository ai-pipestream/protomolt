package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.SparqlDatasetAuthorizer.AuthorizedQuery;
import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteDisposition;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteSummary;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Triple;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryException;
import org.apache.jena.query.Syntax;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.exec.QueryExec;
import org.apache.jena.sparql.exec.RowSet;
import org.apache.jena.sparql.modify.UsingList;
import org.apache.jena.update.UpdateException;
import org.apache.jena.update.UpdateFactory;
import org.apache.jena.update.UpdateRequest;

/**
 * Package-private execution operations on an active transactional Jena {@link DatasetGraph}.
 */
final class JenaDatasetOperations {
    private static final Node EMPTY_LEDGER_NODE =
            NodeFactory.createURI(SparqlDatasetAuthorizer.EMPTY_GRAPH_LEDGER);
    private static final Node EMPTY_MARKER_PREDICATE =
            NodeFactory.createURI(SnapshotProjector.NS + "system:emptyGraphPresent");
    private static final Node TRUE_LITERAL = NodeFactory.createLiteralByValue(Boolean.TRUE);

    private JenaDatasetOperations() {}

    static GraphReadResult readInActiveTxn(
            DatasetGraph dsg,
            GraphProviderCapabilities capabilities,
            GraphReadSelection selection,
            Cancellation cancellation) {
        long responseBytes = 0L;
        return switch (selection) {
            case GraphReadSelection.TargetGraph tg -> readSingleGraph(dsg, capabilities, tg, cancellation);
            case GraphReadSelection.EntireDataset ignored -> {
                var quads = new ArrayList<RdfQuad>();
                Iterator<Quad> iter = dsg.find();
                while (iter.hasNext()) {
                    cancellation.check();
                    Quad q = iter.next();
                    if (EMPTY_LEDGER_NODE.equals(q.getGraph())) {
                        continue;
                    }
                    RdfQuad mapped = PbRdfCodec.fromJenaQuad(q);
                    responseBytes += mapped.estimatedBytes();
                    GraphCapabilityGuards.requireResponseBudget(capabilities, responseBytes);
                    quads.add(mapped);
                }
                yield new GraphReadResult(true, List.of(), quads, Map.of());
            }
            case GraphReadSelection.QuadPattern qp -> {
                Node g = qp.graph() == null ? Node.ANY : PbRdfCodec.toJenaNode(qp.graph());
                Node s = qp.subject() == null ? Node.ANY : PbRdfCodec.toJenaNode(qp.subject());
                Node p = qp.predicate() == null ? Node.ANY : PbRdfCodec.toJenaNode(qp.predicate());
                Node o = qp.object() == null ? Node.ANY : PbRdfCodec.toJenaNode(qp.object());
                var quads = new ArrayList<RdfQuad>();
                Iterator<Quad> iter = dsg.find(g, s, p, o);
                while (iter.hasNext()) {
                    cancellation.check();
                    Quad q = iter.next();
                    if (EMPTY_LEDGER_NODE.equals(q.getGraph())) {
                        continue;
                    }
                    RdfQuad mapped = PbRdfCodec.fromJenaQuad(q);
                    responseBytes += mapped.estimatedBytes();
                    GraphCapabilityGuards.requireResponseBudget(capabilities, responseBytes);
                    quads.add(mapped);
                }
                yield new GraphReadResult(true, List.of(), quads, Map.of());
            }
        };
    }

    private static GraphReadResult readSingleGraph(
            DatasetGraph dsg,
            GraphProviderCapabilities capabilities,
            GraphReadSelection.TargetGraph tg,
            Cancellation cancellation) {
        GraphTargetSpec target = tg.target();
        if (target.isDefaultGraph()) {
            return collectGraphTriples(dsg.getDefaultGraph(), capabilities, cancellation);
        }
        Node graphNode = PbRdfCodec.toJenaNode(target.graphName());
        boolean hasQuads = dsg.find(graphNode, Node.ANY, Node.ANY, Node.ANY).hasNext();
        boolean markedEmpty = dsg.contains(EMPTY_LEDGER_NODE, graphNode, EMPTY_MARKER_PREDICATE, TRUE_LITERAL);
        if (!hasQuads && !markedEmpty) {
            if (tg.failIfAbsent()) {
                throw GraphProviderException.notFound("Named graph does not exist: " + target.graphName());
            }
            return GraphReadResult.absent();
        }
        return collectGraphTriples(dsg.getGraph(graphNode), capabilities, cancellation);
    }

    private static GraphReadResult collectGraphTriples(
            Graph graph, GraphProviderCapabilities capabilities, Cancellation cancellation) {
        var triples = new ArrayList<RdfTriple>();
        long responseBytes = 0L;
        var iter = graph.find();
        try {
            while (iter.hasNext()) {
                cancellation.check();
                RdfTriple mapped = PbRdfCodec.fromJenaTriple(iter.next());
                responseBytes += mapped.estimatedBytes();
                GraphCapabilityGuards.requireResponseBudget(capabilities, responseBytes);
                triples.add(mapped);
            }
        } finally {
            iter.close();
        }
        return new GraphReadResult(true, triples, List.of(), Map.copyOf(graph.getPrefixMapping().getNsPrefixMap()));
    }

    static GraphWriteSummary writeInActiveTxn(
            DatasetGraph dsg,
            GraphWriteCommand command,
            List<RdfPatchOperation> patchSink,
            Cancellation cancellation) {
        if (command.entireDataset()) {
            if (command.disposition() != GraphWriteDisposition.APPEND) {
                dsg.clear();
            }
            long written = 0L;
            for (RdfQuad quad : command.quads()) {
                cancellation.check();
                dsg.add(PbRdfCodec.toJenaQuad(quad));
                if (patchSink != null) {
                    patchSink.add(new RdfPatchOperation.AddQuad(quad));
                }
                written++;
            }
            return new GraphWriteSummary(written, 0L);
        }

        GraphTargetSpec target = command.target();
        Node graphNode = target.isDefaultGraph() ? null : PbRdfCodec.toJenaNode(target.graphName());
        if (command.disposition() == GraphWriteDisposition.CLEAR) {
            if (graphNode == null) {
                dsg.getDefaultGraph().clear();
            } else {
                dsg.removeGraph(graphNode);
                dsg.delete(EMPTY_LEDGER_NODE, graphNode, EMPTY_MARKER_PREDICATE, TRUE_LITERAL);
            }
            return new GraphWriteSummary(0L, 0L);
        }

        Graph targetGraph = graphNode == null ? dsg.getDefaultGraph() : dsg.getGraph(graphNode);
        if (command.disposition() == GraphWriteDisposition.REPLACE) {
            targetGraph.clear();
        }
        long written = 0L;
        for (RdfTriple triple : command.triples()) {
            cancellation.check();
            targetGraph.add(PbRdfCodec.toJenaTriple(triple));
            if (patchSink != null) {
                patchSink.add(new RdfPatchOperation.AddQuad(
                        new RdfQuad(target.graphName(), triple.subject(), triple.predicate(), triple.object())));
            }
            written++;
        }
        if (graphNode != null) {
            if (targetGraph.isEmpty()) {
                dsg.add(EMPTY_LEDGER_NODE, graphNode, EMPTY_MARKER_PREDICATE, TRUE_LITERAL);
            } else {
                dsg.delete(EMPTY_LEDGER_NODE, graphNode, EMPTY_MARKER_PREDICATE, TRUE_LITERAL);
            }
        }
        return new GraphWriteSummary(written, 0L);
    }

    static SparqlQueryResult evaluateQueryInActiveTxn(
            DatasetGraph dsg,
            GraphProviderCapabilities capabilities,
            AuthorizedQuery authorized,
            Cancellation cancellation) {
        DatasetGraph restricted = SparqlDatasetAuthorizer.restrictDataset(dsg, authorized);
        Query query = authorized.parsedQuery();
        long responseBytes = 0L;
        try (QueryExec qExec = QueryExec.dataset(restricted).query(query).build()) {
            if (query.isSelectType()) {
                List<String> vars = List.copyOf(query.getResultVars());
                RowSet rowSet = qExec.select();
                var rows = new ArrayList<Map<String, RdfTerm>>();
                while (rowSet.hasNext()) {
                    cancellation.check();
                    Binding binding = rowSet.next();
                    var row = new LinkedHashMap<String, RdfTerm>();
                    for (String varName : vars) {
                        Node val = binding.get(varName);
                        if (val != null) {
                            RdfTerm term = PbRdfCodec.fromJenaNode(val);
                            responseBytes += term.estimatedBytes() + varName.getBytes(StandardCharsets.UTF_8).length;
                            row.put(varName, term);
                        }
                    }
                    GraphCapabilityGuards.requireResponseBudget(capabilities, responseBytes);
                    rows.add(row);
                }
                return new SparqlQueryResult.Select(vars, rows);
            }
            if (query.isAskType()) {
                return new SparqlQueryResult.Ask(qExec.ask());
            }
            if (query.isConstructType() || query.isDescribeType()) {
                Iterator<Triple> iter = query.isDescribeType()
                        ? qExec.describeTriples()
                        : qExec.constructTriples();
                var triples = new ArrayList<RdfTriple>();
                while (iter.hasNext()) {
                    cancellation.check();
                    RdfTriple triple = PbRdfCodec.fromJenaTriple(iter.next());
                    responseBytes += triple.estimatedBytes();
                    GraphCapabilityGuards.requireResponseBudget(capabilities, responseBytes);
                    triples.add(triple);
                }
                return new SparqlQueryResult.Construct(
                        triples, Map.copyOf(query.getPrefixMapping().getNsPrefixMap()));
            }
            throw GraphProviderException.invalidArgument("Unsupported SPARQL query type: " + query, null);
        } catch (QueryException ex) {
            throw GraphProviderException.invalidArgument("SPARQL query execution failed: " + ex.getMessage(), ex);
        }
    }

    static void validateWriteBudget(GraphProviderCapabilities capabilities, GraphWriteCommand command) {
        if (!command.entireDataset() && command.target().graphName() != null) {
            GraphCapabilityGuards.requireTermSupported(capabilities, command.target().graphName());
        }
        GraphCapabilityGuards.requireStatementsSupported(
                capabilities, command.triples(), command.quads());
        long bytes = 16L;
        for (RdfTriple t : command.triples()) {
            bytes += t.estimatedBytes();
        }
        for (RdfQuad q : command.quads()) {
            bytes += q.estimatedBytes();
        }
        GraphCapabilityGuards.requireRequestBudget(capabilities, bytes);
    }

    static UpdateRequest parseUpdateWithUsing(GraphProviderCapabilities capabilities, SparqlUpdateCall call) {
        GraphCapabilityGuards.requireSparqlRequestBudget(capabilities, call.update(), call.baseUri(),
                call.usingGraphIris(), call.usingNamedGraphIris());
        try {
            String base = (call.baseUri() == null || call.baseUri().isEmpty()) ? null : call.baseUri();
            UpdateRequest parsed = UpdateFactory.create(call.update(), base, Syntax.syntaxARQ);
            if (call.usingGraphIris().isEmpty() && call.usingNamedGraphIris().isEmpty()) {
                return parsed;
            }
            UsingList using = new UsingList();
            for (String iri : call.usingGraphIris()) {
                using.addUsing(NodeFactory.createURI(iri));
            }
            for (String iri : call.usingNamedGraphIris()) {
                using.addUsingNamed(NodeFactory.createURI(iri));
            }
            return UsingList.modifyUpdateForUsingList(parsed, using);
        } catch (UpdateException | QueryException ex) {
            throw GraphProviderException.invalidArgument("Malformed SPARQL Update: " + ex.getMessage(), ex);
        }
    }

    static void applySinglePatchOp(
            DatasetGraph dsg, GraphProviderCapabilities capabilities, RdfPatchOperation op) {
        switch (op) {
            case RdfPatchOperation.AddQuad add -> {
                GraphCapabilityGuards.requireStatementsSupported(
                        capabilities, List.of(), List.of(add.quad()));
                dsg.add(PbRdfCodec.toJenaQuad(add.quad()));
            }
            case RdfPatchOperation.DeleteQuad del -> dsg.delete(PbRdfCodec.toJenaQuad(del.quad()));
            case RdfPatchOperation.AddPrefix ap -> {
                Graph g = ap.graph() == null
                        ? dsg.getDefaultGraph()
                        : dsg.getGraph(PbRdfCodec.toJenaNode(ap.graph()));
                g.getPrefixMapping().setNsPrefix(ap.prefix(), ap.iri());
            }
            case RdfPatchOperation.DeletePrefix dp -> {
                Graph g = dp.graph() == null
                        ? dsg.getDefaultGraph()
                        : dsg.getGraph(PbRdfCodec.toJenaNode(dp.graph()));
                g.getPrefixMapping().removeNsPrefix(dp.prefix());
            }
            case RdfPatchOperation.Header ignored -> {
                // Header metadata does not mutate dataset quads.
            }
        }
    }
}
