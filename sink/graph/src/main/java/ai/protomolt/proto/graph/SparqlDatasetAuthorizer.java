package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.jena.atlas.AtlasException;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.irix.IRIs;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryException;
import org.apache.jena.query.SortCondition;
import org.apache.jena.riot.system.streammgr.LocatorFile;
import org.apache.jena.sparql.algebra.Algebra;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.OpVisitorBase;
import org.apache.jena.sparql.algebra.op.OpDatasetNames;
import org.apache.jena.sparql.algebra.op.OpGraph;
import org.apache.jena.sparql.algebra.op.OpGroup;
import org.apache.jena.sparql.algebra.op.OpOrder;
import org.apache.jena.sparql.algebra.op.OpPath;
import org.apache.jena.sparql.algebra.op.OpService;
import org.apache.jena.sparql.algebra.walker.Walker;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DynamicDatasets;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.expr.ExprAggregator;
import org.apache.jena.sparql.expr.ExprFunctionN;
import org.apache.jena.sparql.expr.ExprFunctionOp;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.ExprVisitor;
import org.apache.jena.sparql.expr.ExprVisitorBase;
import org.apache.jena.sparql.expr.aggregate.AggFoldList;
import org.apache.jena.sparql.expr.aggregate.AggFoldMap;
import org.apache.jena.sparql.expr.aggregate.Aggregator;
import org.apache.jena.sparql.modify.request.UpdateLoad;
import org.apache.jena.sparql.modify.request.UpdateModify;
import org.apache.jena.sparql.path.P_Distinct;
import org.apache.jena.sparql.path.P_Multi;
import org.apache.jena.sparql.path.P_NegPropSet;
import org.apache.jena.sparql.path.P_Path0;
import org.apache.jena.sparql.path.P_Path1;
import org.apache.jena.sparql.path.P_Path2;
import org.apache.jena.sparql.path.PathVisitorByType;
import org.apache.jena.sparql.syntax.ElementNamedGraph;
import org.apache.jena.sparql.syntax.ElementService;
import org.apache.jena.sparql.syntax.ElementVisitorBase;
import org.apache.jena.sparql.syntax.ElementWalker;
import org.apache.jena.update.Update;
import org.apache.jena.update.UpdateRequest;

/**
 * Parses SPARQL queries through Apache Jena's AST and algebra compiler (zero regex) and
 * enforces caller-visible dataset boundaries before joins, aggregates, or property paths execute.
 * <p>
 * Any {@code FROM}, {@code FROM NAMED}, or constant {@code GRAPH <iri>} naming an unauthorized
 * or internal system graph fails with {@code PERMISSION_DENIED} before evaluation. Federated
 * {@code SERVICE} clauses fail with {@code PERMISSION_DENIED} unless both the provider capability
 * and per-request restriction explicitly authorize federation. An update may use {@code SERVICE}
 * and {@code LOAD} only when the provider declares the capability for it. A query or update that
 * names a function outside {@link SparqlFunctions} fails with {@code PERMISSION_DENIED}.
 */
public final class SparqlDatasetAuthorizer {

    /** Internal system graph recording explicitly created empty named graphs. */
    public static final String EMPTY_GRAPH_LEDGER = SnapshotProjector.NS + "system:empty-graphs";

    /** Sentinel named-graph IRI carrying an explicit empty-dataset restriction over gRPC. */
    public static final String EMPTY_RESTRICTION_SENTINEL =
            SnapshotProjector.NS + "system:empty-dataset-restriction";

    private SparqlDatasetAuthorizer() {}

    /**
     * Per-request authorization policy computing the caller's currently visible named graphs.
     * Re-evaluated on every request so ACL revocations apply immediately on the next call.
     */
    @FunctionalInterface
    public interface CallerGraphPolicy<C> {
        /** Returns the exact set of named-graph IRIs visible to {@code caller} for this request. */
        Set<String> visibleNamedGraphs(C caller);

        /** Builds a scoped {@link SparqlDatasetRestriction} from {@code caller}'s current visibility. */
        default SparqlDatasetRestriction restrict(C caller, boolean includeVisibleInDefaultGraph) {
            Set<String> visible = Objects.requireNonNull(visibleNamedGraphs(caller), "visibleNamedGraphs");
            return SparqlDatasetRestriction.scoped(
                    includeVisibleInDefaultGraph ? visible : Set.of(), visible);
        }
    }

    /** Verified query AST paired with its sanitized protocol dataset IRIs. */
    public record AuthorizedQuery(
            Query parsedQuery,
            List<Node> defaultGraphNodes,
            List<Node> namedGraphNodes,
            List<String> wireDefaultGraphIris,
            List<String> wireNamedGraphIris) {}

    /**
     * Parses {@code call.query()}, verifies AST and algebra authorization against
     * {@code capabilities} and {@code call.restriction()}, and strips query-embedded
     * {@code FROM} / {@code FROM NAMED} clauses so the protocol dataset always overrides them.
     */
    public static AuthorizedQuery authorizeAndParse(
            GraphProviderCapabilities capabilities, SparqlQueryCall call) {
        JenaDefaultBase.hideWorkingDirectory();
        return authorizeAndParse(capabilities, call, true);
    }

    /**
     * Checks a query like {@link #authorizeAndParse} before it is sent to a server, but leaves out
     * the rules of {@link SparqlFunctions}, which protect the process that runs it. The server has
     * its own, and this process keeps the defaults of its Jena.
     */
    static AuthorizedQuery authorizeBeforeSending(GraphProviderCapabilities capabilities, SparqlQueryCall call) {
        return authorizeAndParse(capabilities, call, false);
    }

    private static AuthorizedQuery authorizeAndParse(
            GraphProviderCapabilities capabilities, SparqlQueryCall call, boolean runsHere) {
        Objects.requireNonNull(capabilities, "capabilities");
        Objects.requireNonNull(call, "call");
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY);
        SparqlDatasetRestriction restriction = call.restriction();
        GraphCapabilityGuards.requireSparqlRequestBudget(capabilities, call.query(), call.baseUri(),
                restriction.defaultGraphIris(), restriction.namedGraphIris());
        for (String iri : restriction.defaultGraphIris()) {
            rejectReservedOrSpecialIri(iri);
        }
        for (String iri : restriction.namedGraphIris()) {
            rejectReservedOrSpecialIri(iri);
        }

        Query parsed;
        try {
            parsed = SparqlText.parseQuery(call.query(), call.baseUri(),
                    runsHere ? IRIs.getBaseStr() : SparqlText.DEFAULT_BASE);
        } catch (QueryException ex) {
            throw GraphProviderException.invalidArgument("Malformed SPARQL query: " + ex.getMessage(), ex);
        }

        if (parsed.isJsonType()) {
            throw GraphProviderException.invalidArgument(
                    "SPARQL JSON query form is not permitted on binary PB_RDF providers", null);
        }

        Set<String> authorized = restriction.authorizedGraphs();
        for (String fromIri : parsed.getGraphURIs()) {
            requireAuthorizedGraphReference(fromIri, authorized, "FROM");
        }
        for (String fromNamedIri : parsed.getNamedGraphURIs()) {
            requireAuthorizedGraphReference(fromNamedIri, authorized, "FROM NAMED");
        }

        boolean federationAllowed = restriction.allowFederation()
                && capabilities.getCapabilitiesList()
                        .contains(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION);
        inspectSyntaxAndAlgebra(parsed, restriction.namedGraphIris(), authorized, federationAllowed, runsHere);

        // W3C SPARQL Protocol parity: protocol dataset overrides any query FROM / FROM NAMED.
        parsed.getGraphURIs().clear();
        parsed.getNamedGraphURIs().clear();

        List<Node> defaultNodes = parsed.isUnknownType()
                ? List.of()
                : toNodes(restriction.defaultGraphIris());
        List<Node> namedNodes = toNodes(restriction.namedGraphIris());
        List<String> wireDefaults = List.copyOf(restriction.defaultGraphIris());
        List<String> wireNamed = restriction.namedGraphIris().isEmpty() && wireDefaults.isEmpty()
                ? List.of(EMPTY_RESTRICTION_SENTINEL)
                : List.copyOf(restriction.namedGraphIris());

        return new AuthorizedQuery(parsed, defaultNodes, namedNodes, wireDefaults, wireNamed);
    }

    /**
     * Wraps {@code underlying} in a read-only restricted {@link DatasetGraph} containing ONLY
     * {@code authorized.defaultGraphNodes()} in the default graph and {@code authorized.namedGraphNodes()}
     * as named graphs, never exposing the union of all named graphs to a scoped caller.
     */
    public static DatasetGraph restrictDataset(DatasetGraph underlying, AuthorizedQuery authorized) {
        Objects.requireNonNull(underlying, "underlying");
        Objects.requireNonNull(authorized, "authorized");
        return DynamicDatasets.dynamicDataset(
                authorized.defaultGraphNodes(),
                authorized.namedGraphNodes(),
                underlying,
                false);
    }

    /** Helper evaluating a caller-scoped query with per-request policy lookup. */
    public static <C, R> R executeScoped(
            C caller,
            CallerGraphPolicy<C> policy,
            boolean includeVisibleInDefaultGraph,
            String sparql,
            Function<SparqlQueryCall, R> executor) {
        SparqlDatasetRestriction restriction = policy.restrict(caller, includeVisibleInDefaultGraph);
        return executor.apply(SparqlQueryCall.of(sparql, restriction));
    }

    /** Returns true if {@code graphIri} is an internal projector or system control graph. */
    public static boolean isInternalControlGraph(String graphIri) {
        return SnapshotProjector.CONTROL_GRAPH.equals(graphIri)
                || EMPTY_GRAPH_LEDGER.equals(graphIri)
                || EMPTY_RESTRICTION_SENTINEL.equals(graphIri);
    }

    private static void inspectSyntaxAndAlgebra(
            Query parsed,
            Set<String> authorizedNamed,
            Set<String> allAuthorized,
            boolean federationAllowed,
            boolean runsHere) {
        if (parsed.getQueryPattern() != null) {
            ElementWalker.walk(parsed.getQueryPattern(), new ElementVisitorBase() {
                @Override
                public void visit(ElementService el) {
                    if (!federationAllowed) {
                        throw GraphProviderException.permissionDenied(
                                "SPARQL SERVICE federated queries are refused");
                    }
                }

                @Override
                public void visit(ElementNamedGraph el) {
                    Node graphNode = el.getGraphNameNode();
                    if (graphNode != null && graphNode.isURI()) {
                        requireAuthorizedGraphReference(graphNode.getURI(), authorizedNamed, "GRAPH");
                    }
                }
            });
        }
        walkEveryExpression(Algebra.compile(parsed), new PatternVisitor(runsHere) {
            @Override
            public void visit(OpService opService) {
                if (!federationAllowed) {
                    throw GraphProviderException.permissionDenied(
                            "SPARQL SERVICE federated queries are refused");
                }
            }

            @Override
            public void visit(OpGraph opGraph) {
                Node node = opGraph.getNode();
                if (node != null && node.isURI()) {
                    requireAuthorizedGraphReference(node.getURI(), authorizedNamed, "GRAPH");
                }
            }

            @Override
            public void visit(OpDatasetNames dsNames) {
                Node node = dsNames.getGraphNode();
                if (node != null && node.isURI()) {
                    requireAuthorizedGraphReference(node.getURI(), allAuthorized, "GRAPH");
                }
            }
        });
    }

    /**
     * Refuses the operations of {@code update} that read data from outside the dataset, unless
     * {@code capabilities} declares them: {@code LOAD}, which fetches a URL or reads a file of
     * this process, and {@code SERVICE} in a {@code WHERE} clause. {@code SILENT} does not change
     * that. Refuses the same functions as in a query. An update has no per-request graph
     * restriction: it is reserved for the trusted control plane.
     */
    static void requireNothingBesidesTheDataset(GraphProviderCapabilities capabilities, UpdateRequest update) {
        List<GraphCapability> declared = capabilities.getCapabilitiesList();
        boolean loadAllowed = declared.contains(GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD);
        boolean federationAllowed = declared.contains(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION);
        for (Update operation : update.getOperations()) {
            if (operation instanceof UpdateLoad load) {
                if (!loadAllowed) {
                    throw GraphProviderException.permissionDenied("SPARQL LOAD is refused: provider '"
                            + capabilities.getProviderName() + "' does not declare "
                            + GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD.name());
                }
                requireNoRelativeFile(load);
            }
            if (operation instanceof UpdateModify modify) {
                walkEveryExpression(Algebra.compile(modify.getWherePattern()), new PatternVisitor(true) {
                    @Override
                    public void visit(OpService opService) {
                        if (!federationAllowed) {
                            throw GraphProviderException.permissionDenied(
                                    "SPARQL SERVICE federated updates are refused");
                        }
                    }
                });
            }
        }
    }

    /**
     * Refuses a file name that would start in the working directory. {@code file:x} has been
     * resolved by now, but Jena leaves {@code FILE:x} as it is, and reads it as a file all the same.
     */
    private static void requireNoRelativeFile(UpdateLoad load) {
        String file;
        try {
            file = new LocatorFile().toFileName(load.getSource());
        } catch (AtlasException badEscape) {
            throw GraphProviderException.invalidArgument("SPARQL LOAD cannot decode the name of a file: "
                    + load.getSource() + ": " + badEscape.getMessage(), badEscape);
        }
        if (file != null && !new File(file).isAbsolute()) {
            throw GraphProviderException.invalidArgument(
                    "SPARQL LOAD needs the full path of a file: " + load.getSource(), null);
        }
    }

    /**
     * Visits every operator of {@code algebra}, including those of an {@code EXISTS} or
     * {@code NOT EXISTS} inside any expression.
     */
    private static void walkEveryExpression(Op algebra, PatternVisitor visitor) {
        Walker.walk(algebra, visitor, visitor.expressions);
    }

    /** Passes on the pattern of each {@code EXISTS} and {@code NOT EXISTS}, also of those inside another one. */
    static void forEachExists(Op algebra, Consumer<Op> visitor) {
        walkEveryExpression(algebra, new PatternVisitor(false) {
            @Override
            void visitExists(Op pattern) {
                visitor.accept(pattern);
            }
        });
    }

    /**
     * Operator visitor that also reaches sort conditions, aggregate arguments and paths, which
     * Jena's {@link Walker} leaves to the visitor. Refuses the functions outside {@link SparqlFunctions}
     * if this process runs the text.
     *
     * <p>In Jena 6.4.0 two places evaluate without the settings of the query, so without its function
     * tables: the {@code ORDER BY} of a {@code FOLD}, and what is below {@code DISTINCT(path)} or
     * {@code MULTI(path)}. There this check is the only one. A listed property function inside a path
     * also runs without them, which changes nothing, because these functions look up no names.
     */
    private abstract static class PatternVisitor extends OpVisitorBase {
        private final boolean runsHere;
        private final ExprVisitor expressions = new ExprVisitorBase() {
            @Override
            public void visit(ExprFunctionN function) {
                if (runsHere) {
                    SparqlFunctions.requireListed(function);
                }
            }

            @Override
            public void visit(ExprFunctionOp exists) {
                visitExists(exists.getGraphPattern());
            }

            @Override
            public void visit(ExprAggregator aggregate) {
                visitArguments(aggregate.getAggregator(), this);
            }
        };

        private final ExprVisitor foldOrder = new ExprVisitorBase() {
            @Override
            public void visit(ExprFunctionN function) {
                SparqlFunctions.requireListedWithoutSettings(function);
            }

            @Override
            public void visit(ExprFunctionOp pattern) {
                throw SparqlFunctions.refusedInFold("it has a graph pattern");
            }

            @Override
            public void visit(ExprAggregator aggregate) {
                visitArguments(aggregate.getAggregator(), this);
            }
        };

        private PatternVisitor(boolean runsHere) {
            this.runsHere = runsHere;
        }

        /** Called for each {@code EXISTS} and {@code NOT EXISTS}, after everything in its pattern. */
        void visitExists(Op pattern) {}

        private void visitArguments(Aggregator aggregator, ExprVisitor visitor) {
            if (runsHere) {
                SparqlFunctions.requireListed(aggregator);
            }
            ExprList arguments = aggregator.getExprList();
            if (arguments == null) { // COUNT(*)
                return;
            }
            int values = aggregator instanceof AggFoldList ? 1
                    : aggregator instanceof AggFoldMap ? 2 : arguments.size();
            Walker.walk(arguments.subList(0, values), this, visitor);
            Walker.walk(arguments.tail(values), this, runsHere ? foldOrder : visitor);
        }

        @Override
        public final void visit(OpPath path) {
            if (runsHere) {
                path.getTriplePath().getPath().visit(new PathPredicates(false));
            }
        }

        @Override
        public final void visit(OpOrder order) {
            for (SortCondition condition : order.getConditions()) {
                Walker.walk(condition.getExpression(), this, expressions);
            }
        }

        @Override
        public final void visit(OpGroup group) {
            for (ExprAggregator aggregate : group.getAggregators()) {
                Walker.walk(aggregate, this, expressions);
            }
        }
    }

    /** Checks the predicates of a path that Jena evaluates without the settings of the query. */
    private static final class PathPredicates extends PathVisitorByType {
        private final boolean withoutSettings;

        private PathPredicates(boolean withoutSettings) {
            this.withoutSettings = withoutSettings;
        }

        @Override
        public void visit(P_Distinct path) {
            path.getSubPath().visit(new PathPredicates(true));
        }

        @Override
        public void visit(P_Multi path) {
            path.getSubPath().visit(new PathPredicates(true));
        }

        @Override
        public void visit0(P_Path0 path) {
            if (withoutSettings) {
                SparqlFunctions.requireListedWithoutSettings(path.getNode());
            }
        }

        @Override
        public void visit1(P_Path1 path) {
            path.getSubPath().visit(this);
        }

        @Override
        public void visit2(P_Path2 path) {
            path.getLeft().visit(this);
            path.getRight().visit(this);
        }

        /** The predicates of a negated set are only compared with those in the data. */
        @Override
        public void visitNegPS(P_NegPropSet path) {}
    }

    private static void requireAuthorizedGraphReference(
            String iri, Set<String> allowedSet, String clause) {
        rejectReservedOrSpecialIri(iri);
        if (!allowedSet.contains(iri)) {
            throw GraphProviderException.permissionDenied(
                    "Unauthorized graph IRI in SPARQL " + clause + " clause: " + iri);
        }
    }

    private static void rejectReservedOrSpecialIri(String iri) {
        if (isInternalControlGraph(iri)) {
            throw GraphProviderException.permissionDenied(
                    "Internal control graph is not caller-visible: " + iri);
        }
        Node node = NodeFactory.createURI(iri);
        if (Quad.isUnionGraph(node) || Quad.isDefaultGraph(node)) {
            throw GraphProviderException.permissionDenied(
                    "Special ARQ union or default graph URI is forbidden in dataset restrictions: " + iri);
        }
    }

    private static List<Node> toNodes(Set<String> iris) {
        var nodes = new ArrayList<Node>(iris.size());
        for (String iri : iris) {
            nodes.add(NodeFactory.createURI(iri));
        }
        return nodes;
    }
}
