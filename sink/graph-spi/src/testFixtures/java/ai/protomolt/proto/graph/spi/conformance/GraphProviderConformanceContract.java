package ai.protomolt.proto.graph.spi.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteDisposition;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.DocumentCoordinate;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.RevisionSpec;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.ViewSnapshot;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.GraphPublicationOutcome;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import ai.protomolt.proto.graph.v1.RdfVersion;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Shared provider qualification contract executed under {@code :integrationTest} against
 * every local and remote {@link GraphProvider} implementation.
 */
public abstract class GraphProviderConformanceContract {

    private static final String SKOS_BROADER = "http://www.w3.org/2004/02/skos/core#broader";
    private static final String EX = "https://example.org/conformance/";

    /** Returns the primary RDF 1.2 provider under test. */
    protected abstract GraphProvider provider();

    /** Closes and reopens the provider over the same durable storage to prove crash/restart recovery. */
    protected abstract GraphProvider reopenProvider() throws Exception;

    /** Creates an isolated provider instance configured with custom capabilities (RDF 1.1 or tight byte limits). */
    protected abstract GraphProvider providerWithCapabilities(GraphProviderCapabilities customCapabilities)
            throws Exception;

    @Test
    void rdf11AndRdf12TermFidelityAndBlankNodeScopeHoldAcrossBatches() {
        String graphIri = EX + "terms-graph";
        RdfTerm.Iri s = new RdfTerm.Iri(EX + "subject-1");
        RdfTerm.Iri pText = new RdfTerm.Iri(EX + "text");
        RdfTerm.Iri pLang = new RdfTerm.Iri(EX + "lang");
        RdfTerm.Iri pDirRtl = new RdfTerm.Iri(EX + "dirRtl");
        RdfTerm.Iri pDirLtr = new RdfTerm.Iri(EX + "dirLtr");
        RdfTerm.Iri pDate = new RdfTerm.Iri(EX + "date");
        RdfTerm.Iri pInt = new RdfTerm.Iri(EX + "intVal");
        RdfTerm.Iri pDouble = new RdfTerm.Iri(EX + "doubleVal");
        RdfTerm.Iri pDec = new RdfTerm.Iri(EX + "decVal");
        RdfTerm.Iri pReified = new RdfTerm.Iri(EX + "asserts");
        RdfTerm.BlankNode sharedBnode = new RdfTerm.BlankNode("shared_bnode_42");

        RdfTerm.TripleTerm embedded = new RdfTerm.TripleTerm(
                new RdfTerm.Iri(EX + "doc-1"),
                new RdfTerm.Iri(EX + "mentions"),
                RdfTerm.Literal.dirLang("علوم", "ar", RdfTerm.BaseDirection.RTL));

        var triples = new ArrayList<RdfTriple>();
        triples.add(new RdfTriple(s, pText, RdfTerm.Literal.string("plain utf-8 text")));
        triples.add(new RdfTriple(s, pLang, RdfTerm.Literal.lang("colour", "en-gb")));
        triples.add(new RdfTriple(s, pDirRtl, RdfTerm.Literal.dirLang("مرحبا", "ar", RdfTerm.BaseDirection.RTL)));
        triples.add(new RdfTriple(s, pDirLtr, RdfTerm.Literal.dirLang("hello", "en", RdfTerm.BaseDirection.LTR)));
        triples.add(new RdfTriple(s, pDate, RdfTerm.Literal.typed("2026-12-08", "http://www.w3.org/2001/XMLSchema#date")));
        triples.add(new RdfTriple(s, pInt, RdfTerm.Literal.ofInteger(-9876543210L)));
        triples.add(new RdfTriple(s, pDouble, RdfTerm.Literal.ofDouble(3.141592653589793d)));
        triples.add(new RdfTriple(s, pDec, RdfTerm.Literal.ofDecimal(1234500L, 4)));
        triples.add(new RdfTriple(s, pReified, embedded));
        // Add enough triples referencing sharedBnode so small batch sizes split it across multiple frames.
        for (int i = 0; i < 12; i++) {
            triples.add(new RdfTriple(
                    sharedBnode,
                    new RdfTerm.Iri(EX + "slot-" + i),
                    RdfTerm.Literal.ofInteger(i)));
        }

        provider().writeGraph(GraphWriteCommand.replaceNamedGraph(graphIri, triples), Cancellation.NONE);
        GraphReadResult read = provider().readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(graphIri), true),
                Cancellation.NONE);

        assertThat(read.exists()).isTrue();
        assertThat(read.triples()).hasSize(triples.size());
        assertThat(read.triples()).contains(
                new RdfTriple(s, pText, RdfTerm.Literal.string("plain utf-8 text")),
                new RdfTriple(s, pLang, RdfTerm.Literal.lang("colour", "en-gb")),
                new RdfTriple(s, pDirRtl, RdfTerm.Literal.dirLang("مرحبا", "ar", RdfTerm.BaseDirection.RTL)),
                new RdfTriple(s, pDirLtr, RdfTerm.Literal.dirLang("hello", "en", RdfTerm.BaseDirection.LTR)),
                new RdfTriple(s, pDate, RdfTerm.Literal.typed("2026-12-08", "http://www.w3.org/2001/XMLSchema#date")),
                new RdfTriple(s, pReified, embedded));

        // All 12 blank-node triples must resolve to one shared blank-node subject identity, not 12 distinct nodes.
        long distinctBlankSubjects = read.triples().stream()
                .map(RdfTriple::subject)
                .filter(term -> term instanceof RdfTerm.BlankNode)
                .distinct()
                .count();
        assertThat(distinctBlankSubjects).isEqualTo(1L);
    }

    @Test
    void defaultVersusNamedAndEmptyVersusAbsentGraphsAreDistinguishable() {
        String absentIri = EX + "never-created";
        String emptyIri = EX + "explicitly-empty";
        String populatedIri = EX + "populated";

        GraphReadResult absentProbe = provider().readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(absentIri), false),
                Cancellation.NONE);
        assertThat(absentProbe.exists()).isFalse();
        assertThat(absentProbe.triples()).isEmpty();

        assertThatThrownBy(() -> provider().readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(absentIri), true),
                        Cancellation.NONE))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(err -> assertThat(((GraphProviderException) err).code()).isEqualTo(Status.Code.NOT_FOUND));

        // GSP PUT with zero triples creates an empty named graph distinguishable from an absent graph.
        provider().writeGraph(GraphWriteCommand.replaceNamedGraph(emptyIri, List.of()), Cancellation.NONE);
        GraphReadResult emptyProbe = provider().readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(emptyIri), true),
                Cancellation.NONE);
        assertThat(emptyProbe.exists()).isTrue();
        assertThat(emptyProbe.triples()).isEmpty();

        // Default graph vs named graph separation.
        RdfTriple defaultTriple = new RdfTriple(
                new RdfTerm.Iri(EX + "def-s"),
                new RdfTerm.Iri(EX + "def-p"),
                RdfTerm.Literal.string("in-default"));
        RdfTriple namedTriple = new RdfTriple(
                new RdfTerm.Iri(EX + "named-s"),
                new RdfTerm.Iri(EX + "named-p"),
                RdfTerm.Literal.string("in-named"));
        provider().writeGraph(
                new GraphWriteCommand(
                        GraphTargetSpec.defaultGraph(),
                        false,
                        GraphWriteDisposition.REPLACE,
                        List.of(defaultTriple),
                        List.of()),
                Cancellation.NONE);
        provider().writeGraph(
                GraphWriteCommand.replaceNamedGraph(populatedIri, List.of(namedTriple)),
                Cancellation.NONE);

        GraphReadResult defaultRead = provider().readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.defaultGraph(), true),
                Cancellation.NONE);
        assertThat(defaultRead.triples()).containsExactly(defaultTriple);

        GraphReadResult namedRead = provider().readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(populatedIri), true),
                Cancellation.NONE);
        assertThat(namedRead.triples()).containsExactly(namedTriple);

        // GSP DELETE (CLEAR) removes the named graph so it reports absent again.
        provider().writeGraph(
                GraphWriteCommand.clearGraph(GraphTargetSpec.namedGraph(emptyIri)),
                Cancellation.NONE);
        assertThat(provider().readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(emptyIri), false),
                        Cancellation.NONE)
                .exists()).isFalse();
    }

    @Test
    void selectAskConstructAndDescribePreserveExactResultFormsIncludingEmptyHeaderAndAskFalse() {
        String graphIri = EX + "query-forms";
        RdfTriple t1 = new RdfTriple(
                new RdfTerm.Iri(EX + "item-1"),
                new RdfTerm.Iri(EX + "label"),
                RdfTerm.Literal.string("Alpha"));
        RdfTriple t2 = new RdfTriple(
                new RdfTerm.Iri(EX + "item-2"),
                new RdfTerm.Iri(EX + "label"),
                RdfTerm.Literal.string("Beta"));
        provider().writeGraph(GraphWriteCommand.replaceNamedGraph(graphIri, List.of(t1, t2)), Cancellation.NONE);

        SparqlDatasetRestriction dataset = SparqlDatasetRestriction.scoped(Set.of(graphIri), Set.of(graphIri));

        SparqlQueryResult populatedSelect = provider().query(
                SparqlQueryCall.of(
                        "SELECT ?s ?lbl WHERE { ?s <" + EX + "label> ?lbl } ORDER BY ?lbl",
                        dataset),
                Cancellation.NONE);
        assertThat(populatedSelect).isInstanceOf(SparqlQueryResult.Select.class);
        var select = (SparqlQueryResult.Select) populatedSelect;
        assertThat(select.variables()).containsExactly("s", "lbl");
        assertThat(select.rows()).hasSize(2);
        assertThat(select.rows().get(0).get("lbl")).isEqualTo(RdfTerm.Literal.string("Alpha"));

        // Empty SELECT must preserve variable header with 0 rows.
        var emptySelect = (SparqlQueryResult.Select) provider().query(
                SparqlQueryCall.of(
                        "SELECT ?missingVar ?otherVar WHERE { <" + EX + "none> <" + EX + "label> ?missingVar }",
                        dataset),
                Cancellation.NONE);
        assertThat(emptySelect.variables()).containsExactly("missingVar", "otherVar");
        assertThat(emptySelect.rows()).isEmpty();

        // ASK true vs ASK false (false is a result, never an error or empty stream).
        var askTrue = (SparqlQueryResult.Ask) provider().query(
                SparqlQueryCall.of("ASK { <" + EX + "item-1> <" + EX + "label> \"Alpha\" }", dataset),
                Cancellation.NONE);
        assertThat(askTrue.answer()).isTrue();

        var askFalse = (SparqlQueryResult.Ask) provider().query(
                SparqlQueryCall.of("ASK { <" + EX + "item-1> <" + EX + "label> \"NonExistent\" }", dataset),
                Cancellation.NONE);
        assertThat(askFalse.answer()).isFalse();

        // CONSTRUCT and DESCRIBE return RDF triples.
        var constructed = (SparqlQueryResult.Construct) provider().query(
                SparqlQueryCall.of(
                        "CONSTRUCT { ?s <" + EX + "derivedLabel> ?lbl } WHERE { ?s <" + EX + "label> ?lbl }",
                        dataset),
                Cancellation.NONE);
        assertThat(constructed.triples()).hasSize(2);

        var described = (SparqlQueryResult.Construct) provider().query(
                SparqlQueryCall.of("DESCRIBE <" + EX + "item-1>", dataset),
                Cancellation.NONE);
        assertThat(described.triples()).contains(t1);
    }

    @Test
    void datasetRestrictionPreventsCrossGraphJoinsAggregatesPropertyPathsServiceAndHonorsRevocation() {
        String graphPublic = EX + "auth-public";
        String graphTenantA = EX + "auth-tenant-a";
        String graphTenantB = EX + "auth-tenant-b";

        // Build a skos:broader chain spanning tenant-a -> tenant-b.
        provider().writeGraph(
                GraphWriteCommand.replaceNamedGraph(
                        graphPublic,
                        List.of(new RdfTriple(
                                new RdfTerm.Iri(EX + "c0"),
                                new RdfTerm.Iri(SKOS_BROADER),
                                new RdfTerm.Iri(EX + "c1")))),
                Cancellation.NONE);
        provider().writeGraph(
                GraphWriteCommand.replaceNamedGraph(
                        graphTenantA,
                        List.of(new RdfTriple(
                                new RdfTerm.Iri(EX + "c1"),
                                new RdfTerm.Iri(SKOS_BROADER),
                                new RdfTerm.Iri(EX + "c2")))),
                Cancellation.NONE);
        provider().writeGraph(
                GraphWriteCommand.replaceNamedGraph(
                        graphTenantB,
                        List.of(new RdfTriple(
                                new RdfTerm.Iri(EX + "c2"),
                                new RdfTerm.Iri(SKOS_BROADER),
                                new RdfTerm.Iri(EX + "c3_secret")))),
                Cancellation.NONE);

        // Dynamic caller ACL store simulating immediate revocation between requests.
        var callerVisibleGraphs = new AtomicReference<>(Set.of(graphPublic, graphTenantA));

        // 1. skos:broader* transitive property path cannot cross into hidden graphTenantB.
        var pathResult = (SparqlQueryResult.Select) provider().query(
                SparqlQueryCall.of(
                        "SELECT ?anc WHERE { <" + EX + "c0> <" + SKOS_BROADER + ">* ?anc }",
                        SparqlDatasetRestriction.scoped(callerVisibleGraphs.get(), callerVisibleGraphs.get())),
                Cancellation.NONE);
        assertThat(pathResult.rows())
                .extracting(row -> ((RdfTerm.Iri) row.get("anc")).iri())
                .containsExactlyInAnyOrder(EX + "c0", EX + "c1", EX + "c2")
                .doesNotContain(EX + "c3_secret");

        // 2. Scoped caller with empty defaultGraphIris never sees union-of-all-named-graphs in default graph.
        var emptyDefaultCount = (SparqlQueryResult.Select) provider().query(
                SparqlQueryCall.of(
                        "SELECT (COUNT(*) AS ?cnt) WHERE { ?s ?p ?o }",
                        SparqlDatasetRestriction.scoped(Set.of(), callerVisibleGraphs.get())),
                Cancellation.NONE);
        assertThat(((RdfTerm.Literal) emptyDefaultCount.rows().get(0).get("cnt")).lexicalForm())
                .isEqualTo("0");

        // 3. GRAPH ?g enumeration and aggregates only see authorized named graphs.
        var namedEnumeration = (SparqlQueryResult.Select) provider().query(
                SparqlQueryCall.of(
                        "SELECT ?g ?o WHERE { GRAPH ?g { ?s ?p ?o } }",
                        SparqlDatasetRestriction.scoped(Set.of(), callerVisibleGraphs.get())),
                Cancellation.NONE);
        assertThat(namedEnumeration.rows())
                .extracting(row -> ((RdfTerm.Iri) row.get("g")).iri())
                .containsExactlyInAnyOrder(graphPublic, graphTenantA)
                .doesNotContain(graphTenantB);

        // 4. Query naming an unauthorized graph in FROM, FROM NAMED, or GRAPH <iri> fails with PERMISSION_DENIED.
        for (String forbiddenQuery : List.of(
                "SELECT * FROM <" + graphTenantB + "> WHERE { ?s ?p ?o }",
                "SELECT * FROM NAMED <" + graphTenantB + "> WHERE { GRAPH ?g { ?s ?p ?o } }",
                "SELECT * WHERE { GRAPH <" + graphTenantB + "> { ?s ?p ?o } }")) {
            assertThatThrownBy(() -> provider().query(
                            SparqlQueryCall.of(
                                    forbiddenQuery,
                                    SparqlDatasetRestriction.scoped(
                                            callerVisibleGraphs.get(), callerVisibleGraphs.get())),
                            Cancellation.NONE))
                    .isInstanceOf(GraphProviderException.class)
                    .satisfies(err -> assertThat(((GraphProviderException) err).code())
                            .isEqualTo(Status.Code.PERMISSION_DENIED));
        }

        // 5. Federated SERVICE query is refused with PERMISSION_DENIED.
        assertThatThrownBy(() -> provider().query(
                        SparqlQueryCall.of(
                                "SELECT * WHERE { SERVICE <https://federated.example/sparql> { ?s ?p ?o } }",
                                SparqlDatasetRestriction.scoped(
                                        callerVisibleGraphs.get(), callerVisibleGraphs.get())),
                        Cancellation.NONE))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(err -> assertThat(((GraphProviderException) err).code())
                        .isEqualTo(Status.Code.PERMISSION_DENIED));

        // 6. Immediate ACL revocation applies on the very next request.
        callerVisibleGraphs.set(Set.of(graphPublic));
        var afterRevocation = (SparqlQueryResult.Select) provider().query(
                SparqlQueryCall.of(
                        "SELECT ?anc WHERE { <" + EX + "c0> <" + SKOS_BROADER + ">* ?anc }",
                        SparqlDatasetRestriction.scoped(callerVisibleGraphs.get(), callerVisibleGraphs.get())),
                Cancellation.NONE);
        assertThat(afterRevocation.rows())
                .extracting(row -> ((RdfTerm.Iri) row.get("anc")).iri())
                .containsExactlyInAnyOrder(EX + "c0", EX + "c1")
                .doesNotContain(EX + "c2", EX + "c3_secret");
    }

    @Test
    void sortConditionsAggregatesAndUpdatesCannotCarryFederationOrAHiddenGraph() {
        var scope = SparqlDatasetRestriction.scoped(Set.of(), Set.of(EX + "visible"));
        for (String pattern : List.of(
                "SERVICE <https://federated.example/sparql> { ?a ?b ?c }", "GRAPH <" + EX + "hidden> { ?a ?b ?c }")) {
            for (String query : List.of(
                    "SELECT * WHERE { ?s ?p ?o } ORDER BY (EXISTS { " + pattern + " })",
                    "SELECT (SUM(IF(EXISTS { " + pattern + " }, 1, 0)) AS ?n) WHERE { ?s ?p ?o }")) {
                assertThatThrownBy(() -> provider().query(SparqlQueryCall.of(query, scope), Cancellation.NONE))
                        .as(query)
                        .isInstanceOfSatisfying(GraphProviderException.class,
                                error -> assertThat(error.code()).isEqualTo(Status.Code.PERMISSION_DENIED));
            }
        }
        var update = SparqlUpdateCall.of("INSERT { ?a ?b ?c } WHERE { SERVICE <https://federated.example/sparql>"
                + " { ?a ?b ?c } }");
        assertThatThrownBy(() -> provider().update(update, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        error -> assertThat(error.code()).isEqualTo(Status.Code.PERMISSION_DENIED));
        assertThatThrownBy(() -> provider().inWriteTransaction(
                session -> session.update(update, Cancellation.NONE), Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        error -> assertThat(error.code()).isEqualTo(Status.Code.PERMISSION_DENIED));
    }

    @Test
    void requestBudgetsCountUtf8BytesInQueriesUpdatesAndGraphWrites() throws Exception {
        var caps = provider().capabilities().toBuilder().setMaxRequestBytes(256).build();
        try (GraphProvider bounded = providerWithCapabilities(caps)) {
            String value = "界".repeat(100);
            var query = SparqlQueryCall.of("ASK { FILTER (STRLEN('" + value + "') > 0) }",
                    SparqlDatasetRestriction.scoped(Set.of(), Set.of()));
            var update = SparqlUpdateCall.of("INSERT DATA { <urn:s> <urn:p> '" + value + "' }");
            assertThatThrownBy(() -> bounded.query(query, Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
            assertThatThrownBy(() -> bounded.update(update, Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
            assertThatThrownBy(() -> bounded.inWriteTransaction(
                    session -> session.update(update, Cancellation.NONE), Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
            var triple = new RdfTriple(new RdfTerm.Iri("urn:s"), new RdfTerm.Iri("urn:p"),
                    RdfTerm.Literal.string(value));
            assertThatThrownBy(() -> bounded.writeGraph(
                    GraphWriteCommand.replaceNamedGraph("urn:graph", List.of(triple)), Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
        }
    }

    @Test
    void malformedRequestsCancellationCapabilitiesAndResourceBudgetsFailClosed() throws Exception {
        SparqlDatasetRestriction dataset = SparqlDatasetRestriction.scoped(Set.of(), Set.of());

        // Malformed SPARQL fails with INVALID_ARGUMENT.
        assertThatThrownBy(() -> provider().query(
                        SparqlQueryCall.of("SELECT ?x WHERE { BROKEN SPARQL", dataset),
                        Cancellation.NONE))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(err -> assertThat(((GraphProviderException) err).code())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));

        if (provider().capabilities().getCapabilitiesList()
                .contains(GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE)) {
            assertThatThrownBy(() -> provider().update(
                            SparqlUpdateCall.of("INSERT BROKEN UPDATE"), Cancellation.NONE))
                    .isInstanceOf(GraphProviderException.class)
                    .satisfies(err -> assertThat(((GraphProviderException) err).code())
                            .isEqualTo(Status.Code.INVALID_ARGUMENT));
        }

        // Pre-cancelled token aborts before mutating state.
        String cancelledGraph = EX + "cancelled-graph";
        assertThatThrownBy(() -> provider().writeGraph(
                        GraphWriteCommand.replaceNamedGraph(
                                cancelledGraph,
                                List.of(new RdfTriple(
                                        new RdfTerm.Iri(EX + "s"),
                                        new RdfTerm.Iri(EX + "p"),
                                        RdfTerm.Literal.string("v")))),
                        () -> true))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(err -> assertThat(((GraphProviderException) err).code())
                        .isEqualTo(Status.Code.CANCELLED));
        assertThat(provider().readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(cancelledGraph), false),
                        Cancellation.NONE)
                .exists()).isFalse();

        // Constrained provider: RDF 1.1 only, no SPARQL Update, and tight byte limits.
        GraphProviderCapabilities constrainedCaps = GraphProviderCapabilities.newBuilder()
                .setProviderName("constrained-provider")
                .setProviderVersion("6.3.0")
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_READ)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY)
                .setRdfVersion(RdfVersion.RDF_VERSION_1_1)
                .setSparqlVersion(ai.protomolt.proto.graph.v1.SparqlVersion.SPARQL_VERSION_1_1)
                .setMaxRequestBytes(256)
                .setMaxResponseBytes(256)
                .setMaxRowsPerBatch(4)
                .build();

        try (GraphProvider constrained = providerWithCapabilities(constrainedCaps)) {
            // Undeclared SPARQL_UPDATE -> UNIMPLEMENTED naming capability.
            assertThatThrownBy(() -> constrained.update(
                            SparqlUpdateCall.of("CLEAR DEFAULT"), Cancellation.NONE))
                    .isInstanceOf(GraphProviderException.class)
                    .satisfies(err -> assertThat(((GraphProviderException) err).code())
                            .isEqualTo(Status.Code.UNIMPLEMENTED))
                    .hasMessageContaining("GRAPH_CAPABILITY_SPARQL_UPDATE");

            // RDF 1.2 directional literal on RDF 1.1 provider -> FAILED_PRECONDITION.
            assertThatThrownBy(() -> constrained.writeGraph(
                            GraphWriteCommand.replaceNamedGraph(
                                    EX + "rdf11-check",
                                    List.of(new RdfTriple(
                                            new RdfTerm.Iri(EX + "s"),
                                            new RdfTerm.Iri(EX + "p"),
                                            RdfTerm.Literal.dirLang("مرحبا", "ar", RdfTerm.BaseDirection.RTL)))),
                            Cancellation.NONE))
                    .isInstanceOf(GraphProviderException.class)
                    .satisfies(err -> assertThat(((GraphProviderException) err).code())
                            .isEqualTo(Status.Code.FAILED_PRECONDITION));

            // Request exceeding max_request_bytes -> RESOURCE_EXHAUSTED.
            assertThatThrownBy(() -> constrained.writeGraph(
                            GraphWriteCommand.replaceNamedGraph(
                                    EX + "oversized-write",
                                    List.of(new RdfTriple(
                                            new RdfTerm.Iri(EX + "s"),
                                            new RdfTerm.Iri(EX + "p"),
                                            RdfTerm.Literal.string("x".repeat(600))))),
                            Cancellation.NONE))
                    .isInstanceOf(GraphProviderException.class)
                    .satisfies(err -> assertThat(((GraphProviderException) err).code())
                            .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
        }
    }

    @Test
    void publicationAndPurgeCannotWriteOrClearAnotherGuardsViews() {
        var doc = new DocumentCoordinate("acct", "graph", "source", "a");
        String guard = "urn:doc:a";
        String own = guard + ":links";
        String foreign = "urn:doc:b:links";
        var checkpoint = new EventCheckpoint("bad-target", "events", 0, 1L);
        var triple = new RdfTriple(new RdfTerm.Iri("urn:doc:b"), new RdfTerm.Iri("urn:title"),
                RdfTerm.Literal.string("protected"));
        provider().writeGraph(GraphWriteCommand.replaceNamedGraph(foreign, List.of(triple)), Cancellation.NONE);
        var ownView = new ViewSnapshot("links", own, guard, Set.of(), List.of());
        var wrongView = new ViewSnapshot("links", foreign, guard, Set.of(), List.of());
        var spec = new RevisionSpec(1, "publish", "map", false, List.of(own));
        var deletion = new RevisionSpec(1, "delete", "map", true, List.of(foreign));

        for (var invalid : List.of(
                new PublicationIntent(doc, guard, spec, List.of(wrongView), checkpoint),
                new PublicationIntent(doc, guard, spec, List.of(ownView, ownView), checkpoint),
                new PublicationIntent(doc, guard, deletion, List.of(), checkpoint))) {
            assertThatThrownBy(() -> provider().publishRevision(invalid, Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.INVALID_ARGUMENT));
        }
        var purge = new PurgeFenceIntent(doc, guard, "purge", List.of(foreign), checkpoint);
        assertThatThrownBy(() -> provider().fencePurge(purge, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        error -> assertThat(error.code()).isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertThat(provider().isPurgeFenced(guard)).isFalse();
        assertThat(provider().isEventProcessed("bad-target")).isFalse();
        assertThat(provider().partitionCheckpoint("events", 0)).isEmpty();
        var selection = new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(foreign), true);
        assertThat(provider().readGraph(selection, Cancellation.NONE).triples()).containsExactly(triple);
    }

    @Test
    void scanOffsetSurvivesRestartAndCannotRegressALiveCheckpoint() throws Exception {
        GraphProvider target = provider();
        target.advancePartitionCheckpoint("scan", 1, 12L, Cancellation.NONE);
        target.recordCheckpoint(new EventCheckpoint("delivery", "scan", 1, 15L), Cancellation.NONE);
        target.advancePartitionCheckpoint("scan", 1, 14L, Cancellation.NONE);
        target.advancePartitionCheckpoint("scan", 2, 9L, Cancellation.NONE);
        target.advancePartitionCheckpoint("scan", 2, 11L, Cancellation.NONE);
        GraphProvider reopened = reopenProvider();
        assertThat(reopened.partitionCheckpoint("scan", 1)).isEqualTo(OptionalLong.of(15L));
        assertThat(reopened.partitionCheckpoint("scan", 2)).isEqualTo(OptionalLong.of(11L));
        assertThat(reopened.isEventProcessed("delivery")).isTrue();
    }

    @Test
    void repositoryPublicationEnforcesGuardsReplayConflictTombstonePurgeFenceAndRestartDurability()
            throws Exception {
        DocumentCoordinate doc = new DocumentCoordinate("acct-1", "repo-g", "ds-1", "doc-alpha");
        String guardIri = "urn:protomolt:graph:v1:document:doc-alpha:graph";
        String linksIri = guardIri + ":links";
        String conceptsIri = guardIri + ":concepts";
        String schemeIri = guardIri + ":scheme";
        List<String> allViews = List.of(linksIri, schemeIri, conceptsIri);
        String rootRev2 = "urn:protomolt:graph:v1:document:doc-alpha:revision:2";

        ViewSnapshot linksRev2 = new ViewSnapshot(
                "links",
                linksIri,
                rootRev2,
                Set.of("references->https://example.org/cites"),
                List.of(new RdfTriple(
                        new RdfTerm.Iri(rootRev2),
                        new RdfTerm.Iri("https://example.org/cites"),
                        new RdfTerm.Iri(EX + "target-1"))));
        ViewSnapshot conceptsRev2 = new ViewSnapshot(
                "concepts",
                conceptsIri,
                rootRev2,
                Set.of("references->https://example.org/cites"),
                List.of(new RdfTriple(
                        new RdfTerm.Iri(rootRev2),
                        new RdfTerm.Iri("http://purl.org/dc/terms/subject"),
                        new RdfTerm.Iri(EX + "concept-ml"))));

        // 1. Publish links view at revision 2 with event/partition checkpoint.
        GraphPublicationReceipt r1 = provider().publishRevision(
                new PublicationIntent(
                        doc,
                        guardIri,
                        new RevisionSpec(2L, "op-rev-2", "map-v1", false, allViews),
                        List.of(linksRev2),
                        new EventCheckpoint("evt-2a", "doc-events", 0, 11L)),
                Cancellation.NONE);
        assertThat(r1.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLACED);
        assertThat(provider().isEventProcessed("evt-2a")).isTrue();
        assertThat(provider().partitionCheckpoint("doc-events", 0)).isEqualTo(OptionalLong.of(11L));

        // 2. Exact isomorphic replay at revision 2 -> REPLAYED.
        GraphPublicationReceipt replay = provider().publishRevision(
                new PublicationIntent(
                        doc,
                        guardIri,
                        new RevisionSpec(2L, "op-rev-2", "map-v1", false, allViews),
                        List.of(linksRev2),
                        null),
                Cancellation.NONE);
        assertThat(replay.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLAYED);

        // 3. Sibling concepts view at revision 2 coexists when relation pairings match.
        GraphPublicationReceipt sibling = provider().publishRevision(
                new PublicationIntent(
                        doc,
                        guardIri,
                        new RevisionSpec(2L, "op-rev-2-concepts", "map-v1", false, allViews),
                        List.of(conceptsRev2),
                        null),
                Cancellation.NONE);
        assertThat(sibling.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLACED);
        assertThat(sibling.getViewGraphIrisList()).containsExactlyInAnyOrder(linksIri, conceptsIri);

        // 4. Stale revision 1 and conflicting same-revision payload fail with FAILED_PRECONDITION.
        String rootRev1 = "urn:protomolt:graph:v1:document:doc-alpha:revision:1";
        ViewSnapshot staleView = new ViewSnapshot(
                "links", linksIri, rootRev1, Set.of("references->https://example.org/cites"), List.of());
        assertThatThrownBy(() -> provider().publishRevision(
                        new PublicationIntent(
                                doc,
                                guardIri,
                                new RevisionSpec(1L, "op-rev-1", "map-v1", false, allViews),
                                List.of(staleView),
                                null),
                        Cancellation.NONE))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(err -> assertThat(((GraphProviderException) err).code())
                        .isEqualTo(Status.Code.FAILED_PRECONDITION));

        ViewSnapshot conflictingLinksRev2 = new ViewSnapshot(
                "links",
                linksIri,
                rootRev2,
                Set.of("references->https://example.org/cites"),
                List.of(new RdfTriple(
                        new RdfTerm.Iri(rootRev2),
                        new RdfTerm.Iri("https://example.org/cites"),
                        new RdfTerm.Iri(EX + "different-target"))));
        assertThatThrownBy(() -> provider().publishRevision(
                        new PublicationIntent(
                                doc,
                                guardIri,
                                new RevisionSpec(2L, "op-conflict", "map-v1", false, allViews),
                                List.of(conflictingLinksRev2),
                                null),
                        Cancellation.NONE))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(err -> assertThat(((GraphProviderException) err).code())
                        .isEqualTo(Status.Code.FAILED_PRECONDITION));

        // 5. Tombstone at revision 3 deletes all views and preserves revision guard.
        GraphPublicationReceipt deleted = provider().publishRevision(
                new PublicationIntent(
                        doc,
                        guardIri,
                        new RevisionSpec(3L, "op-del-3", "map-v1", true, allViews),
                        List.of(),
                        new EventCheckpoint("evt-3", "doc-events", 0, 12L)),
                Cancellation.NONE);
        assertThat(deleted.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_DELETED);
        assertThat(provider().readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(linksIri), false),
                        Cancellation.NONE)
                .exists()).isFalse();

        // 6. Revision-zero purge fence permanently blocks any historical or delayed re-projection.
        GraphPublicationReceipt fenced = provider().fencePurge(
                new PurgeFenceIntent(
                        doc,
                        guardIri,
                        "purge-77",
                        allViews,
                        new EventCheckpoint("evt-purge-77", "doc-events", 0, 15L)),
                Cancellation.NONE);
        assertThat(fenced.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_PURGE_FENCED);
        assertThat(provider().isPurgeFenced(guardIri)).isTrue();

        // Reopen durable provider and verify checkpoints, purge fence, and refusal to resurrect.
        GraphProvider reopened = reopenProvider();
        assertThat(reopened.isEventProcessed("evt-2a")).isTrue();
        assertThat(reopened.isEventProcessed("evt-purge-77")).isTrue();
        assertThat(reopened.partitionCheckpoint("doc-events", 0)).isEqualTo(OptionalLong.of(15L));
        assertThat(reopened.isPurgeFenced(guardIri)).isTrue();

        String rootRev4 = "urn:protomolt:graph:v1:document:doc-alpha:revision:4";
        ViewSnapshot delayedAfterPurge = new ViewSnapshot(
                "links",
                linksIri,
                rootRev4,
                Set.of("references->https://example.org/cites"),
                List.of(new RdfTriple(
                        new RdfTerm.Iri(rootRev4),
                        new RdfTerm.Iri("https://example.org/cites"),
                        new RdfTerm.Iri(EX + "zombie"))));
        GraphPublicationReceipt skipped = reopened.publishRevision(
                new PublicationIntent(
                        doc,
                        guardIri,
                        new RevisionSpec(4L, "op-rev-4", "map-v1", false, allViews),
                        List.of(delayedAfterPurge),
                        new EventCheckpoint("evt-4", "doc-events", 0, 16L)),
                Cancellation.NONE);
        assertThat(skipped.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_SKIPPED_FENCED);
        assertThat(reopened.readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(linksIri), false),
                        Cancellation.NONE)
                .exists()).isFalse();
        assertThat(reopened.partitionCheckpoint("doc-events", 0)).isEqualTo(OptionalLong.of(16L));
    }
}
