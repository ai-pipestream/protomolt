package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import com.sun.net.httpserver.HttpServer;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * What a SPARQL update or query can reach besides the dataset. {@code LOAD} needs its own
 * capability on every way into the provider, and no other form opens a URL or a file.
 */
class SparqlExternalReadTest {
    private static final RdfTerm FROM_URL = RdfTerm.Literal.string("from the URL");
    private static final RdfTerm FROM_FILE = RdfTerm.Literal.string("from the disk");

    /** The ways an update reaches the provider. */
    enum Route {
        LOCAL(false, false), LOCAL_TRANSACTION(false, true), GRPC(true, false), GRPC_TRANSACTION(true, true);

        private final boolean remote;
        private final boolean transaction;

        Route(boolean remote, boolean transaction) {
            this.remote = remote;
            this.transaction = transaction;
        }
    }

    @TempDir
    Path directory;

    private final AtomicInteger requests = new AtomicInteger();
    private HttpServer web;
    private JenaGraphProvider backing;
    private JenaGrpcDatasetService service;
    private Server server;
    private ManagedChannel channel;

    @BeforeEach
    void publishTheSameTripleOnTheWebAndOnTheDisk() throws Exception {
        web = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        web.createContext("/", exchange -> {
            requests.incrementAndGet();
            byte[] body = "<urn:s> <urn:p> \"from the URL\" .".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/turtle");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        web.start();
        Files.writeString(directory.resolve("data.ttl"), "<urn:s> <urn:p> \"from the disk\" .");
    }

    @AfterEach
    void stop() throws Exception {
        web.stop(0);
        if (channel != null) {
            channel.shutdownNow();
        }
        if (server != null) {
            server.shutdownNow();
            server.awaitTermination(5, TimeUnit.SECONDS);
        }
        if (service != null) {
            service.close();
        }
        if (backing != null) {
            backing.close();
        }
    }

    static Stream<Arguments> everyLoadOnEveryRoute() {
        var cases = new ArrayList<Arguments>();
        for (Route route : Route.values()) {
            for (String load : List.of(
                    "LOAD <%s>",
                    "LOAD SILENT <%s>",
                    "LOAD <%s> INTO GRAPH <urn:g>",
                    "LOAD SILENT <%s> INTO GRAPH <urn:g>",
                    "INSERT DATA { <urn:s> <urn:p> 1 } ; LOAD <%s>")) {
                for (String scheme : List.of("https:", "http:", "file:")) {
                    cases.add(Arguments.of(route, load, scheme));
                }
            }
        }
        return cases.stream();
    }

    @ParameterizedTest
    @MethodSource("everyLoadOnEveryRoute")
    void aLoadIsRefusedBeforeItReadsOrWritesAnything(Route route, String load, String scheme) throws Exception {
        start(capabilities());
        requireDenied(route, SparqlUpdateCall.of(load.replace("%s", source(scheme))));
        assertThat(requests).hasValue(0);
        assertThat(everyQuad()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void aRelativeLoadIsRefusedWhereverItsBaseComesFrom(Route route) throws Exception {
        start(capabilities());
        String base = directory.toUri().toString();
        requireDenied(route, new SparqlUpdateCall("LOAD <data.ttl>", base, List.of(), List.of()));
        requireDenied(route, SparqlUpdateCall.of("BASE <" + base + "> LOAD <data.ttl>"));
        assertThat(everyQuad()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void theFederationCapabilityDoesNotAllowALoad(Route route) throws Exception {
        start(with(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION));
        requireDenied(route, SparqlUpdateCall.of("LOAD <" + source("file:") + ">"));
        assertThat(everyQuad()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void theLoadCapabilityAllowsALoadAndNothingElse(Route route) throws Exception {
        start(with(GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD));
        update(route, SparqlUpdateCall.of("LOAD <" + source("http:") + "> INTO GRAPH <urn:web>"));
        update(route, SparqlUpdateCall.of("LOAD <" + source("file:") + "> INTO GRAPH <urn:disk>"));
        assertThat(requests).hasValue(1);
        assertThat(everyQuad()).extracting(RdfQuad::object).containsExactlyInAnyOrder(FROM_URL, FROM_FILE);
        requireDenied(route, SparqlUpdateCall.of(
                "INSERT { <urn:s> ?p ?o } WHERE { SERVICE <" + source("http:") + "> { ?s ?p ?o } }"));
        assertThat(requests).hasValue(1);
    }

    @ParameterizedTest
    @EnumSource
    void aGraphNamedAfterAUrlOrAFileIsNeverFetched(Route route) throws Exception {
        start(capabilities());
        for (String scheme : List.of("http:", "file:")) {
            String iri = source(scheme);
            for (String update : List.of(
                    "COPY SILENT <%s> TO <urn:g>",
                    "MOVE SILENT <%s> TO <urn:g>",
                    "ADD SILENT <%s> TO <urn:g>",
                    "CREATE SILENT GRAPH <%s>",
                    "INSERT { <urn:s> ?p ?o } USING <%s> WHERE { ?s ?p ?o }",
                    "INSERT { <urn:s> ?p ?o } USING NAMED <%s> WHERE { GRAPH ?g { ?s ?p ?o } }",
                    "WITH <%s> INSERT { <urn:s> ?p ?o } WHERE { ?s ?p ?o }",
                    "INSERT { <urn:s> ?p ?o } WHERE { GRAPH <%s> { ?s ?p ?o } }")) {
                update(route, SparqlUpdateCall.of(update.replace("%s", iri)));
                assertThat(everyQuad()).as(update).isEmpty();
            }
            update(route, new SparqlUpdateCall("INSERT { <urn:s> ?p ?o } WHERE { { ?s ?p ?o } UNION"
                    + " { GRAPH ?g { ?s ?p ?o } } }", null, List.of(iri), List.of(iri)));
            assertThat(everyQuad()).as("protocol USING").isEmpty();

            var visible = SparqlDatasetRestriction.scoped(Set.of(iri), Set.of(iri));
            for (String query : List.of(
                    "SELECT ?o FROM <%s> { ?s ?p ?o }",
                    "SELECT ?o FROM NAMED <%s> { GRAPH ?g { ?s ?p ?o } }",
                    "SELECT ?o { GRAPH <%s> { ?s ?p ?o } }",
                    "SELECT ?o { { ?s ?p ?o } UNION { GRAPH ?g { ?s ?p ?o } } }")) {
                assertThat(select(route, SparqlQueryCall.of(query.replace("%s", iri), visible)).rows())
                        .as(query).isEmpty();
            }
        }
        assertThat(requests).hasValue(0);
    }

    private String source(String scheme) {
        return "file:".equals(scheme)
                ? directory.resolve("data.ttl").toUri().toString()
                : scheme + "//" + web.getAddress().getHostString() + ":" + web.getAddress().getPort() + "/data.ttl";
    }

    private void start(GraphProviderCapabilities capabilities) throws Exception {
        backing = JenaGraphProvider.createInMemory(capabilities);
        Set<String> visible = Set.of(source("http:"), source("file:"));
        service = new JenaGrpcDatasetService(
                backing, caller -> visible, TrustedProjectorHarness.authorizer(), Duration.ofSeconds(30));
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .addService(ServerInterceptors.intercept(service, TrustedProjectorHarness.authenticating()))
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name)
                .intercept(TrustedProjectorHarness.asProjector())
                .build();
    }

    private void requireDenied(Route route, SparqlUpdateCall call) {
        assertThatThrownBy(() -> update(route, call)).isInstanceOfSatisfying(GraphProviderException.class,
                error -> assertThat(error.code()).isEqualTo(Status.Code.PERMISSION_DENIED));
    }

    private void update(Route route, SparqlUpdateCall call) {
        if (route.transaction) {
            client(route).inWriteTransaction(session -> session.update(call, Cancellation.NONE), Cancellation.NONE);
        } else {
            client(route).update(call, Cancellation.NONE);
        }
    }

    private SparqlQueryResult.Select select(Route route, SparqlQueryCall call) {
        return (SparqlQueryResult.Select) (route.transaction
                ? client(route).inWriteTransaction(session -> session.query(call, Cancellation.NONE), Cancellation.NONE)
                : client(route).query(call, Cancellation.NONE));
    }

    /** The remote client declares every capability, so that a refusal can only be the server's. */
    private GraphProvider client(Route route) {
        return route.remote
                ? new GrpcGraphProvider(with(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION,
                        GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD), channel, false, Duration.ofSeconds(30))
                : backing;
    }

    private List<RdfQuad> everyQuad() {
        return backing.readGraph(new GraphReadSelection.EntireDataset(), Cancellation.NONE).quads();
    }

    private static GraphProviderCapabilities capabilities() {
        return JenaGraphProvider.defaultCapabilities("external-read-test");
    }

    private static GraphProviderCapabilities with(GraphCapability... more) {
        return capabilities().toBuilder().addAllCapabilities(List.of(more)).build();
    }
}
