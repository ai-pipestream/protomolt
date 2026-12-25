package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Status;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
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

    @TempDir
    Path directory;

    private final AtomicInteger requests = new AtomicInteger();
    private HttpServer web;
    private SparqlRoutes routes;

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
        if (routes != null) {
            routes.close();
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
        start(SparqlRoutes.capabilities());
        requireDenied(route, SparqlUpdateCall.of(load.replace("%s", source(scheme))));
        assertThat(requests).hasValue(0);
        assertThat(routes.everyQuad()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void aRelativeLoadIsRefusedWhereverItsBaseComesFrom(Route route) throws Exception {
        start(SparqlRoutes.capabilities());
        String base = directory.toUri().toString();
        requireDenied(route, new SparqlUpdateCall("LOAD <data.ttl>", base, List.of(), List.of()));
        requireDenied(route, SparqlUpdateCall.of("BASE <" + base + "> LOAD <data.ttl>"));
        requireDenied(route, SparqlUpdateCall.of("LOAD <FILE:data.ttl>"));
        assertThat(routes.everyQuad()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void theFederationCapabilityDoesNotAllowALoad(Route route) throws Exception {
        start(SparqlRoutes.capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION));
        requireDenied(route, SparqlUpdateCall.of("LOAD <" + source("file:") + ">"));
        assertThat(routes.everyQuad()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void theLoadCapabilityAllowsALoadAndNothingElse(Route route) throws Exception {
        start(SparqlRoutes.capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD));
        routes.update(route, SparqlUpdateCall.of("LOAD <" + source("http:") + "> INTO GRAPH <urn:web>"));
        routes.update(route, SparqlUpdateCall.of("LOAD <" + source("file:") + "> INTO GRAPH <urn:disk>"));
        assertThat(requests).hasValue(1);
        assertThat(routes.everyQuad()).extracting(RdfQuad::object).containsExactlyInAnyOrder(FROM_URL, FROM_FILE);
        requireDenied(route, SparqlUpdateCall.of(
                "INSERT { <urn:s> ?p ?o } WHERE { SERVICE <" + source("http:") + "> { ?s ?p ?o } }"));
        assertThat(requests).hasValue(1);
    }

    /** Jena resolves {@code file:x} against a base, but not {@code FILE:x}, and then opens it as {@code x}. */
    @ParameterizedTest
    @EnumSource
    void aLoadNeverStartsInTheWorkingDirectory(Route route) throws Exception {
        start(SparqlRoutes.capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD));
        Path here = Files.createTempDirectory(Files.createDirectories(Path.of("build")), "load");
        Path file = Files.copy(directory.resolve("data.ttl"), here.resolve("data.ttl"));
        try {
            for (String update : List.of(
                    "LOAD <FILE:%s/data.ttl>",
                    "LOAD SILENT <File:%s/data.ttl> INTO GRAPH <urn:g>",
                    "BASE <FILE:%s/> LOAD <data.ttl>",
                    "LOAD <FILE:->",
                    "LOAD SILENT <c:%s/data.ttl>")) {
                requireRefused(Status.Code.INVALID_ARGUMENT, route,
                        SparqlUpdateCall.of(update.replace("%s", here.toString())));
                assertThat(routes.everyQuad()).as(update).isEmpty();
            }
            routes.update(route, SparqlUpdateCall.of("LOAD <FILE://" + file.toAbsolutePath() + ">"));
            assertThat(routes.everyQuad()).extracting(RdfQuad::object).containsExactly(FROM_FILE);
        } finally {
            Files.delete(file);
            Files.delete(here);
        }
    }

    @ParameterizedTest
    @EnumSource
    void aLoadFromAFileWithABadEscapeIsRefused(Route route) throws Exception {
        start(SparqlRoutes.capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD));
        for (String source : List.of("FILE:x%zz.ttl", "FILE:///x%zz.ttl", "file:///x%zz.ttl", "file:x%")) {
            requireRefused(Status.Code.INVALID_ARGUMENT, route, SparqlUpdateCall.of("LOAD <" + source + ">"));
            requireRefused(Status.Code.INVALID_ARGUMENT, route, SparqlUpdateCall.of("LOAD SILENT <" + source + ">"));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aGraphNamedAfterAUrlOrAFileIsNeverFetched(Route route) throws Exception {
        start(SparqlRoutes.capabilities());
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
                routes.update(route, SparqlUpdateCall.of(update.replace("%s", iri)));
                assertThat(routes.everyQuad()).as(update).isEmpty();
            }
            routes.update(route, new SparqlUpdateCall("INSERT { <urn:s> ?p ?o } WHERE { { ?s ?p ?o } UNION"
                    + " { GRAPH ?g { ?s ?p ?o } } }", null, List.of(iri), List.of(iri)));
            assertThat(routes.everyQuad()).as("protocol USING").isEmpty();

            var visible = SparqlDatasetRestriction.scoped(Set.of(iri), Set.of(iri));
            for (String query : List.of(
                    "SELECT ?o FROM <%s> { ?s ?p ?o }",
                    "SELECT ?o FROM NAMED <%s> { GRAPH ?g { ?s ?p ?o } }",
                    "SELECT ?o { GRAPH <%s> { ?s ?p ?o } }",
                    "SELECT ?o { { ?s ?p ?o } UNION { GRAPH ?g { ?s ?p ?o } } }")) {
                assertThat(routes.select(route, SparqlQueryCall.of(query.replace("%s", iri), visible)).rows())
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
        routes = new SparqlRoutes(capabilities, Set.of(source("http:"), source("file:")));
    }

    private void requireDenied(Route route, SparqlUpdateCall call) {
        requireRefused(Status.Code.PERMISSION_DENIED, route, call);
    }

    private void requireRefused(Status.Code code, Route route, SparqlUpdateCall call) {
        assertThatThrownBy(() -> routes.update(route, call)).isInstanceOfSatisfying(GraphProviderException.class,
                error -> assertThat(error.code()).isEqualTo(code));
    }
}
