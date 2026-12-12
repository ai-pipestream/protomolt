package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.GraphServiceProfileDiscovery;
import ai.protomolt.proto.graph.spi.GraphServiceProfileDiscovery.VerifiedGraphProfile;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.conformance.RepositoryPublicationIdentityContract;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryResponse;
import ai.protomolt.proto.graph.spi.jena.v1.QueryResultForm;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_DataTuple;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the shared {@link RepositoryPublicationIdentityContract} over a live Netty HTTP/2 gRPC
 * {@link JenaGrpcDatasetService} endpoint backed by persistent TDB2 storage and discovered
 * through {@link GraphServiceProfileDiscovery}.
 */
class NettyGrpcGraphProviderConformanceIT extends RepositoryPublicationIdentityContract {

    @TempDir
    Path tempDir;

    private Path tdb2Dir;
    private ServerStack primaryStack;
    private final List<ServerStack> extraStacks = new ArrayList<>();

    private static GraphProviderCapabilities remoteCapabilities() {
        return JenaGraphProvider.defaultCapabilities("apache-jena-grpc").toBuilder()
                .setServiceProfileName("jena-rdf-netty")
                .setMaxRowsPerBatch(4)
                .build();
    }

    @BeforeEach
    void setUp() throws Exception {
        tdb2Dir = Files.createDirectories(tempDir.resolve("netty-tdb2"));
        primaryStack = startStack(tdb2Dir, remoteCapabilities());
    }

    @AfterEach
    void tearDown() {
        if (primaryStack != null) {
            primaryStack.close();
            primaryStack = null;
        }
        for (ServerStack stack : extraStacks) {
            stack.close();
        }
        extraStacks.clear();
    }

    @Override
    protected GraphProvider provider() {
        return primaryStack.clientProvider;
    }

    @Override
    protected GraphProvider reopenProvider() throws Exception {
        primaryStack.close();
        primaryStack = startStack(tdb2Dir, remoteCapabilities());
        return primaryStack.clientProvider;
    }

    @Override
    protected GraphProvider providerWithCapabilities(GraphProviderCapabilities customCapabilities)
            throws Exception {
        Path isolated = Files.createDirectories(
                tempDir.resolve("custom-netty-" + extraStacks.size()));
        GraphProviderCapabilities aligned = customCapabilities.toBuilder()
                .setServiceProfileName("jena-rdf-netty")
                .build();
        ServerStack stack = startStack(isolated, aligned);
        extraStacks.add(stack);
        return stack.clientProvider;
    }

    @Test
    void remoteServiceRejectsForbiddenJsonResultFormAndRollsBackAbortedTransactions() throws Exception {
        // Direct raw stub check: QUERY_RESULT_FORM_JSON is rejected with INVALID_ARGUMENT.
        var rawStub = RdfDatasetServiceGrpc.newBlockingStub(primaryStack.channel);
        assertThatThrownBy(() -> rawStub.executeQuery(ExecuteQueryRequest.newBuilder()
                        .setQuery("SELECT * WHERE { ?s ?p ?o }")
                        .setResultForm(QueryResultForm.QUERY_RESULT_FORM_JSON)
                        .build())
                .next())
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(err -> assertThat(((StatusRuntimeException) err).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));

        // Mid-transaction failure aborts the remote Transaction stream without leaking mutations.
        String rolledBackGraph = "https://example.org/netty/rolled-back";
        assertThatThrownBy(() -> primaryStack.clientProvider.inWriteTransaction(session -> {
                    session.writeGraph(
                            GraphWriteCommand.replaceNamedGraph(
                                    rolledBackGraph,
                                    List.of(new RdfTriple(
                                            new RdfTerm.Iri("https://example.org/s"),
                                            new RdfTerm.Iri("https://example.org/p"),
                                            RdfTerm.Literal.string("uncommitted")))),
                            Cancellation.NONE);
                    throw GraphProviderException.failedPrecondition("simulated guard conflict");
                }, Cancellation.NONE))
                .isInstanceOf(GraphProviderException.class);

        assertThat(primaryStack.clientProvider.readGraph(
                        new GraphReadSelection.TargetGraph(
                                GraphTargetSpec.namedGraph(rolledBackGraph), false),
                        Cancellation.NONE)
                .exists()).isFalse();

        // The Jena provider offers no patch feed, so the client refuses it before any call.
        assertThat(primaryStack.clientProvider.capabilities().getCapabilitiesList())
                .doesNotContain(GraphCapability.GRAPH_CAPABILITY_PATCH_FEED);
        assertThatThrownBy(() -> primaryStack.clientProvider.applyPatch(
                        List.of(new RdfPatchOperation.AddQuad(new RdfQuad(
                                new RdfTerm.Iri("https://example.org/netty/live-patch"),
                                new RdfTerm.Iri("https://example.org/netty/s"),
                                new RdfTerm.Iri("https://example.org/netty/p"),
                                RdfTerm.Literal.string("v")))),
                        Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        e -> assertThat(e.code()).isEqualTo(Status.Code.UNIMPLEMENTED));
    }

    @Test
    void rawGrpcFailClosedDefaultHidesPrivateGraphsAndRejectsExplicitUnauthorizedGraphs() throws Exception {
        Path dir = Files.createDirectories(tempDir.resolve("fail-closed-tdb2"));
        String privateGraph = "https://example.org/private/secret";
        try (JenaGraphProvider backing = JenaGraphProvider.openTdb2(dir, remoteCapabilities());
                JenaGrpcDatasetService service = new JenaGrpcDatasetService(backing)) {
            backing.writeGraph(
                    GraphWriteCommand.replaceNamedGraph(
                            privateGraph,
                            List.of(new RdfTriple(
                                    new RdfTerm.Iri("https://example.org/s"),
                                    new RdfTerm.Iri("https://example.org/p"),
                                    RdfTerm.Literal.string("top-secret")))),
                    Cancellation.NONE);

            Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .addService(service)
                    .build()
                    .start();
            ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
                    .usePlaintext()
                    .build();
            try {
                var rawStub = RdfDatasetServiceGrpc.newBlockingStub(channel);

                // Omitted graph lists cannot see private fixture graph in default or named graph.
                assertThat(rawAsk(rawStub, "ASK { ?s ?p ?o }", List.of(), List.of())).isFalse();
                assertThat(rawAsk(rawStub, "ASK { GRAPH ?g { ?s ?p ?o } }", List.of(), List.of())).isFalse();

                // Explicitly naming an unauthorized graph URI fails with PERMISSION_DENIED.
                assertThatThrownBy(() -> rawAsk(
                                rawStub, "ASK { ?s ?p ?o }", List.of(privateGraph), List.of()))
                        .isInstanceOfSatisfying(StatusRuntimeException.class,
                                err -> assertThat(err.getStatus().getCode())
                                        .isEqualTo(Status.Code.PERMISSION_DENIED));
                assertThatThrownBy(() -> rawAsk(
                                rawStub, "ASK { GRAPH ?g { ?s ?p ?o } }", List.of(), List.of(privateGraph)))
                        .isInstanceOfSatisfying(StatusRuntimeException.class,
                                err -> assertThat(err.getStatus().getCode())
                                        .isEqualTo(Status.Code.PERMISSION_DENIED));

                // The default service opens no control plane: every direct RPC is refused.
                RawControlPlaneCalls.assertEveryControlPlaneCallDenied(channel, privateGraph);
                assertThat(backing.readGraph(
                                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(privateGraph), true),
                                Cancellation.NONE)
                        .triples()).hasSize(1);
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
                server.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void rawGrpcServerVisibilityEnforcesAuthJoinsCountsPropertyPathsAndLiveRevocation() throws Exception {
        Path dir = Files.createDirectories(tempDir.resolve("auth-visibility-tdb2"));
        String ex = "https://example.org/raw-auth/";
        String skosBroader = "http://www.w3.org/2004/02/skos/core#broader";
        String graphPublic = ex + "public";
        String graphTenantA = ex + "tenant-a";
        String graphTenantB = ex + "tenant-b";

        Context.Key<String> callerKey = Context.key("test-authenticated-caller");
        Metadata.Key<String> callerHeader =
                Metadata.Key.of("x-test-caller", Metadata.ASCII_STRING_MARSHALLER);
        var liveVisibility = new AtomicReference<>(Set.of(graphPublic, graphTenantA));
        SparqlVisibilityResolver resolver = SparqlVisibilityResolver.fromContextKey(
                callerKey, callerId -> "reader-1".equals(callerId) ? liveVisibility.get() : Set.of());

        try (JenaGraphProvider backing = JenaGraphProvider.openTdb2(dir, remoteCapabilities());
                JenaGrpcDatasetService service = new JenaGrpcDatasetService(backing, resolver)) {
            backing.writeGraph(GraphWriteCommand.replaceNamedGraph(graphPublic, List.of(
                    new RdfTriple(new RdfTerm.Iri(ex + "c0"), new RdfTerm.Iri(skosBroader), new RdfTerm.Iri(ex + "c1")),
                    new RdfTriple(new RdfTerm.Iri(ex + "c1"), new RdfTerm.Iri(ex + "tag"), RdfTerm.Literal.string("pub")))),
                    Cancellation.NONE);
            backing.writeGraph(GraphWriteCommand.replaceNamedGraph(graphTenantA, List.of(
                    new RdfTriple(new RdfTerm.Iri(ex + "c1"), new RdfTerm.Iri(skosBroader), new RdfTerm.Iri(ex + "c2")),
                    new RdfTriple(new RdfTerm.Iri(ex + "c2"), new RdfTerm.Iri(ex + "tag"), RdfTerm.Literal.string("tA")))),
                    Cancellation.NONE);
            backing.writeGraph(GraphWriteCommand.replaceNamedGraph(graphTenantB, List.of(
                    new RdfTriple(new RdfTerm.Iri(ex + "c2"), new RdfTerm.Iri(skosBroader), new RdfTerm.Iri(ex + "c3_secret")),
                    new RdfTriple(new RdfTerm.Iri(ex + "c3_secret"), new RdfTerm.Iri(ex + "tag"), RdfTerm.Literal.string("secret")))),
                    Cancellation.NONE);

            ServerInterceptor authInterceptor = new ServerInterceptor() {
                @Override
                public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                    String caller = headers.get(callerHeader);
                    Context ctx = caller == null ? Context.current() : Context.current().withValue(callerKey, caller);
                    return Contexts.interceptCall(ctx, call, headers, next);
                }
            };
            Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .addService(ServerInterceptors.intercept(service, authInterceptor))
                    .build()
                    .start();
            ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
                    .usePlaintext()
                    .build();
            try {
                var unauthStub = RdfDatasetServiceGrpc.newBlockingStub(channel);
                assertThatThrownBy(() -> rawAsk(unauthStub, "ASK { ?s ?p ?o }", List.of(), List.of()))
                        .isInstanceOfSatisfying(StatusRuntimeException.class,
                                err -> assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));

                Metadata authHeaders = new Metadata();
                authHeaders.put(callerHeader, "reader-1");
                var authStub = RdfDatasetServiceGrpc.newBlockingStub(channel)
                        .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(authHeaders));

                // Omitted graph lists cannot see private graphTenantB; explicit unauthorized URI fails closed.
                assertThat(rawAsk(authStub, "ASK { <" + ex + "c3_secret> ?p ?o }", List.of(), List.of())).isFalse();
                assertThatThrownBy(() -> rawAsk(
                                authStub, "ASK { ?s ?p ?o }", List.of(graphTenantB), List.of()))
                        .isInstanceOfSatisfying(StatusRuntimeException.class,
                                err -> assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));

                String joinQuery = "SELECT ?t WHERE { <" + ex + "c0> <" + skosBroader + "> ?mid . "
                        + "?mid <" + skosBroader + "> ?top . ?top <" + ex + "tag> ?t }";
                String countQuery = "SELECT (COUNT(*) AS ?cnt) WHERE { ?s ?p ?o }";
                String pathQuery = "SELECT ?anc WHERE { <" + ex + "c0> <" + skosBroader + ">* ?anc }";

                // StreamRdf follows the same resolver as ExecuteQuery.
                assertThat(RawControlPlaneCalls.streamGraphRows(authStub, graphTenantA)).isEqualTo(2);
                RawControlPlaneCalls.assertStreamDenied(authStub, graphTenantB);
                RawControlPlaneCalls.assertWholeDatasetAndOpenPatternsDenied(authStub);
                RawControlPlaneCalls.assertEveryControlPlaneCallDenied(channel, graphTenantA, authHeaders);

                assertThat(rawSelectSingleCol(authStub, joinQuery)).containsExactly("tA");
                assertThat(rawSelectSingleCol(authStub, countQuery)).containsExactly("4");
                assertThat(rawSelectSingleCol(authStub, pathQuery))
                        .containsExactlyInAnyOrder(ex + "c0", ex + "c1", ex + "c2")
                        .doesNotContain(ex + "c3_secret");

                // Live server-side revocation takes effect immediately on the very next raw gRPC call.
                liveVisibility.set(Set.of(graphPublic));
                assertThat(rawSelectSingleCol(authStub, joinQuery)).isEmpty();
                RawControlPlaneCalls.assertStreamDenied(authStub, graphTenantA);
                assertThat(RawControlPlaneCalls.streamGraphRows(authStub, graphPublic)).isEqualTo(2);
                assertThat(rawSelectSingleCol(authStub, countQuery)).containsExactly("2");
                assertThat(rawSelectSingleCol(authStub, pathQuery))
                        .containsExactlyInAnyOrder(ex + "c0", ex + "c1")
                        .doesNotContain(ex + "c2", ex + "c3_secret");
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
                server.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    private static boolean rawAsk(
            RdfDatasetServiceGrpc.RdfDatasetServiceBlockingStub stub,
            String query,
            List<String> defaultGraphs,
            List<String> namedGraphs) {
        Iterator<ExecuteQueryResponse> resp = stub.executeQuery(ExecuteQueryRequest.newBuilder()
                .setQuery(query)
                .setResultForm(QueryResultForm.QUERY_RESULT_FORM_ASK)
                .addAllDefaultGraphUris(defaultGraphs)
                .addAllNamedGraphUris(namedGraphs)
                .build());
        assertThat(resp.hasNext()).isTrue();
        return resp.next().getAskResult();
    }

    private static List<String> rawSelectSingleCol(
            RdfDatasetServiceGrpc.RdfDatasetServiceBlockingStub stub, String query) {
        Iterator<ExecuteQueryResponse> resp = stub.executeQuery(ExecuteQueryRequest.newBuilder()
                .setQuery(query)
                .setResultForm(QueryResultForm.QUERY_RESULT_FORM_SELECT)
                .build());
        var values = new ArrayList<String>();
        while (resp.hasNext()) {
            ExecuteQueryResponse frame = resp.next();
            if (frame.hasSelectRows()) {
                for (RDF_DataTuple tuple : frame.getSelectRows().getRowsList()) {
                    var term = tuple.getRow(0);
                    if (term.hasIri()) {
                        values.add(term.getIri().getIri());
                    } else if (term.hasLiteral()) {
                        values.add(term.getLiteral().getLex());
                    } else if (term.hasValInteger()) {
                        values.add(Long.toString(term.getValInteger()));
                    }
                }
            }
        }
        return values;
    }

    private static ServerStack startStack(Path storageDir, GraphProviderCapabilities capabilities)
            throws Exception {
        JenaGraphProvider backing = JenaGraphProvider.openTdb2(storageDir, capabilities);
        // Conformance harness resolver grants access to user graphs created by the contract test.
        SparqlVisibilityResolver harnessVisibility = ctx -> backing.dataset().calculateRead(() -> {
            var names = new LinkedHashSet<String>();
            var iter = backing.dataset().asDatasetGraph().listGraphNodes();
            while (iter.hasNext()) {
                var node = iter.next();
                if (node.isURI() && !SparqlDatasetAuthorizer.isInternalControlGraph(node.getURI())) {
                    names.add(node.getURI());
                }
            }
            return names;
        });
        JenaGrpcDatasetService service = new JenaGrpcDatasetService(
                backing, harnessVisibility, TrustedProjectorHarness.authorizer());
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(ServerInterceptors.intercept(service, TrustedProjectorHarness.authenticating()))
                .build()
                .start();

        DescriptorArtifact artifact = GraphServiceProfileDiscovery.packagedJenaDescriptorArtifact();
        ServiceProfile profile = ServiceProfile.newBuilder()
                .setName("jena-rdf-netty")
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("netty")
                        .setHost("127.0.0.1")
                        .setPort(server.getPort())
                        .setTransport(Transport.TRANSPORT_PLAINTEXT)
                        .build())
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef(GraphServiceProfileDiscovery.JENA_RDF_DATASET_SERVICE)
                        .setDescriptorFingerprint(artifact.getFingerprint())
                        .setDescriptorArtifactRef("descriptors/" + artifact.getFingerprint())
                        .build())
                .build();
        VerifiedGraphProfile verified =
                GraphServiceProfileDiscovery.verify(profile, artifact, "netty", capabilities);

        ManagedChannel channel = NettyChannelBuilder.forAddress(
                        verified.selectedEndpoint().getHost(),
                        verified.selectedEndpoint().getPort())
                .usePlaintext()
                .intercept(TrustedProjectorHarness.asProjector())
                .build();
        GrpcGraphProvider client =
                new GrpcGraphProvider(verified, channel, true, Duration.ofSeconds(15));
        return new ServerStack(backing, service, server, channel, client);
    }

    private record ServerStack(
            JenaGraphProvider backing,
            JenaGrpcDatasetService service,
            Server server,
            ManagedChannel channel,
            GrpcGraphProvider clientProvider) implements AutoCloseable {
        @Override
        public void close() {
            clientProvider.close();
            channel.shutdownNow();
            service.close();
            server.shutdownNow();
            try {
                server.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            backing.close();
        }
    }
}
