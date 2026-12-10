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
import ai.protomolt.proto.graph.spi.conformance.GraphProviderConformanceContract;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.QueryResultForm;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the shared {@link GraphProviderConformanceContract} over a live Netty HTTP/2 gRPC
 * {@link JenaGrpcDatasetService} endpoint backed by persistent TDB2 storage and discovered
 * through {@link GraphServiceProfileDiscovery}.
 */
class NettyGrpcGraphProviderConformanceIT extends GraphProviderConformanceContract {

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

        // Live SubscribePatches stream over Netty receives committed RDF Patch rows.
        String patchGraph = "https://example.org/netty/live-patch";
        var latch = new CountDownLatch(1);
        var observed = new ArrayList<RdfPatchOperation>();
        try (AutoCloseable ignored = primaryStack.clientProvider.subscribePatches(
                GraphTargetSpec.namedGraph(patchGraph),
                ops -> {
                    observed.addAll(ops);
                    latch.countDown();
                })) {
            RdfQuad quad = new RdfQuad(
                    new RdfTerm.Iri(patchGraph),
                    new RdfTerm.Iri("https://example.org/netty/s"),
                    new RdfTerm.Iri("https://example.org/netty/p"),
                    RdfTerm.Literal.dirLang("اهلا", "ar", RdfTerm.BaseDirection.RTL));
            primaryStack.clientProvider.applyPatch(
                    List.of(new RdfPatchOperation.AddQuad(quad)), Cancellation.NONE);
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(observed).containsExactly(new RdfPatchOperation.AddQuad(quad));
        }
    }

    private static ServerStack startStack(Path storageDir, GraphProviderCapabilities capabilities)
            throws Exception {
        JenaGraphProvider backing = JenaGraphProvider.openTdb2(storageDir, capabilities);
        JenaGrpcDatasetService service = new JenaGrpcDatasetService(backing);
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(service)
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
