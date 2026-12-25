package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionCommand;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionRequest;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionType;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import io.grpc.ClientInterceptors;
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
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.sparql.JenaTransactionException;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.DatasetGraphWrapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Raw-RPC authorization of the {@code RdfDatasetService} control plane, the remote transaction
 * idle lease, and transaction cleanup when a commit or an abort fails.
 */
class JenaGrpcControlPlaneTest {
    private static final String EX = "https://example.org/control-plane/";
    private static final Context.Key<String> READER = Context.key("test-reader");
    private static final Metadata.Key<String> READER_HEADER =
            Metadata.Key.of("x-test-reader", Metadata.ASCII_STRING_MARSHALLER);

    private Server server;
    private ManagedChannel rawChannel;
    private ManagedChannel projectorChannel;
    private JenaGrpcDatasetService service;
    private JenaGraphProvider backing;

    @AfterEach
    void tearDown() throws Exception {
        if (projectorChannel != null) {
            projectorChannel.shutdownNow();
        }
        if (rawChannel != null) {
            rawChannel.shutdownNow();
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

    @Test
    void aGraphRefusedToQueriesIsRefusedToEveryDirectRpcBeforeAndAfterRevocation() throws Exception {
        backing = JenaGraphProvider.createInMemory(capabilities());
        String tenantA = EX + "tenant-a";
        String tenantB = EX + "tenant-b";
        writeGraph(backing, tenantA, "a");
        writeGraph(backing, tenantB, "b");
        var visible = new AtomicReference<>(Set.of(tenantA, tenantB));
        start(SparqlVisibilityResolver.fromContextKey(
                READER, reader -> "reader-1".equals(reader) ? visible.get() : Set.of()), Duration.ofSeconds(30));

        Metadata reader = new Metadata();
        reader.put(READER_HEADER, "reader-1");
        var readerStub = RdfDatasetServiceGrpc.newBlockingStub(rawChannel)
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(reader));
        visible.set(Set.of(tenantA));
        assertThat(RawControlPlaneCalls.streamGraphRows(readerStub, tenantA)).isEqualTo(1);
        RawControlPlaneCalls.assertStreamDenied(readerStub, tenantB);
        RawControlPlaneCalls.assertWholeDatasetAndOpenPatternsDenied(readerStub);
        RawControlPlaneCalls.assertEveryControlPlaneCallDenied(rawChannel, tenantB, reader);

        visible.set(Set.of());
        RawControlPlaneCalls.assertStreamDenied(readerStub, tenantA);
        RawControlPlaneCalls.assertEveryControlPlaneCallDenied(rawChannel, tenantA, reader);
        RawControlPlaneCalls.assertEveryControlPlaneCallDenied(rawChannel, tenantA);

        // Nothing the refused calls asked for happened.
        assertThat(readRows(backing, tenantA)).isEqualTo(1);
        assertThat(readRows(backing, tenantB)).isEqualTo(1);
    }

    /** The host can also take the caller from the context of the call, and not only from the argument. */
    @Test
    void aServerWithVirtualThreadsAsksForTheVisibleGraphsInTheContextOfTheCall() throws Exception {
        backing = JenaGraphProvider.createInMemory(capabilities());
        String tenant = EX + "tenant-a";
        writeGraph(backing, tenant, "a");
        start(call -> "reader-1".equals(READER.get()) ? Set.of(tenant) : Set.of(), Duration.ofSeconds(30),
                Executors.newVirtualThreadPerTaskExecutor());

        Metadata reader = new Metadata();
        reader.put(READER_HEADER, "reader-1");
        var channel = ClientInterceptors.intercept(rawChannel, MetadataUtils.newAttachHeadersInterceptor(reader));
        var answers = RdfDatasetServiceGrpc.newBlockingStub(channel).executeQuery(ExecuteQueryRequest.newBuilder()
                .setQuery("ASK { GRAPH <" + tenant + "> { ?s ?p ?o } }").addNamedGraphUris(tenant).build());
        assertThat(answers.next().getAskResult()).isTrue();
    }

    @Test
    void theTrustedProjectorWritesInTransactionsAndStreamsTheWholeDatasetOnTheSameBinding() throws Exception {
        backing = JenaGraphProvider.createInMemory(capabilities());
        start(SparqlVisibilityResolver.failClosed(), Duration.ofSeconds(30));
        try (GrpcGraphProvider projector = projector()) {
            projector.inWriteTransaction(session -> session.writeGraph(
                    GraphWriteCommand.replaceNamedGraph(EX + "projected", List.of(triple("p"))),
                    Cancellation.NONE), Cancellation.NONE);
            assertThat(projector.readGraph(new GraphReadSelection.EntireDataset(), Cancellation.NONE).quads())
                    .hasSize(1);
        }
        assertThat(readRows(backing, EX + "projected")).isEqualTo(1);
    }

    @Test
    void aRemoteTransactionIdleForLongerThanItsLeaseIsAbortedAndReleasesTheWriter() throws Exception {
        backing = JenaGraphProvider.createInMemory(capabilities());
        start(SparqlVisibilityResolver.failClosed(), Duration.ofMillis(200));

        var begun = new CompletableFuture<TransactionResponse>();
        var ended = new CompletableFuture<Throwable>();
        StreamObserver<TransactionRequest> stream = RdfDatasetServiceGrpc.newStub(projectorChannel)
                .transaction(new StreamObserver<>() {
                    @Override
                    public void onNext(TransactionResponse value) {
                        begun.complete(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        ended.complete(t);
                    }

                    @Override
                    public void onCompleted() {
                        ended.complete(null);
                    }
                });
        stream.onNext(TransactionRequest.newBuilder()
                .setCommand(TransactionCommand.TRANSACTION_COMMAND_BEGIN)
                .setTxnType(TransactionType.TRANSACTION_TYPE_WRITE)
                .build());
        assertThat(begun.get(10, TimeUnit.SECONDS).getTxnId()).isNotEmpty();

        // The client never sends another message: the server ends the stream on its own.
        Throwable expiry = ended.get(10, TimeUnit.SECONDS);
        assertThat(Status.fromThrowable(expiry).getCode()).isEqualTo(Status.Code.ABORTED);
        assertThat(Status.fromThrowable(expiry).getDescription()).contains("lease");
        CompletableFuture.runAsync(() -> writeGraph(backing, EX + "after-lease", "x")).get(10, TimeUnit.SECONDS);
        assertThat(readRows(backing, EX + "after-lease")).isEqualTo(1);
    }

    @Test
    void aFailedCommitIsAbortedAndEndedOnTheTransactionThreadSoTheWriterIsReleased() throws Exception {
        FailingTransactions failing = new FailingTransactions(DatasetGraphFactory.createTxnMem());
        backing = new JenaGraphProvider(DatasetFactory.wrap(failing), capabilities(), false);
        start(SparqlVisibilityResolver.failClosed(), Duration.ofSeconds(30));
        try (GrpcGraphProvider projector = projector()) {
            failing.failCommit = true;
            assertThatThrownBy(() -> projector.inWriteTransaction(session -> session.writeGraph(
                            GraphWriteCommand.replaceNamedGraph(EX + "never", List.of(triple("n"))),
                            Cancellation.NONE), Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            e -> assertThat(e.code()).isEqualTo(Status.Code.INTERNAL));
            failing.failCommit = false;

            CompletableFuture.runAsync(() -> projector.writeGraph(
                            GraphWriteCommand.replaceNamedGraph(EX + "after-commit", List.of(triple("c"))),
                            Cancellation.NONE))
                    .get(10, TimeUnit.SECONDS);
        }
        assertThat(readRows(backing, EX + "never")).isZero();
        assertThat(readRows(backing, EX + "after-commit")).isEqualTo(1);
    }

    @Test
    void aFailedAbortIsReportedAsAnErrorInsteadOfAcknowledged() throws Exception {
        FailingTransactions failing = new FailingTransactions(DatasetGraphFactory.createTxnMem());
        backing = new JenaGraphProvider(DatasetFactory.wrap(failing), capabilities(), false);
        start(SparqlVisibilityResolver.failClosed(), Duration.ofSeconds(30));
        try (GrpcGraphProvider projector = projector()) {
            failing.failAbort = true;
            IllegalStateException work = new IllegalStateException("work failed");
            assertThatThrownBy(() -> projector.inWriteTransaction(session -> {
                        session.writeGraph(
                                GraphWriteCommand.replaceNamedGraph(EX + "aborted", List.of(triple("a"))),
                                Cancellation.NONE);
                        throw work;
                    }, Cancellation.NONE))
                    .isSameAs(work);
            assertThat(work.getSuppressed()).singleElement()
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            e -> assertThat(e.code()).isEqualTo(Status.Code.INTERNAL));
            failing.failAbort = false;

            // Jena's end() forced the abort, so the writer is free and nothing was kept.
            CompletableFuture.runAsync(() -> projector.writeGraph(
                            GraphWriteCommand.replaceNamedGraph(EX + "after-abort", List.of(triple("b"))),
                            Cancellation.NONE))
                    .get(10, TimeUnit.SECONDS);
        }
        assertThat(readRows(backing, EX + "aborted")).isZero();
        assertThat(readRows(backing, EX + "after-abort")).isEqualTo(1);
    }

    private void start(SparqlVisibilityResolver resolver, Duration lease) throws Exception {
        start(resolver, lease, null);
    }

    /** Without {@code threads}, the server has those of gRPC. */
    private void start(SparqlVisibilityResolver resolver, Duration lease, Executor threads) throws Exception {
        service = new JenaGrpcDatasetService(backing, resolver, TrustedProjectorHarness.authorizer(), lease);
        ServerInterceptor readers = new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                String reader = headers.get(READER_HEADER);
                Context ctx = reader == null ? Context.current() : Context.current().withValue(READER, reader);
                return Contexts.interceptCall(ctx, call, headers, next);
            }
        };
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .executor(threads)
                .addService(ServerInterceptors.intercept(
                        service, readers, TrustedProjectorHarness.authenticating()))
                .build()
                .start();
        rawChannel = InProcessChannelBuilder.forName(name).build();
        projectorChannel = InProcessChannelBuilder.forName(name)
                .intercept(TrustedProjectorHarness.asProjector())
                .build();
    }

    private GrpcGraphProvider projector() {
        return new GrpcGraphProvider(capabilities(), projectorChannel, false, Duration.ofSeconds(10));
    }

    private static GraphProviderCapabilities capabilities() {
        return JenaGraphProvider.defaultCapabilities("control-plane-test");
    }

    private static RdfTriple triple(String value) {
        return new RdfTriple(new RdfTerm.Iri(EX + "s"), new RdfTerm.Iri(EX + "p"), RdfTerm.Literal.string(value));
    }

    private static void writeGraph(JenaGraphProvider provider, String graph, String value) {
        provider.writeGraph(GraphWriteCommand.replaceNamedGraph(graph, List.of(triple(value))), Cancellation.NONE);
    }

    private static int readRows(JenaGraphProvider provider, String graph) {
        return provider.readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(graph), false),
                        Cancellation.NONE)
                .triples()
                .size();
    }

    /** A transactional in-memory dataset whose commit or abort can be made to fail. */
    private static final class FailingTransactions extends DatasetGraphWrapper {
        volatile boolean failCommit;
        volatile boolean failAbort;

        FailingTransactions(DatasetGraph base) {
            super(base);
        }

        @Override
        public void commit() {
            if (failCommit) {
                throw new JenaTransactionException("simulated commit failure");
            }
            super.commit();
        }

        @Override
        public void abort() {
            if (failAbort) {
                throw new JenaTransactionException("simulated abort failure");
            }
            super.abort();
        }
    }
}
