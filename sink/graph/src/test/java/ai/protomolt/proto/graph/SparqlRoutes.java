package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * One in-memory provider, with every way a SPARQL query or update reaches it. A text that a remote
 * route refuses has to be refused by the server: if the client refuses it, the call fails with an
 * {@link AssertionError}.
 */
final class SparqlRoutes implements AutoCloseable {

    /** The ways a SPARQL text reaches the provider. */
    enum Route {
        LOCAL(false, false), LOCAL_TRANSACTION(false, true), GRPC(true, false), GRPC_TRANSACTION(true, true);

        private final boolean remote;
        private final boolean transaction;

        Route(boolean remote, boolean transaction) {
            this.remote = remote;
            this.transaction = transaction;
        }
    }

    private static final Duration DEADLINE = Duration.ofSeconds(30);

    /** The number of queries and updates that reached the server. */
    private final AtomicInteger received = new AtomicInteger();
    /** The threads of the server. A call keeps one of them as long as the server works for it. */
    private final ExecutorService serverThreads;
    private final JenaGraphProvider backing;
    private final JenaGrpcDatasetService service;
    private final Server server;
    private final ManagedChannel channel;

    /** Starts a provider with {@code capabilities} whose remote callers may read {@code visible}. */
    SparqlRoutes(GraphProviderCapabilities capabilities, Set<String> visible) throws IOException {
        this(capabilities, visible, Executors.newCachedThreadPool(work -> {
            Thread thread = new Thread(work, "sparql-routes-server");
            thread.setDaemon(true);
            return thread;
        }));
    }

    SparqlRoutes(GraphProviderCapabilities capabilities, Set<String> visible, ExecutorService serverThreads)
            throws IOException {
        this.serverThreads = serverThreads;
        backing = JenaGraphProvider.createInMemory(capabilities);
        service = new JenaGrpcDatasetService(
                backing, caller -> visible, TrustedProjectorHarness.authorizer(), Duration.ofSeconds(30));
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .executor(serverThreads)
                .addService(ServerInterceptors.intercept(
                        service, TrustedProjectorHarness.authenticating(), counting()))
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name)
                .intercept(TrustedProjectorHarness.asProjector())
                .build();
    }

    static GraphProviderCapabilities capabilities(GraphCapability... more) {
        return JenaGraphProvider.defaultCapabilities("sparql-routes-test").toBuilder()
                .addAllCapabilities(List.of(more)).build();
    }

    void update(Route route, SparqlUpdateCall call) {
        update(route, call, Cancellation.NONE, DEADLINE);
    }

    /** The deadline is for a remote call only. */
    void update(Route route, SparqlUpdateCall call, Cancellation cancellation, Duration deadline) {
        GraphProvider client = client(route, deadline);
        answeredByTheServer(route, () -> route.transaction
                ? client.inWriteTransaction(session -> session.update(call, cancellation), Cancellation.NONE)
                : client.update(call, cancellation));
    }

    SparqlQueryResult query(Route route, SparqlQueryCall call) {
        return query(route, call, Cancellation.NONE, DEADLINE);
    }

    /** The deadline is for a remote call only. */
    SparqlQueryResult query(Route route, SparqlQueryCall call, Cancellation cancellation, Duration deadline) {
        GraphProvider client = client(route, deadline);
        return answeredByTheServer(route, () -> route.transaction
                ? client.inWriteTransaction(session -> session.query(call, cancellation), Cancellation.NONE)
                : client.query(call, cancellation));
    }

    /** Runs {@code work} on this thread while it holds the only writer of the store. */
    void whileWriting(Runnable work) {
        backing.inWriteTransaction(session -> {
            work.run();
            return null;
        }, Cancellation.NONE);
    }

    /** Whether the server still works for a call, also for one whose caller has gone. */
    boolean serverIsBusy() {
        return ((ThreadPoolExecutor) serverThreads).getActiveCount() > 0;
    }

    private <T> T answeredByTheServer(Route route, Supplier<T> call) {
        int before = received.get();
        try {
            return call.get();
        } catch (GraphProviderException refused) {
            if (route.remote && received.get() == before) {
                throw new AssertionError("the client refused the text, and the server never saw it", refused);
            }
            throw refused;
        }
    }

    private ServerInterceptor counting() {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                String method = call.getMethodDescriptor().getFullMethodName();
                if (method.equals(RdfDatasetServiceGrpc.getExecuteQueryMethod().getFullMethodName())
                        || method.equals(RdfDatasetServiceGrpc.getExecuteUpdateMethod().getFullMethodName())) {
                    received.incrementAndGet();
                }
                return next.startCall(call, headers);
            }
        };
    }

    SparqlQueryResult.Select select(Route route, SparqlQueryCall call) {
        return (SparqlQueryResult.Select) query(route, call);
    }

    /** Sends {@code text} to the server without a {@link GrpcGraphProvider} that checks it first. */
    void queryWithoutAClient(String text, String visibleGraph) {
        RdfDatasetServiceGrpc.newBlockingStub(channel).executeQuery(ExecuteQueryRequest.newBuilder()
                .setQuery(text).addNamedGraphUris(visibleGraph).build()).forEachRemaining(frame -> { });
    }

    List<RdfQuad> everyQuad() {
        return backing.readGraph(new GraphReadSelection.EntireDataset(), Cancellation.NONE).quads();
    }

    /** The remote client declares every capability, so that a refusal can only be the server's. */
    GraphProvider client(Route route, Duration deadline) {
        return route.remote
                ? new GrpcGraphProvider(capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION,
                        GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD), channel, false, deadline)
                : backing;
    }

    @Override
    public void close() throws InterruptedException {
        channel.shutdownNow();
        server.shutdownNow();
        server.awaitTermination(5, TimeUnit.SECONDS);
        service.close();
        backing.close();
        serverThreads.shutdownNow();
    }
}
