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

    /** The number of queries and updates that reached the server. */
    private final AtomicInteger received = new AtomicInteger();
    private final JenaGraphProvider backing;
    private final JenaGrpcDatasetService service;
    private final Server server;
    private final ManagedChannel channel;

    /** Starts a provider with {@code capabilities} whose remote callers may read {@code visible}. */
    SparqlRoutes(GraphProviderCapabilities capabilities, Set<String> visible) throws IOException {
        backing = JenaGraphProvider.createInMemory(capabilities);
        service = new JenaGrpcDatasetService(
                backing, caller -> visible, TrustedProjectorHarness.authorizer(), Duration.ofSeconds(30));
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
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
        answeredByTheServer(route, () -> route.transaction
                ? client(route).inWriteTransaction(
                        session -> session.update(call, Cancellation.NONE), Cancellation.NONE)
                : client(route).update(call, Cancellation.NONE));
    }

    SparqlQueryResult query(Route route, SparqlQueryCall call) {
        return answeredByTheServer(route, () -> route.transaction
                ? client(route).inWriteTransaction(
                        session -> session.query(call, Cancellation.NONE), Cancellation.NONE)
                : client(route).query(call, Cancellation.NONE));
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
    private GraphProvider client(Route route) {
        return route.remote
                ? new GrpcGraphProvider(capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION,
                        GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD), channel, false, Duration.ofSeconds(30))
                : backing;
    }

    @Override
    public void close() throws InterruptedException {
        channel.shutdownNow();
        server.shutdownNow();
        server.awaitTermination(5, TimeUnit.SECONDS);
        service.close();
        backing.close();
    }
}
