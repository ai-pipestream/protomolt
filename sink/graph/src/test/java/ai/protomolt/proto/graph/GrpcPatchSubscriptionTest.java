package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc.RdfDatasetServiceImplBase;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesRequest;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesResponse;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.PatchTxn;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Patch;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Patch_Row;
import ai.protomolt.proto.graph.v1.GraphCapability;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** A controlled gRPC service supplies registration and stream outcomes independently of the Jena capability gate. */
class GrpcPatchSubscriptionTest {
    private static final SubscribePatchesResponse READY =
            SubscribePatchesResponse.newBuilder().setSubscribed(true).build();
    private static final RdfPatchOperation PREFIX = new RdfPatchOperation.AddPrefix(null, "ex", "urn:example:");
    private static final RDF_Patch_Row ROW = PbRdfCodec.toPbPatchRow(PREFIX);
    private static final RDF_Patch_Row TX = RDF_Patch_Row.newBuilder().setTxn(PatchTxn.TX).build();
    private static final RDF_Patch_Row TC = RDF_Patch_Row.newBuilder().setTxn(PatchTxn.TC).build();
    private static final SubscribePatchesResponse PATCH = patch(ROW);
    private final CompletableFuture<StreamObserver<SubscribePatchesResponse>> replies = new CompletableFuture<>();
    private final CompletableFuture<Void> cancelled = new CompletableFuture<>();
    private Server server;
    private ManagedChannel channel;
    private GraphProvider client;

    private void start(boolean netty, Duration deadline, Consumer<StreamObserver<SubscribePatchesResponse>> register)
            throws Exception {
        var service = new RdfDatasetServiceImplBase() {
            @Override
            public void subscribePatches(
                    SubscribePatchesRequest request, StreamObserver<SubscribePatchesResponse> output) {
                ((ServerCallStreamObserver<?>) output).setOnCancelHandler(() -> cancelled.complete(null));
                replies.complete(output);
                register.accept(output);
            }
        };
        if (netty) {
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .addService(service).build().start();
            channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
        } else {
            String name = InProcessServerBuilder.generateName();
            server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
            channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        }
        client = new GrpcGraphProvider(SparqlRoutes.capabilities(GraphCapability.GRAPH_CAPABILITY_PATCH_FEED),
                channel, false, deadline);
    }

    @AfterEach
    void stop() {
        if (client != null) {
            client.close();
        }
        if (channel != null) {
            channel.shutdownNow();
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    @Test
    void nettyReportsResourceExhaustionAfterDeliveryAndPreservesItAfterClose() throws Exception {
        start(true, Duration.ofSeconds(10), output -> output.onNext(READY));
        var received = new CompletableFuture<List<RdfPatchOperation>>();
        var subscription = client.subscribePatches(null, received::complete);
        var output = replies.get(5, TimeUnit.SECONDS);
        output.onNext(patch(TX, ROW, TC));
        assertThat(received.get(5, TimeUnit.SECONDS)).containsExactly(PREFIX);
        output.onError(Status.RESOURCE_EXHAUSTED.withDescription("row budget").asRuntimeException());
        var failure = failureOf(subscription);
        assertThat(failure.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(failure).hasMessage("row budget").hasCauseInstanceOf(StatusRuntimeException.class);
        subscription.close();
        assertThat(failureOf(subscription)).isSameAs(failure);
    }

    @Test
    void retainsFailureEvenWhenThePeerFailsImmediatelyAfterAcknowledgment() throws Exception {
        start(false, Duration.ofSeconds(5), output -> {
            output.onNext(READY);
            output.onError(Status.UNAVAILABLE.asRuntimeException());
        });
        var subscription = client.subscribePatches(null, ignored -> {});
        assertThat(failureOf(subscription).code()).isEqualTo(Status.Code.UNAVAILABLE);
    }

    @Test
    void undeclaredCapabilityNeverOpensTheRpc() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        try (var unsupported = new GrpcGraphProvider(
                SparqlRoutes.capabilities(), channel, false, Duration.ofSeconds(5))) {
            assertThatThrownBy(() -> unsupported.subscribePatches(null, ignored -> {}))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            failure -> assertThat(failure.code()).isEqualTo(Status.Code.UNIMPLEMENTED));
            assertThat(replies).isNotDone();
        }
    }

    @Test
    void rejectionBeforeRegistrationThrowsFromSubscribe() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onError(Status.PERMISSION_DENIED.asRuntimeException()));
        assertRegistrationFails(Status.Code.PERMISSION_DENIED);
    }

    @Test
    void cleanEndBeforeAcknowledgmentIsNotRegistration() throws Exception {
        start(false, Duration.ofSeconds(5), StreamObserver::onCompleted);
        assertRegistrationFails(Status.Code.DATA_LOSS);
    }

    @Test
    void rejectsNegativeAcknowledgment() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY.toBuilder().setSubscribed(false).build()));
        assertRegistrationFails(Status.Code.DATA_LOSS);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @Test
    void neverDeliversRowsBeforeRegistration() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(PATCH));
        assertRegistrationFails(Status.Code.DATA_LOSS);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @Test
    void repeatedAcknowledgmentFailsTheRegisteredStream() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        var subscription = client.subscribePatches(null, ignored -> {});
        replies.get(5, TimeUnit.SECONDS).onNext(READY);
        assertThat(failureOf(subscription).code()).isEqualTo(Status.Code.DATA_LOSS);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @Test
    void providerShutdownReleasesAWaitingSubscriberWithoutClosingItsChannel() throws Exception {
        start(false, Duration.ofSeconds(30), output -> {});
        var pending = CompletableFuture.runAsync(() -> assertRegistrationFails(Status.Code.CANCELLED));
        replies.get(5, TimeUnit.SECONDS);
        client.close();
        pending.get(5, TimeUnit.SECONDS);
        cancelled.get(5, TimeUnit.SECONDS);
        assertThat(channel.isShutdown()).isFalse();
    }

    @Test
    void timeoutCancelsAnUnacknowledgedCall() throws Exception {
        start(false, Duration.ofMillis(100), output -> {});
        assertRegistrationFails(Status.Code.DEADLINE_EXCEEDED);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @Test
    void subscriberFailureKeepsItsCauseAndCancelsDelivery() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        var cause = new IllegalStateException("cannot consume patch");
        var subscription = client.subscribePatches(null, operations -> { throw cause; });
        replies.get(5, TimeUnit.SECONDS).onNext(PATCH);
        assertThat(failureOf(subscription)).hasCause(cause);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localCloseAndProviderShutdownCancelAnActiveStream(boolean closeProvider) throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        var subscription = client.subscribePatches(null, ignored -> {});
        if (closeProvider) {
            client.close();
            assertRegistrationFails(Status.Code.FAILED_PRECONDITION);
        } else {
            subscription.close();
        }
        cancelled.get(5, TimeUnit.SECONDS);
        subscription.close();
        subscription.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertThat(channel.isShutdown()).isFalse();
    }

    @Test
    void cancellingACopyDoesNotEndTheStream() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        var subscription = client.subscribePatches(null, ignored -> {});
        subscription.completion().toCompletableFuture().cancel(false);
        assertThat(subscription.completion().toCompletableFuture()).isNotDone();
        replies.get(5, TimeUnit.SECONDS).onCompleted();
        subscription.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static SubscribePatchesResponse patch(RDF_Patch_Row... rows) {
        return SubscribePatchesResponse.newBuilder().setPatch(RDF_Patch.newBuilder().addAllRow(List.of(rows))).build();
    }

    static Stream<SubscribePatchesResponse> invalidPatches() {
        return Stream.of(
                patch(ROW, RDF_Patch_Row.getDefaultInstance()),
                patch(TX, ROW, RDF_Patch_Row.newBuilder().setTxn(PatchTxn.TA).build()),
                patch(TX, ROW, RDF_Patch_Row.newBuilder().setTxnValue(42).build(), TC),
                patch(TX, ROW),
                patch(ROW, TC),
                patch(ROW, TX, ROW, TC),
                patch(TX, ROW, TC, ROW),
                patch(TX, ROW, TX, TC));
    }

    @ParameterizedTest
    @MethodSource("invalidPatches")
    void rejectsTheWholeMalformedCommitBeforeDeliveringAnyRows(SubscribePatchesResponse malformed) throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        var delivered = new AtomicBoolean();
        var subscription = client.subscribePatches(null, operations -> delivered.set(true));
        replies.get(5, TimeUnit.SECONDS).onNext(malformed);
        assertThat(delivered).isFalse();
        assertThat(failureOf(subscription).code()).isEqualTo(Status.Code.DATA_LOSS);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @Test
    void closeDefersCompletionUntilAnActiveSubscriberReturns() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var subscription = client.subscribePatches(null, operations -> {
            entered.complete(null);
            release.orTimeout(10, TimeUnit.SECONDS).join();
        });
        var output = replies.get(5, TimeUnit.SECONDS);
        var sending = CompletableFuture.runAsync(() -> output.onNext(PATCH));
        try {
            entered.get(5, TimeUnit.SECONDS);
            subscription.close();
            assertThat(subscription.completion().toCompletableFuture()).isNotDone();
        } finally {
            release.complete(null);
        }
        sending.get(5, TimeUnit.SECONDS);
        subscription.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @Test
    void subscriberCanCloseItsOwnFeed() throws Exception {
        start(false, Duration.ofSeconds(5), output -> output.onNext(READY));
        var handle = new AtomicReference<GraphProvider.PatchSubscription>();
        var observed = new CompletableFuture<List<RdfPatchOperation>>();
        handle.set(client.subscribePatches(null, operations -> {
            handle.get().close();
            assertThat(handle.get().completion().toCompletableFuture()).isNotDone();
            observed.complete(operations);
        }));
        replies.get(5, TimeUnit.SECONDS).onNext(PATCH);
        assertThat(observed.get(5, TimeUnit.SECONDS)).containsExactly(PREFIX);
        handle.get().completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
        cancelled.get(5, TimeUnit.SECONDS);
    }

    private void assertRegistrationFails(Status.Code expected) {
        assertThatThrownBy(() -> client.subscribePatches(null, ops -> {
            throw new AssertionError("unexpected patch delivery");
        })).isInstanceOfSatisfying(GraphProviderException.class,
                failure -> assertThat(failure.code()).isEqualTo(expected));
    }

    private static GraphProviderException failureOf(GraphProvider.PatchSubscription subscription) throws Exception {
        try {
            subscription.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            throw new AssertionError("expected a failed subscription");
        } catch (ExecutionException failure) {
            assertThat(failure.getCause()).isInstanceOf(GraphProviderException.class);
            return (GraphProviderException) failure.getCause();
        }
    }
}
