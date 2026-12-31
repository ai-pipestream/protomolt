package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProvider.PatchSubscription;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc.RdfDatasetServiceStub;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesRequest;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** The registration deadline ends at the acknowledgment. The feed can fail at any later point. */
final class GrpcPatchSubscription implements PatchSubscription, StreamObserver<SubscribePatchesResponse> {
    private final Context.CancellableContext context = Context.current().withCancellation();
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final CompletableFuture<Void> finished = new CompletableFuture<>();
    private final AtomicBoolean terminated = new AtomicBoolean();
    private final Consumer<List<RdfPatchOperation>> subscriber;

    GrpcPatchSubscription(Consumer<List<RdfPatchOperation>> subscriber) {
        this.subscriber = subscriber;
    }

    void start(RdfDatasetServiceStub stub, SubscribePatchesRequest request) {
        context.run(() -> stub.subscribePatches(request, this));
    }

    CompletableFuture<Void> ready() {
        return ready;
    }

    @Override
    public CompletionStage<Void> completion() {
        return finished.minimalCompletionStage();
    }

    @Override
    public void onNext(SubscribePatchesResponse response) {
        if (terminated.get()) {
            return;
        }
        if (response.getSubscribed() && ready.complete(null)) {
            return;
        }
        if (ready.state() != Future.State.SUCCESS || !response.hasPatch()) {
            onError(new GraphProviderException(Status.Code.DATA_LOSS,
                    "Expected a single positive subscription acknowledgment followed by patches"));
            return;
        }
        try {
            var operations = new ArrayList<RdfPatchOperation>();
            for (var row : response.getPatch().getRowList()) {
                RdfPatchOperation operation = PbRdfCodec.fromPbPatchRow(row);
                if (operation != null) {
                    operations.add(operation);
                }
            }
            if (!operations.isEmpty()) {
                subscriber.accept(List.copyOf(operations));
            }
        } catch (RuntimeException failure) {
            onError(failure);
        }
    }

    @Override
    public void onError(Throwable cause) {
        if (terminated.compareAndSet(false, true)) {
            GraphProviderException failure = GrpcRemoteTransactionRunner.translateThrowable(cause);
            ready.completeExceptionally(failure);
            context.cancel(failure);
            finished.completeExceptionally(failure);
        }
    }

    @Override
    public void onCompleted() {
        if (ready.state() != Future.State.SUCCESS) {
            onError(new GraphProviderException(Status.Code.DATA_LOSS,
                    "Patch stream ended before subscription acknowledgment"));
            return;
        }
        close();
    }

    @Override
    public void close() {
        // Cancellation may synchronously call onError. Claim the outcome before cancelling
        // and release the RPC before running completion callbacks supplied by the caller.
        if (terminated.compareAndSet(false, true)) {
            if (!ready.isDone()) {
                ready.completeExceptionally(GraphProviderException.cancelled("Patch subscription closed", null));
            }
            context.cancel(null);
            finished.complete(null);
        }
    }
}
