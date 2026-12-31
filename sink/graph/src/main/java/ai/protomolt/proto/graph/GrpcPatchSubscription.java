package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProvider.PatchSubscription;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc.RdfDatasetServiceStub;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesRequest;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesResponse;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.PatchTxn;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Patch;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.function.Consumer;

/** The registration deadline ends at the acknowledgment. The feed can fail at any later point. */
final class GrpcPatchSubscription implements PatchSubscription, StreamObserver<SubscribePatchesResponse> {
    private final Context.CancellableContext context = Context.current().withCancellation();
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final CompletableFuture<Void> finished = new CompletableFuture<>();
    private final Object lifecycle = new Object();
    private volatile boolean terminated;
    private boolean delivering;
    private Runnable afterDelivery;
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
        if (terminated) {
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
            deliver(decodeCommittedPatch(response.getPatch()));
        } catch (RuntimeException failure) {
            onError(failure);
        }
    }

    /** A response contains plain operations or one complete TX ... TC transaction. */
    private static List<RdfPatchOperation> decodeCommittedPatch(RDF_Patch patch) {
        var rows = patch.getRowList();
        int start = 0;
        int end = rows.size();
        if (!rows.isEmpty() && rows.getFirst().hasTxn()) {
            if (rows.getFirst().getTxn() != PatchTxn.TX
                    || !rows.getLast().hasTxn() || rows.getLast().getTxn() != PatchTxn.TC) {
                throw new GraphProviderException(Status.Code.DATA_LOSS, "Incomplete or aborted patch transaction");
            }
            start++;
            end--;
        }
        var operations = new ArrayList<RdfPatchOperation>();
        for (int i = start; i < end; i++) {
            RdfPatchOperation operation = PbRdfCodec.fromPbPatchRow(rows.get(i));
            if (operation == null) {
                throw new GraphProviderException(Status.Code.DATA_LOSS, "Expected a patch operation at row " + i);
            }
            operations.add(operation);
        }
        return List.copyOf(operations);
    }

    private void deliver(List<RdfPatchOperation> operations) {
        // gRPC serializes onNext calls. Only close can race with decoding or delivery.
        synchronized (lifecycle) {
            if (terminated || operations.isEmpty()) {
                return;
            }
            delivering = true;
        }
        try {
            subscriber.accept(operations);
        } finally {
            Runnable pending;
            synchronized (lifecycle) {
                delivering = false;
                pending = afterDelivery;
                afterDelivery = null;
            }
            if (pending != null) {
                pending.run();
            }
        }
    }

    @Override
    public void onError(Throwable cause) {
        terminate(GrpcRemoteTransactionRunner.translateThrowable(cause));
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
        terminate(null);
    }

    private void terminate(GraphProviderException failure) {
        synchronized (lifecycle) {
            if (terminated) {
                return;
            }
            terminated = true;
        }
        if (!ready.isDone()) {
            ready.completeExceptionally(failure != null ? failure
                    : GraphProviderException.cancelled("Patch subscription closed", null));
        }
        // Cancellation can synchronously call onError. Release the RPC before notifying observers.
        context.cancel(failure);
        Runnable notifyCompletion = () -> {
            if (failure == null) {
                finished.complete(null);
            } else {
                finished.completeExceptionally(failure);
            }
        };
        synchronized (lifecycle) {
            if (delivering) {
                afterDelivery = notifyCompletion;
                return;
            }
        }
        notifyCompletion.run();
    }
}
