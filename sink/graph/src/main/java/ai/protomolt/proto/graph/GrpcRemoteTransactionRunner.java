package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProvider.TransactionSession;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.jena.v1.ApplyPatchRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ApplyPatchResponse;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesRequest;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionCommand;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionRequest;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionType;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Patch_Row;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Package-private remote {@code Transaction}, {@code ApplyPatch}, {@code SubscribePatches},
 * and future-waiting support for {@link GrpcGraphProvider}.
 */
final class GrpcRemoteTransactionRunner {
    private final GraphProviderCapabilities capabilities;
    private final RdfDatasetServiceGrpc.RdfDatasetServiceStub asyncStub;
    private final Duration callDeadline;

    GrpcRemoteTransactionRunner(
            GraphProviderCapabilities capabilities,
            RdfDatasetServiceGrpc.RdfDatasetServiceStub asyncStub,
            Duration callDeadline) {
        this.capabilities = capabilities;
        this.asyncStub = asyncStub;
        this.callDeadline = callDeadline;
    }

    <T> T executeTransaction(
            TransactionType txnType,
            boolean writable,
            Function<String, TransactionSession> sessionFactory,
            Function<TransactionSession, T> work,
            Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS);
        Objects.requireNonNull(work, "work");
        Objects.requireNonNull(cancellation, "cancellation").check();

        BlockingQueue<Object> responses = new LinkedBlockingQueue<>();
        // Set once the server has failed the stream: it has then already aborted the transaction.
        AtomicBoolean serverFailed = new AtomicBoolean();
        StreamObserver<TransactionRequest> control = asyncWithDeadline().transaction(
                new StreamObserver<>() {
                    @Override
                    public void onNext(TransactionResponse value) {
                        responses.add(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                        serverFailed.set(true);
                        responses.add(t);
                    }

                    @Override
                    public void onCompleted() {}
                });

        String txnId = null;
        boolean committed = false;
        try {
            control.onNext(TransactionRequest.newBuilder()
                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_BEGIN)
                    .setTxnType(txnType)
                    .build());
            TransactionResponse begun = awaitTxnResponse(
                    responses, TransactionCommand.TRANSACTION_COMMAND_BEGIN, cancellation);
            txnId = begun.getTxnId();
            if (txnId.isEmpty()) {
                throw GraphProviderException.failedPrecondition(
                        "Remote Transaction BEGIN returned empty txn_id");
            }

            T result = work.apply(sessionFactory.apply(txnId));
            cancellation.check();
            TransactionCommand closeCmd = writable
                    ? TransactionCommand.TRANSACTION_COMMAND_COMMIT
                    : TransactionCommand.TRANSACTION_COMMAND_END;
            control.onNext(TransactionRequest.newBuilder().setCommand(closeCmd).build());
            awaitTxnResponse(responses, closeCmd, cancellation);
            committed = true;
            control.onCompleted();
            return result;
        } catch (RuntimeException | Error failure) {
            if (!committed && txnId != null && !txnId.isEmpty() && !serverFailed.get()) {
                try {
                    control.onNext(TransactionRequest.newBuilder()
                            .setCommand(TransactionCommand.TRANSACTION_COMMAND_ABORT)
                            .build());
                    // The server releases its writer before acknowledging ABORT. Let cleanup
                    // finish under the RPC deadline even when the caller cancelled the work.
                    awaitTxnResponse(responses, TransactionCommand.TRANSACTION_COMMAND_ABORT, Cancellation.NONE);
                    control.onCompleted();
                } catch (RuntimeException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                    control.onError(failure);
                }
            } else if (!committed) {
                control.onError(failure);
            }
            throw failure;
        }
    }

    long applyPatch(List<RdfPatchOperation> operations, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_PATCH_FEED);
        Objects.requireNonNull(operations, "operations");
        Objects.requireNonNull(cancellation, "cancellation").check();
        for (RdfPatchOperation op : operations) {
            if (op instanceof RdfPatchOperation.AddQuad add) {
                GraphCapabilityGuards.requireStatementsSupported(
                        capabilities, List.of(), List.of(add.quad()));
            }
        }
        var responseFuture = new CompletableFuture<ApplyPatchResponse>();
        StreamObserver<ApplyPatchRequest> reqStream = asyncWithDeadline().applyPatch(
                completingObserver(responseFuture));
        try {
            int batchMax = capabilities.getMaxRowsPerBatch();
            var rows = new ArrayList<RDF_Patch_Row>(Math.min(batchMax, 64));
            long sentBytes = 0L;
            for (RdfPatchOperation op : operations) {
                cancellation.check();
                rows.add(PbRdfCodec.toPbPatchRow(op));
                if (rows.size() >= batchMax) {
                    ApplyPatchRequest frame = ApplyPatchRequest.newBuilder().addAllRows(rows).build();
                    sentBytes += frame.getSerializedSize();
                    GraphCapabilityGuards.requireRequestBudget(capabilities, sentBytes);
                    reqStream.onNext(frame);
                    rows.clear();
                }
            }
            if (!rows.isEmpty()) {
                ApplyPatchRequest frame = ApplyPatchRequest.newBuilder().addAllRows(rows).build();
                sentBytes += frame.getSerializedSize();
                GraphCapabilityGuards.requireRequestBudget(capabilities, sentBytes);
                reqStream.onNext(frame);
            }
            reqStream.onCompleted();
            return awaitFuture(responseFuture, cancellation).getRowCount();
        } catch (RuntimeException ex) {
            reqStream.onError(ex);
            throw ex;
        }
    }

    AutoCloseable subscribePatches(
            GraphTargetSpec graphFilter, Consumer<List<RdfPatchOperation>> subscriber) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_PATCH_FEED);
        Objects.requireNonNull(subscriber, "subscriber");
        SubscribePatchesRequest.Builder req = SubscribePatchesRequest.newBuilder();
        if (graphFilter != null) {
            req.setGraphFilter(PbRdfCodec.toPbGraphTarget(graphFilter));
        }
        var ready = new CompletableFuture<Void>();
        var callRef = new AtomicReference<ClientCallStreamObserver<SubscribePatchesRequest>>();
        Context.CancellableContext subCtx = Context.current().withCancellation();
        subCtx.run(() -> asyncStub.subscribePatches(
                req.build(),
                new ClientResponseObserver<SubscribePatchesRequest, SubscribePatchesResponse>() {
                    @Override
                    public void beforeStart(ClientCallStreamObserver<SubscribePatchesRequest> requestStream) {
                        callRef.set(requestStream);
                    }

                    @Override
                    public void onNext(SubscribePatchesResponse value) {
                        if (value.hasSubscribed()) {
                            ready.complete(null);
                            return;
                        }
                        if (value.hasPatch()) {
                            var ops = new ArrayList<RdfPatchOperation>();
                            for (RDF_Patch_Row row : value.getPatch().getRowList()) {
                                RdfPatchOperation decoded = PbRdfCodec.fromPbPatchRow(row);
                                if (decoded != null) {
                                    ops.add(decoded);
                                }
                            }
                            if (!ops.isEmpty()) {
                                subscriber.accept(List.copyOf(ops));
                            }
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        if (!ready.isDone()) {
                            ready.completeExceptionally(t);
                        }
                    }

                    @Override
                    public void onCompleted() {
                        if (!ready.isDone()) {
                            ready.complete(null);
                        }
                    }
                }));
        awaitFuture(ready, Cancellation.NONE);
        return () -> {
            ClientCallStreamObserver<SubscribePatchesRequest> stream = callRef.get();
            if (stream != null) {
                stream.cancel("Subscription closed", null);
            }
            subCtx.cancel(null);
        };
    }

    <T> T awaitFuture(CompletableFuture<T> future, Cancellation cancellation) {
        long deadlineNanos = System.nanoTime() + callDeadline.toNanos();
        while (true) {
            cancellation.check();
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMs <= 0) {
                future.cancel(true);
                throw new GraphProviderException(
                        Status.Code.DEADLINE_EXCEEDED, "Remote graph provider call timed out");
            }
            try {
                return future.get(Math.min(50L, remainingMs), TimeUnit.MILLISECONDS);
            } catch (TimeoutException waiting) {
                // Re-check cancellation token while awaiting gRPC completion.
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                future.cancel(true);
                throw GraphProviderException.cancelled("Remote graph provider call interrupted", ie);
            } catch (ExecutionException ee) {
                throw translateThrowable(ee.getCause());
            }
        }
    }

    RdfDatasetServiceGrpc.RdfDatasetServiceStub asyncWithDeadline() {
        return asyncStub.withDeadlineAfter(callDeadline.toNanos(), TimeUnit.NANOSECONDS);
    }

    static <T> StreamObserver<T> completingObserver(CompletableFuture<T> future) {
        return new StreamObserver<>() {
            private T value;

            @Override
            public void onNext(T next) {
                this.value = next;
            }

            @Override
            public void onError(Throwable t) {
                future.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                future.complete(value);
            }
        };
    }

    static GraphProviderException translateThrowable(Throwable t) {
        if (t instanceof GraphProviderException gpe) {
            return gpe;
        }
        if (t instanceof StatusRuntimeException sre) {
            return GraphProviderException.fromGrpc(sre);
        }
        Status status = Status.fromThrowable(t);
        if (status.getCode() != Status.Code.UNKNOWN) {
            return new GraphProviderException(
                    status.getCode(),
                    status.getDescription() != null ? status.getDescription() : status.getCode().name(),
                    t);
        }
        return new GraphProviderException(Status.Code.INTERNAL, "Remote provider failure", t);
    }

    private TransactionResponse awaitTxnResponse(
            BlockingQueue<Object> queue,
            TransactionCommand expected,
            Cancellation cancellation) {
        long deadlineNanos = System.nanoTime() + callDeadline.toNanos();
        while (true) {
            cancellation.check();
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMs <= 0) {
                throw new GraphProviderException(
                        Status.Code.DEADLINE_EXCEEDED, "Timed out awaiting Transaction " + expected);
            }
            try {
                Object item = queue.poll(Math.min(50L, remainingMs), TimeUnit.MILLISECONDS);
                if (item == null) {
                    continue;
                }
                if (item instanceof Throwable t) {
                    throw translateThrowable(t);
                }
                TransactionResponse resp = (TransactionResponse) item;
                if (resp.getCommand() != expected) {
                    throw GraphProviderException.failedPrecondition(
                            "Expected " + expected + " on Transaction stream, got " + resp.getCommand());
                }
                return resp;
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw GraphProviderException.cancelled("Transaction interrupted", ie);
            }
        }
    }
}
