package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteSummary;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.jena.v1.ApplyPatchRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ApplyPatchResponse;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryResponse;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteUpdateRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteUpdateResponse;
import ai.protomolt.proto.graph.spi.jena.v1.QueryResultForm;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfResponse;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesRequest;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionRequest;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionResponse;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfHeader;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfResponse;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.PatchTxn;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Patch;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Patch_Row;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Stream;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_StreamRow;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import io.grpc.BindableService;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Wire-compatible {@code org.apache.jena.grpc.v1.RdfDatasetService} gRPC server backed by
 * a local or TDB2 {@link JenaGraphProvider}. Implements W3C SPARQL Protocol and Graph Store
 * Protocol parity over {@code PB_RDF} wire messages with connection-bound transactions.
 * <p>
 * Two kinds of caller share one binding. Query callers get {@code ExecuteQuery} and
 * {@code StreamRdf} restricted to the graphs {@link SparqlVisibilityResolver} permits them.
 * The control plane ({@code WriteRdf}, {@code ExecuteUpdate}, {@code ApplyPatch},
 * {@code Transaction}, {@code SubscribePatches}, unrestricted {@code StreamRdf}, and any read
 * inside a remote transaction) is reserved for calls {@link GraphControlPlaneAuthorizer}
 * trusts; every other call gets {@code PERMISSION_DENIED}. Both default to fail closed.
 * A remote transaction that no command or bound call uses for the idle lease is aborted.
 */
public final class JenaGrpcDatasetService implements BindableService, AutoCloseable {

    /** Request header key carrying an active remote transaction identifier. */
    public static final Metadata.Key<String> META_TXN_ID =
            Metadata.Key.of("x-jena-txn-id", Metadata.ASCII_STRING_MARSHALLER);

    /** Idle lease of a remote transaction when none is given. */
    public static final Duration DEFAULT_TRANSACTION_IDLE_LEASE = Duration.ofSeconds(30);

    private static final Context.Key<String> CTX_TXN_ID = Context.key("jena-txn-id");

    private final JenaGraphProvider provider;
    private final JenaGrpcServerSessions sessions;
    private final GraphControlPlaneAuthorizer controlPlane;
    private final ServiceImpl serviceImpl = new ServiceImpl();

    /**
     * Wraps {@code provider} fail closed: no graphs visible to queries and no control plane,
     * until {@link SparqlVisibilityResolver} and {@link GraphControlPlaneAuthorizer} are given.
     */
    public JenaGrpcDatasetService(JenaGraphProvider provider) {
        this(provider, SparqlVisibilityResolver.failClosed(), GraphControlPlaneAuthorizer.denyAll());
    }

    /**
     * Wraps {@code provider} for query callers only: server-side SPARQL and {@code StreamRdf}
     * graph visibility via {@code visibilityResolver}, and no control plane.
     */
    public JenaGrpcDatasetService(
            JenaGraphProvider provider, SparqlVisibilityResolver visibilityResolver) {
        this(provider, visibilityResolver, GraphControlPlaneAuthorizer.denyAll());
    }

    /**
     * Wraps {@code provider} with query visibility via {@code visibilityResolver} and the
     * control plane open to calls {@code controlPlane} trusts, with the default idle lease.
     */
    public JenaGrpcDatasetService(
            JenaGraphProvider provider,
            SparqlVisibilityResolver visibilityResolver,
            GraphControlPlaneAuthorizer controlPlane) {
        this(provider, visibilityResolver, controlPlane, DEFAULT_TRANSACTION_IDLE_LEASE);
    }

    /**
     * Wraps {@code provider} as above, aborting a remote transaction idle for longer than
     * {@code transactionIdleLease}.
     */
    public JenaGrpcDatasetService(
            JenaGraphProvider provider,
            SparqlVisibilityResolver visibilityResolver,
            GraphControlPlaneAuthorizer controlPlane,
            Duration transactionIdleLease) {
        this.provider = Objects.requireNonNull(provider, "provider");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        Objects.requireNonNull(transactionIdleLease, "transactionIdleLease");
        if (transactionIdleLease.isZero() || transactionIdleLease.isNegative()) {
            throw new IllegalArgumentException("transactionIdleLease must be positive");
        }
        this.sessions = new JenaGrpcServerSessions(
                provider,
                Objects.requireNonNull(visibilityResolver, "visibilityResolver"),
                transactionIdleLease);
    }

    @Override
    public ServerServiceDefinition bindService() {
        ServerInterceptor txnHeaderInterceptor = new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call,
                    Metadata headers,
                    ServerCallHandler<ReqT, RespT> next) {
                Context ctx = Context.current();
                String txnId = headers.get(META_TXN_ID);
                if (txnId != null && !txnId.isEmpty()) {
                    ctx = ctx.withValue(CTX_TXN_ID, txnId);
                }
                return Contexts.interceptCall(ctx, call, headers, next);
            }
        };
        return ServerInterceptors.intercept(serviceImpl.bindService(), txnHeaderInterceptor);
    }

    @Override
    public void close() {
        sessions.close();
    }

    private final class ServiceImpl extends RdfDatasetServiceGrpc.RdfDatasetServiceImplBase {

        @Override
        public void streamRdf(
                StreamRdfRequest request, StreamObserver<StreamRdfResponse> responseObserver) {
            Cancellation cancellation = observerCancellation(responseObserver);
            try {
                Context callContext = Context.current();
                GraphReadSelection decoded = JenaGrpcServerSessions.decodeReadSelection(request);
                String txnId = resolveTxnId(request.getTxnId());
                boolean trusted = controlPlane.isTrusted(callContext);
                if (!trusted) {
                    requireNoTransaction(txnId, "StreamRdf");
                }
                GraphReadSelection selection = trusted
                        ? decoded
                        : sessions.scopeReadSelection(decoded, callContext);
                GraphReadResult result = sessions.runInOptionalTxn(
                        txnId, () -> provider.readGraph(selection, cancellation));
                sessions.emitStreamResult(result, responseObserver, cancellation);
                responseObserver.onCompleted();
            } catch (Throwable ex) {
                responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
            }
        }

        @Override
        public StreamObserver<WriteRdfRequest> writeRdf(
                StreamObserver<WriteRdfResponse> responseObserver) {
            if (!controlPlaneAllowed("WriteRdf", responseObserver)) {
                return discarding();
            }
            String metadataTxnId = CTX_TXN_ID.get();
            GraphProviderCapabilities caps = provider.capabilities();
            return new StreamObserver<>() {
                private final AtomicBoolean closed = new AtomicBoolean();
                private final Map<String, String> prefixes = new LinkedHashMap<>();
                private final List<RdfTriple> triples = new ArrayList<>();
                private final List<RdfQuad> quads = new ArrayList<>();
                private WriteRdfHeader header;
                private long receivedBytes;
                private long prefixCount;

                @Override
                public void onNext(WriteRdfRequest frame) {
                    if (closed.get()) {
                        return;
                    }
                    try {
                        GraphCapabilityGuards.requireCapability(
                                caps, GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE);
                        receivedBytes += frame.getSerializedSize();
                        GraphCapabilityGuards.requireRequestBudget(caps, receivedBytes);
                        switch (frame.getItemCase()) {
                            case HEADER -> {
                                if (header != null) {
                                    throw GraphProviderException.invalidArgument(
                                            "Duplicate WriteRdfHeader frame", null);
                                }
                                header = frame.getHeader();
                            }
                            case BATCH -> {
                                RDF_Stream batch = frame.getBatch();
                                GraphCapabilityGuards.requireBatchRowBudget(caps, batch.getRowCount());
                                for (RDF_StreamRow row : batch.getRowList()) {
                                    accumulateRow(row);
                                }
                            }
                            case ROW -> accumulateRow(frame.getRow());
                            case ITEM_NOT_SET -> {
                                // Empty batch frame is a no-op.
                            }
                        }
                    } catch (Throwable ex) {
                        if (closed.compareAndSet(false, true)) {
                            responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    closed.set(true);
                }

                @Override
                public void onCompleted() {
                    if (!closed.compareAndSet(false, true)) {
                        return;
                    }
                    try {
                        GraphWriteCommand cmd =
                                JenaGrpcServerSessions.buildWriteCommand(header, triples, quads);
                        String txnId = resolveTxnId(
                                header != null ? header.getTxnId() : null, metadataTxnId);
                        GraphWriteSummary summary = sessions.runInOptionalTxn(
                                txnId, () -> provider.writeGraph(cmd, observerCancellation(responseObserver)));
                        responseObserver.onNext(WriteRdfResponse.newBuilder()
                                .setQuadCount(summary.quadCount())
                                .setPrefixCount(prefixCount)
                                .build());
                        responseObserver.onCompleted();
                    } catch (Throwable ex) {
                        responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
                    }
                }

                private void accumulateRow(RDF_StreamRow row) {
                    switch (row.getRowCase()) {
                        case PREFIXDECL -> {
                            prefixes.put(
                                    row.getPrefixDecl().getPrefix(),
                                    row.getPrefixDecl().getUri());
                            prefixCount++;
                        }
                        case TRIPLE -> triples.add(PbRdfCodec.fromPbTriple(row.getTriple(), prefixes));
                        case QUAD -> quads.add(PbRdfCodec.fromPbQuad(row.getQuad(), prefixes));
                        case BASE, ROW_NOT_SET -> {
                            // Base directive metadata does not emit quads.
                        }
                    }
                }
            };
        }

        @Override
        public void executeQuery(
                ExecuteQueryRequest request, StreamObserver<ExecuteQueryResponse> responseObserver) {
            Cancellation cancellation = observerCancellation(responseObserver);
            try {
                GraphCapabilityGuards.requireRequestBudget(provider.capabilities(), request.getSerializedSize());
                if (request.getResultForm() == QueryResultForm.QUERY_RESULT_FORM_JSON) {
                    throw GraphProviderException.invalidArgument(
                            "QUERY_RESULT_FORM_JSON is forbidden; use binary PB_RDF result frames", null);
                }
                String txnId = resolveTxnId(request.getTxnId());
                Context callContext = Context.current();
                if (!controlPlane.isTrusted(callContext)) {
                    requireNoTransaction(txnId, "ExecuteQuery");
                }
                SparqlQueryResult result = sessions.runInOptionalTxn(
                        txnId,
                        () -> provider.query(sessions.decodeQueryCall(request, callContext), cancellation));
                sessions.emitQueryResult(result, responseObserver, cancellation);
                responseObserver.onCompleted();
            } catch (Throwable ex) {
                responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
            }
        }

        @Override
        public StreamObserver<ExecuteUpdateRequest> executeUpdate(
                StreamObserver<ExecuteUpdateResponse> responseObserver) {
            if (!controlPlaneAllowed("ExecuteUpdate", responseObserver)) {
                return discarding();
            }
            String metadataTxnId = CTX_TXN_ID.get();
            Cancellation cancellation = observerCancellation(responseObserver);
            return new StreamObserver<>() {
                private final AtomicBoolean closed = new AtomicBoolean();
                private final List<ExecuteUpdateRequest> requests = new ArrayList<>();
                private long totalBytes;

                @Override
                public void onNext(ExecuteUpdateRequest req) {
                    if (closed.get()) {
                        return;
                    }
                    try {
                        GraphCapabilityGuards.requireCapability(
                                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE);
                        totalBytes += req.getSerializedSize();
                        GraphCapabilityGuards.requireRequestBudget(provider.capabilities(), totalBytes);
                        requests.add(req);
                    } catch (Throwable ex) {
                        if (closed.compareAndSet(false, true)) {
                            responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    closed.set(true);
                }

                @Override
                public void onCompleted() {
                    if (!closed.compareAndSet(false, true)) {
                        return;
                    }
                    try {
                        String txnId = requests.isEmpty()
                                ? metadataTxnId
                                : resolveTxnId(requests.getFirst().getTxnId(), metadataTxnId);
                        long count = sessions.runInOptionalTxn(txnId, () -> {
                            if (txnId != null) {
                                long n = 0L;
                                for (ExecuteUpdateRequest r : requests) {
                                    provider.update(JenaGrpcServerSessions.toUpdateCall(r), cancellation);
                                    n++;
                                }
                                return n;
                            }
                            return provider.inWriteTransaction(session -> {
                                long n = 0L;
                                for (ExecuteUpdateRequest r : requests) {
                                    session.update(JenaGrpcServerSessions.toUpdateCall(r), cancellation);
                                    n++;
                                }
                                return n;
                            }, cancellation);
                        });
                        responseObserver.onNext(
                                ExecuteUpdateResponse.newBuilder().setUpdateCount(count).build());
                        responseObserver.onCompleted();
                    } catch (Throwable ex) {
                        responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
                    }
                }
            };
        }

        @Override
        public StreamObserver<ApplyPatchRequest> applyPatch(
                StreamObserver<ApplyPatchResponse> responseObserver) {
            if (!controlPlaneAllowed("ApplyPatch", responseObserver)) {
                return discarding();
            }
            String metadataTxnId = CTX_TXN_ID.get();
            return new StreamObserver<>() {
                private final AtomicBoolean closed = new AtomicBoolean();
                private final List<RdfPatchOperation> ops = new ArrayList<>();
                private String reqTxnId;
                private long rawRows;
                private long totalBytes;

                @Override
                public void onNext(ApplyPatchRequest request) {
                    if (closed.get()) {
                        return;
                    }
                    try {
                        GraphCapabilityGuards.requireCapability(
                                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_PATCH_FEED);
                        totalBytes += request.getSerializedSize();
                        GraphCapabilityGuards.requireRequestBudget(provider.capabilities(), totalBytes);
                        GraphCapabilityGuards.requireBatchRowBudget(
                                provider.capabilities(), request.getRowsCount());
                        if (reqTxnId == null && !request.getTxnId().isEmpty()) {
                            reqTxnId = request.getTxnId();
                        }
                        for (RDF_Patch_Row row : request.getRowsList()) {
                            rawRows++;
                            RdfPatchOperation op = PbRdfCodec.fromPbPatchRow(row);
                            if (op != null) {
                                ops.add(op);
                            }
                        }
                    } catch (Throwable ex) {
                        if (closed.compareAndSet(false, true)) {
                            responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    closed.set(true);
                }

                @Override
                public void onCompleted() {
                    if (!closed.compareAndSet(false, true)) {
                        return;
                    }
                    try {
                        String txnId = resolveTxnId(reqTxnId, metadataTxnId);
                        sessions.runInOptionalTxn(txnId, () -> provider.applyPatch(ops, Cancellation.NONE));
                        responseObserver.onNext(
                                ApplyPatchResponse.newBuilder().setRowCount(rawRows).build());
                        responseObserver.onCompleted();
                    } catch (Throwable ex) {
                        responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
                    }
                }
            };
        }

        @Override
        public void subscribePatches(
                SubscribePatchesRequest request,
                StreamObserver<SubscribePatchesResponse> responseObserver) {
            if (!controlPlaneAllowed("SubscribePatches", responseObserver)) {
                return;
            }
            try {
                GraphTargetSpec filter = request.hasGraphFilter()
                        ? PbRdfCodec.fromPbGraphTarget(request.getGraphFilter())
                        : null;
                AutoCloseable subscription = provider.subscribePatches(filter, committedOps -> {
                    RDF_Patch.Builder patch = RDF_Patch.newBuilder();
                    patch.addRow(RDF_Patch_Row.newBuilder().setTxn(PatchTxn.TX));
                    for (RdfPatchOperation op : committedOps) {
                        patch.addRow(PbRdfCodec.toPbPatchRow(op));
                    }
                    patch.addRow(RDF_Patch_Row.newBuilder().setTxn(PatchTxn.TC));
                    synchronized (responseObserver) {
                        responseObserver.onNext(
                                SubscribePatchesResponse.newBuilder().setPatch(patch).build());
                    }
                });
                if (responseObserver instanceof ServerCallStreamObserver<SubscribePatchesResponse> scso) {
                    scso.setOnCancelHandler(() -> {
                        try {
                            subscription.close();
                        } catch (Exception ignored) {
                            // Unsubscribe on client disconnect.
                        }
                    });
                }
                synchronized (responseObserver) {
                    responseObserver.onNext(
                            SubscribePatchesResponse.newBuilder().setSubscribed(true).build());
                }
            } catch (Throwable ex) {
                responseObserver.onError(JenaGrpcServerSessions.toGrpcError(ex));
            }
        }

        @Override
        public StreamObserver<TransactionRequest> transaction(
                StreamObserver<TransactionResponse> responseObserver) {
            if (!controlPlaneAllowed("Transaction", responseObserver)) {
                return discarding();
            }
            return sessions.openTransactionStream(responseObserver);
        }

        /** Fails the call with {@code PERMISSION_DENIED} unless the caller is the trusted projector. */
        private boolean controlPlaneAllowed(String method, StreamObserver<?> responseObserver) {
            if (controlPlane.isTrusted(Context.current())) {
                return true;
            }
            responseObserver.onError(JenaGrpcServerSessions.toGrpcError(GraphProviderException.permissionDenied(
                    "RdfDatasetService." + method + " is reserved for the trusted projector")));
            return false;
        }
    }

    /** Request observer of a call already failed: frames the client still sends are dropped. */
    private static <T> StreamObserver<T> discarding() {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                // The call has already been closed with PERMISSION_DENIED.
            }

            @Override
            public void onError(Throwable t) {
                // The call has already been closed with PERMISSION_DENIED.
            }

            @Override
            public void onCompleted() {
                // The call has already been closed with PERMISSION_DENIED.
            }
        };
    }

    /** A remote transaction belongs to the control plane, so a query caller may not read inside one. */
    private static void requireNoTransaction(String txnId, String method) {
        if (txnId != null && !txnId.isEmpty()) {
            throw GraphProviderException.permissionDenied(
                    "RdfDatasetService." + method + " inside a remote transaction is reserved for the trusted projector");
        }
    }

    private static String resolveTxnId(String requestTxnId) {
        return resolveTxnId(requestTxnId, CTX_TXN_ID.get());
    }

    private static String resolveTxnId(String requestTxnId, String headerTxnId) {
        return (requestTxnId != null && !requestTxnId.isEmpty()) ? requestTxnId : headerTxnId;
    }

    static Cancellation observerCancellation(StreamObserver<?> observer) {
        if (observer instanceof ServerCallStreamObserver<?> scso) {
            return scso::isCancelled;
        }
        return Cancellation.NONE;
    }
}
