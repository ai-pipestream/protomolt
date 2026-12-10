package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteDisposition;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryResponse;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteUpdateRequest;
import ai.protomolt.proto.graph.spi.jena.v1.PromoteMode;
import ai.protomolt.proto.graph.spi.jena.v1.SelectRowBatch;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionCommand;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionRequest;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionType;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfHeader;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_DataTuple;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_PrefixDecl;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Stream;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_StreamRow;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Term;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_UNDEF;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Var;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_VarTuple;
import ai.protomolt.proto.graph.v1.GraphCapability;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.jena.query.TxnType;
import org.apache.jena.sparql.core.Transactional.Promote;

/**
 * Package-private remote transaction lifecycle and wire-encoding helpers for
 * {@link JenaGrpcDatasetService}.
 */
final class JenaGrpcServerSessions implements AutoCloseable {
    private final JenaGraphProvider provider;
    private final SparqlVisibilityResolver visibilityResolver;
    private final Map<String, RemoteTxnWorker> activeTransactions = new ConcurrentHashMap<>();

    JenaGrpcServerSessions(JenaGraphProvider provider, SparqlVisibilityResolver visibilityResolver) {
        this.provider = provider;
        this.visibilityResolver = visibilityResolver;
    }

    <T> T runInOptionalTxn(String txnId, Callable<T> action) throws Exception {
        if (txnId == null || txnId.isEmpty()) {
            return action.call();
        }
        RemoteTxnWorker worker = activeTransactions.get(txnId);
        if (worker == null) {
            throw GraphProviderException.failedPrecondition(
                    "Unknown or expired remote transaction: " + txnId);
        }
        return worker.call(action);
    }

    StreamObserver<TransactionRequest> openTransactionStream(
            StreamObserver<TransactionResponse> responseObserver) {
        return new StreamObserver<>() {
            private String boundTxnId;
            private RemoteTxnWorker worker;

            {
                if (responseObserver instanceof ServerCallStreamObserver<TransactionResponse> scso) {
                    scso.setOnCancelHandler(this::abortBound);
                }
            }

            @Override
            public synchronized void onNext(TransactionRequest request) {
                try {
                    GraphCapabilityGuards.requireCapability(
                            provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS);
                    switch (request.getCommand()) {
                        case TRANSACTION_COMMAND_BEGIN -> {
                            if (worker != null) {
                                throw GraphProviderException.failedPrecondition(
                                        "Transaction already active on this stream");
                            }
                            String id = UUID.randomUUID().toString();
                            RemoteTxnWorker created = new RemoteTxnWorker(
                                    provider, decodeTxnType(request.getTxnType()));
                            activeTransactions.put(id, created);
                            boundTxnId = id;
                            worker = created;
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_BEGIN)
                                    .setTxnId(id)
                                    .build());
                        }
                        case TRANSACTION_COMMAND_PROMOTE -> {
                            RemoteTxnWorker active = requireActive();
                            Promote mode = request.getPromoteMode() == PromoteMode.PROMOTE_MODE_READ_COMMITTED
                                    ? Promote.READ_COMMITTED
                                    : Promote.ISOLATED;
                            boolean promoted = active.call(
                                    () -> provider.dataset().asDatasetGraph().promote(mode));
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_PROMOTE)
                                    .setTxnId(boundTxnId)
                                    .setPromoted(promoted)
                                    .build());
                        }
                        case TRANSACTION_COMMAND_COMMIT -> {
                            String committedId = boundTxnId;
                            RemoteTxnWorker active = requireActive();
                            detachBound();
                            active.commitAndClose();
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_COMMIT)
                                    .setTxnId(committedId)
                                    .build());
                            responseObserver.onCompleted();
                        }
                        case TRANSACTION_COMMAND_ABORT -> {
                            String abortedId = boundTxnId;
                            requireActive();
                            abortBound();
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_ABORT)
                                    .setTxnId(abortedId)
                                    .build());
                            responseObserver.onCompleted();
                        }
                        case TRANSACTION_COMMAND_END -> {
                            String endedId = boundTxnId == null ? "" : boundTxnId;
                            abortBound();
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_END)
                                    .setTxnId(endedId)
                                    .build());
                            responseObserver.onCompleted();
                        }
                        default -> throw GraphProviderException.invalidArgument(
                                "Unsupported transaction command: " + request.getCommand(), null);
                    }
                } catch (Throwable ex) {
                    abortBound();
                    responseObserver.onError(toGrpcError(ex));
                }
            }

            @Override
            public synchronized void onError(Throwable t) {
                abortBound();
            }

            @Override
            public synchronized void onCompleted() {
                abortBound();
                responseObserver.onCompleted();
            }

            private RemoteTxnWorker requireActive() {
                if (worker == null || boundTxnId == null) {
                    throw GraphProviderException.failedPrecondition("No active transaction on stream");
                }
                return worker;
            }

            private void detachBound() {
                if (boundTxnId != null) {
                    activeTransactions.remove(boundTxnId, worker);
                }
                boundTxnId = null;
                worker = null;
            }

            private synchronized void abortBound() {
                RemoteTxnWorker w = worker;
                detachBound();
                if (w != null) {
                    w.abortAndClose();
                }
            }
        };
    }

    void emitStreamResult(
            GraphReadResult result,
            StreamObserver<StreamRdfResponse> responseObserver,
            Cancellation cancellation) {
        int batchLimit = provider.capabilities().getMaxRowsPerBatch();
        var batch = new ArrayList<RDF_StreamRow>(Math.min(batchLimit, 64));
        for (var entry : result.prefixes().entrySet()) {
            batch.add(RDF_StreamRow.newBuilder()
                    .setPrefixDecl(RDF_PrefixDecl.newBuilder()
                            .setPrefix(entry.getKey())
                            .setUri(entry.getValue()))
                    .build());
            if (batch.size() >= batchLimit) {
                flushStreamBatch(batch, responseObserver, cancellation);
            }
        }
        for (RdfTriple triple : result.triples()) {
            batch.add(RDF_StreamRow.newBuilder()
                    .setTriple(PbRdfCodec.toPbTriple(triple))
                    .build());
            if (batch.size() >= batchLimit) {
                flushStreamBatch(batch, responseObserver, cancellation);
            }
        }
        for (RdfQuad quad : result.quads()) {
            batch.add(RDF_StreamRow.newBuilder()
                    .setQuad(PbRdfCodec.toPbQuad(quad))
                    .build());
            if (batch.size() >= batchLimit) {
                flushStreamBatch(batch, responseObserver, cancellation);
            }
        }
        if (!batch.isEmpty()) {
            flushStreamBatch(batch, responseObserver, cancellation);
        }
    }

    void emitQueryResult(
            SparqlQueryResult result,
            StreamObserver<ExecuteQueryResponse> responseObserver,
            Cancellation cancellation) {
        int batchLimit = provider.capabilities().getMaxRowsPerBatch();
        switch (result) {
            case SparqlQueryResult.Select select -> {
                RDF_VarTuple.Builder header = RDF_VarTuple.newBuilder();
                for (String varName : select.variables()) {
                    header.addVars(RDF_Var.newBuilder().setName(varName));
                }
                responseObserver.onNext(
                        ExecuteQueryResponse.newBuilder().setSelectHeader(header).build());
                var rowBatch = new ArrayList<RDF_DataTuple>(Math.min(batchLimit, 64));
                for (Map<String, RdfTerm> row : select.rows()) {
                    cancellation.check();
                    RDF_DataTuple.Builder tuple = RDF_DataTuple.newBuilder();
                    for (String varName : select.variables()) {
                        RdfTerm val = row.get(varName);
                        tuple.addRow(val == null
                                ? RDF_Term.newBuilder()
                                        .setUndefined(RDF_UNDEF.getDefaultInstance())
                                        .build()
                                : PbRdfCodec.toPbTerm(val));
                    }
                    rowBatch.add(tuple.build());
                    if (rowBatch.size() >= batchLimit) {
                        flushSelectRows(rowBatch, responseObserver);
                    }
                }
                if (!rowBatch.isEmpty()) {
                    flushSelectRows(rowBatch, responseObserver);
                }
            }
            case SparqlQueryResult.Ask ask -> responseObserver.onNext(
                    ExecuteQueryResponse.newBuilder().setAskResult(ask.answer()).build());
            case SparqlQueryResult.Construct construct -> {
                RDF_Stream.Builder stream = RDF_Stream.newBuilder();
                for (var prefix : construct.prefixes().entrySet()) {
                    stream.addRow(RDF_StreamRow.newBuilder()
                            .setPrefixDecl(RDF_PrefixDecl.newBuilder()
                                    .setPrefix(prefix.getKey())
                                    .setUri(prefix.getValue())));
                    if (stream.getRowCount() >= batchLimit) {
                        responseObserver.onNext(
                                ExecuteQueryResponse.newBuilder().setRdfBatch(stream.build()).build());
                        stream = RDF_Stream.newBuilder();
                    }
                }
                for (RdfTriple triple : construct.triples()) {
                    cancellation.check();
                    stream.addRow(RDF_StreamRow.newBuilder()
                            .setTriple(PbRdfCodec.toPbTriple(triple)));
                    if (stream.getRowCount() >= batchLimit) {
                        responseObserver.onNext(
                                ExecuteQueryResponse.newBuilder().setRdfBatch(stream.build()).build());
                        stream = RDF_Stream.newBuilder();
                    }
                }
                if (stream.getRowCount() > 0) {
                    responseObserver.onNext(
                            ExecuteQueryResponse.newBuilder().setRdfBatch(stream.build()).build());
                }
            }
        }
    }

    SparqlQueryCall decodeQueryCall(ExecuteQueryRequest request, Context callContext) {
        Set<String> rawPermitted = visibilityResolver.visibleNamedGraphs(callContext);
        if (rawPermitted == null) {
            throw GraphProviderException.permissionDenied(
                    "No server-side SPARQL visibility policy for caller");
        }
        var permitted = new LinkedHashSet<String>();
        for (String uri : rawPermitted) {
            if (uri != null && !uri.isEmpty() && !SparqlDatasetAuthorizer.isInternalControlGraph(uri)) {
                permitted.add(uri);
            }
        }

        var defaultGraphs = new LinkedHashSet<String>();
        boolean sawSentinel = false;
        for (String uri : request.getDefaultGraphUrisList()) {
            if (SparqlDatasetAuthorizer.EMPTY_RESTRICTION_SENTINEL.equals(uri)) {
                sawSentinel = true;
            } else {
                requireServerPermitted(uri, permitted, "default_graph_uri");
                defaultGraphs.add(uri);
            }
        }
        var namedGraphs = new LinkedHashSet<String>();
        for (String uri : request.getNamedGraphUrisList()) {
            if (SparqlDatasetAuthorizer.EMPTY_RESTRICTION_SENTINEL.equals(uri)) {
                sawSentinel = true;
            } else {
                requireServerPermitted(uri, permitted, "named_graph_uri");
                namedGraphs.add(uri);
            }
        }
        if (!sawSentinel && defaultGraphs.isEmpty() && namedGraphs.isEmpty()) {
            defaultGraphs.addAll(permitted);
            namedGraphs.addAll(permitted);
        }
        return new SparqlQueryCall(
                request.getQuery(),
                request.getBaseUri().isEmpty() ? null : request.getBaseUri(),
                SparqlDatasetRestriction.scoped(defaultGraphs, namedGraphs));
    }

    private static void requireServerPermitted(String uri, Set<String> permitted, String field) {
        if (SparqlDatasetAuthorizer.isInternalControlGraph(uri) || !permitted.contains(uri)) {
            throw GraphProviderException.permissionDenied(
                    "Unauthorized graph URI in " + field + ": " + uri);
        }
    }

    static SparqlUpdateCall toUpdateCall(ExecuteUpdateRequest req) {
        return new SparqlUpdateCall(
                req.getUpdate(),
                req.getBaseUri().isEmpty() ? null : req.getBaseUri(),
                req.getUsingGraphUrisList(),
                req.getUsingNamedGraphUrisList());
    }

    static GraphReadSelection decodeReadSelection(StreamRdfRequest request) {
        return switch (request.getSelectorCase()) {
            case GRAPH -> {
                GraphTargetSpec target = PbRdfCodec.fromPbGraphTarget(request.getGraph());
                yield new GraphReadSelection.TargetGraph(target, !target.isDefaultGraph());
            }
            case QUAD_PATTERN -> {
                var q = request.getQuadPattern();
                yield new GraphReadSelection.QuadPattern(
                        q.hasG() ? PbRdfCodec.fromPbTerm(q.getG(), Map.of()) : null,
                        q.hasS() ? PbRdfCodec.fromPbTerm(q.getS(), Map.of()) : null,
                        q.hasP() ? PbRdfCodec.fromPbTerm(q.getP(), Map.of()) : null,
                        q.hasO() ? PbRdfCodec.fromPbTerm(q.getO(), Map.of()) : null);
            }
            case ENTIRE_DATASET, SELECTOR_NOT_SET -> new GraphReadSelection.EntireDataset();
        };
    }

    static GraphWriteCommand buildWriteCommand(
            WriteRdfHeader header, List<RdfTriple> triples, List<RdfQuad> quads) {
        GraphWriteDisposition disp = header == null
                ? GraphWriteDisposition.APPEND
                : switch (header.getDisposition()) {
                    case WRITE_DISPOSITION_REPLACE -> GraphWriteDisposition.REPLACE;
                    case WRITE_DISPOSITION_CLEAR -> GraphWriteDisposition.CLEAR;
                    default -> GraphWriteDisposition.APPEND;
                };
        boolean targetGraph = header != null && header.getTargetCase() == WriteRdfHeader.TargetCase.GRAPH;
        if (targetGraph) {
            return new GraphWriteCommand(
                    PbRdfCodec.fromPbGraphTarget(header.getGraph()),
                    false,
                    disp,
                    triples,
                    List.of());
        }
        return new GraphWriteCommand(null, true, disp, List.of(), quads);
    }

    static StatusRuntimeException toGrpcError(Throwable ex) {
        if (ex instanceof StatusRuntimeException sre) {
            return sre;
        }
        if (ex instanceof GraphProviderException gpe) {
            return gpe.toStatusRuntimeException();
        }
        if (ex instanceof IllegalArgumentException iae) {
            return Status.INVALID_ARGUMENT.withDescription(iae.getMessage()).withCause(iae).asRuntimeException();
        }
        return Status.INTERNAL
                .withDescription(ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName())
                .withCause(ex)
                .asRuntimeException();
    }

    @Override
    public void close() {
        for (String id : new ArrayList<>(activeTransactions.keySet())) {
            RemoteTxnWorker worker = activeTransactions.remove(id);
            if (worker != null) {
                worker.abortAndClose();
            }
        }
    }

    private static void flushStreamBatch(
            List<RDF_StreamRow> batch,
            StreamObserver<StreamRdfResponse> observer,
            Cancellation cancellation) {
        cancellation.check();
        observer.onNext(StreamRdfResponse.newBuilder().addAllRows(batch).build());
        batch.clear();
    }

    private static void flushSelectRows(
            List<RDF_DataTuple> batch, StreamObserver<ExecuteQueryResponse> observer) {
        observer.onNext(ExecuteQueryResponse.newBuilder()
                .setSelectRows(SelectRowBatch.newBuilder().addAllRows(batch))
                .build());
        batch.clear();
    }

    private static TxnType decodeTxnType(TransactionType protoType) {
        return switch (protoType) {
            case TRANSACTION_TYPE_READ -> TxnType.READ;
            case TRANSACTION_TYPE_READ_PROMOTE -> TxnType.READ_PROMOTE;
            case TRANSACTION_TYPE_READ_COMMITTED_PROMOTE -> TxnType.READ_COMMITTED_PROMOTE;
            default -> TxnType.WRITE;
        };
    }

    private static final class RemoteTxnWorker {
        private final JenaGraphProvider provider;
        private final ExecutorService executor;
        private final AtomicBoolean closed = new AtomicBoolean();

        private RemoteTxnWorker(JenaGraphProvider provider, TxnType txnType) throws Exception {
            this.provider = provider;
            this.executor = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "protomolt-jena-grpc-txn");
                t.setDaemon(true);
                return t;
            });
            try {
                call(() -> {
                    provider.dataset().begin(txnType);
                    return null;
                });
            } catch (Exception ex) {
                executor.shutdownNow();
                throw ex;
            }
        }

        private <T> T call(Callable<T> task) throws Exception {
            try {
                return executor.submit(task).get();
            } catch (ExecutionException ee) {
                Throwable cause = ee.getCause();
                if (cause instanceof Exception e) {
                    throw e;
                }
                if (cause instanceof Error err) {
                    throw err;
                }
                throw new RuntimeException(cause);
            }
        }

        private void commitAndClose() throws Exception {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            try {
                call(() -> {
                    provider.dataset().commit();
                    provider.dataset().end();
                    return null;
                });
            } finally {
                executor.shutdownNow();
            }
        }

        private void abortAndClose() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            try {
                executor.submit(() -> {
                    try {
                        if (provider.dataset().isInTransaction()) {
                            provider.dataset().abort();
                        }
                    } finally {
                        if (provider.dataset().isInTransaction()) {
                            provider.dataset().end();
                        }
                    }
                    return null;
                }).get();
            } catch (Exception ignored) {
                // Best-effort abort during disconnect or shutdown.
            } finally {
                executor.shutdownNow();
            }
        }
    }
}
