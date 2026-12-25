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
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.jena.query.TxnType;
import org.apache.jena.sparql.core.Transactional.Promote;

/**
 * Package-private remote transaction lifecycle and wire-encoding helpers for
 * {@link JenaGrpcDatasetService}.
 */
final class JenaGrpcServerSessions implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(JenaGrpcServerSessions.class.getName());

    private final JenaGraphProvider provider;
    private final SparqlVisibilityResolver visibilityResolver;
    private final Duration transactionIdleLease;
    private final Map<String, RemoteTxnWorker> activeTransactions = new ConcurrentHashMap<>();
    private final ScheduledExecutorService leaseTimer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "protomolt-jena-grpc-txn-lease");
        t.setDaemon(true);
        return t;
    });

    JenaGrpcServerSessions(
            JenaGraphProvider provider,
            SparqlVisibilityResolver visibilityResolver,
            Duration transactionIdleLease) {
        this.provider = provider;
        this.visibilityResolver = visibilityResolver;
        this.transactionIdleLease = transactionIdleLease;
    }

    <T> T runInOptionalTxn(String txnId, Callable<T> action) throws Exception {
        if (txnId == null || txnId.isEmpty()) {
            return Thread.currentThread().isVirtual() ? onPlatformThread(action) : action.call();
        }
        RemoteTxnWorker worker = activeTransactions.get(txnId);
        if (worker == null) {
            throw GraphProviderException.failedPrecondition(
                    "Unknown or expired remote transaction: " + txnId);
        }
        return worker.call(action);
    }

    /**
     * A query that computes does not leave the processor of its virtual thread. With one on each
     * processor, the server would not even learn that their callers have gone.
     */
    private static <T> T onPlatformThread(Callable<T> action) throws Exception {
        var work = new FutureTask<>(Context.current().wrap(action));
        Thread.ofPlatform().daemon().name("protomolt-jena-grpc-call").start(work);
        try {
            return RemoteTxnWorker.resultOf(work);
        } catch (InterruptedException interrupted) {
            work.cancel(true);
            Thread.currentThread().interrupt();
            throw GraphProviderException.cancelled("Graph provider operation interrupted", interrupted);
        }
    }

    StreamObserver<TransactionRequest> openTransactionStream(
            StreamObserver<TransactionResponse> responseObserver) {
        return new StreamObserver<>() {
            private final Cancellation caller = JenaGrpcDatasetService.observerCancellation(responseObserver);
            private String boundTxnId;
            private RemoteTxnWorker worker;
            private boolean finished;

            {
                if (responseObserver instanceof ServerCallStreamObserver<TransactionResponse> scso) {
                    scso.setOnCancelHandler(this::abortOnDisconnect);
                }
            }

            @Override
            public synchronized void onNext(TransactionRequest request) {
                if (finished) {
                    return;
                }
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
                                    provider, decodeTxnType(request.getTxnType()), caller);
                            activeTransactions.put(id, created);
                            boundTxnId = id;
                            worker = created;
                            scheduleLeaseCheck(created, transactionIdleLease.toNanos());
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
                            boolean promoted = active.promote(mode, caller);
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
                            // Aborts and ends on the transaction thread itself when the commit fails.
                            active.commitAndClose();
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_COMMIT)
                                    .setTxnId(committedId)
                                    .build());
                            finish();
                        }
                        case TRANSACTION_COMMAND_ABORT -> {
                            String abortedId = boundTxnId;
                            requireActive();
                            // Acknowledged only once abort and end succeeded: the client takes the
                            // reply as proof that the writer was released.
                            abortBound();
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_ABORT)
                                    .setTxnId(abortedId)
                                    .build());
                            finish();
                        }
                        case TRANSACTION_COMMAND_END -> {
                            String endedId = boundTxnId == null ? "" : boundTxnId;
                            abortBound();
                            responseObserver.onNext(TransactionResponse.newBuilder()
                                    .setCommand(TransactionCommand.TRANSACTION_COMMAND_END)
                                    .setTxnId(endedId)
                                    .build());
                            finish();
                        }
                        default -> throw GraphProviderException.invalidArgument(
                                "Unsupported transaction command: " + request.getCommand(), null);
                    }
                } catch (Throwable ex) {
                    try {
                        abortBound();
                    } catch (Exception cleanup) {
                        ex.addSuppressed(cleanup);
                    }
                    fail(toGrpcError(ex));
                }
            }

            @Override
            public synchronized void onError(Throwable t) {
                finished = true;
                abortOnDisconnect();
            }

            @Override
            public synchronized void onCompleted() {
                if (finished) {
                    return;
                }
                try {
                    abortBound();
                    finish();
                } catch (Exception ex) {
                    fail(toGrpcError(ex));
                }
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

            private synchronized void abortBound() throws Exception {
                RemoteTxnWorker w = worker;
                detachBound();
                if (w != null) {
                    w.abortAndClose();
                }
            }

            /** No caller is left to report to, so a failed release is logged rather than dropped. */
            private synchronized void abortOnDisconnect() {
                String id = boundTxnId;
                try {
                    abortBound();
                } catch (Exception ex) {
                    LOG.log(System.Logger.Level.WARNING,
                            "Remote transaction " + id + " could not be aborted after its stream ended", ex);
                }
            }

            private void scheduleLeaseCheck(RemoteTxnWorker leased, long delayNanos) {
                leaseTimer.schedule(() -> expireIfIdle(leased), delayNanos, TimeUnit.NANOSECONDS);
            }

            /**
             * Aborts a transaction no command or bound call has used for the idle lease, so a
             * stream that stops sending cannot hold the dataset's single writer.
             */
            private synchronized void expireIfIdle(RemoteTxnWorker leased) {
                if (worker != leased || finished) {
                    return;
                }
                long idle = leased.idleNanos();
                long lease = transactionIdleLease.toNanos();
                if (idle < lease) {
                    scheduleLeaseCheck(leased, lease - idle);
                    return;
                }
                String id = boundTxnId;
                StatusRuntimeException expired = Status.ABORTED
                        .withDescription("Remote transaction " + id + " was idle for longer than its "
                                + transactionIdleLease + " lease and was aborted")
                        .asRuntimeException();
                try {
                    abortBound();
                } catch (Exception ex) {
                    expired.addSuppressed(ex);
                    LOG.log(System.Logger.Level.WARNING,
                            "Remote transaction " + id + " could not be aborted after its lease expired", ex);
                }
                fail(expired);
            }

            private void finish() {
                finished = true;
                responseObserver.onCompleted();
            }

            private void fail(StatusRuntimeException error) {
                if (!finished) {
                    finished = true;
                    responseObserver.onError(error);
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
        Set<String> permitted = permittedGraphs(callContext);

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

    /**
     * Restricts a {@code StreamRdf} selection of a caller that is not the trusted projector to
     * the graphs {@link SparqlVisibilityResolver} permits it: a named graph it may see, or a quad
     * pattern that binds such a graph. The whole dataset, the default graph and any pattern that
     * leaves the graph open are refused, as is the internal control graph.
     */
    GraphReadSelection scopeReadSelection(GraphReadSelection selection, Context callContext) {
        Set<String> permitted = permittedGraphs(callContext);
        return switch (selection) {
            case GraphReadSelection.TargetGraph target -> {
                if (target.target().isDefaultGraph()) {
                    throw GraphProviderException.permissionDenied(
                            "StreamRdf of the default graph is reserved for the trusted projector");
                }
                requireServerPermitted(graphIri(target.target().graphName()), permitted, "StreamRdf graph");
                yield target;
            }
            case GraphReadSelection.QuadPattern pattern -> {
                if (pattern.graph() == null) {
                    throw GraphProviderException.permissionDenied(
                            "A StreamRdf quad pattern must bind a graph the caller may read");
                }
                requireServerPermitted(graphIri(pattern.graph()), permitted, "StreamRdf quad pattern graph");
                yield pattern;
            }
            case GraphReadSelection.EntireDataset ignored -> throw GraphProviderException.permissionDenied(
                    "StreamRdf of the entire dataset is reserved for the trusted projector");
        };
    }

    private Set<String> permittedGraphs(Context callContext) {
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
        return permitted;
    }

    private static String graphIri(RdfTerm graph) {
        if (graph instanceof RdfTerm.Iri iri) {
            return iri.iri();
        }
        throw GraphProviderException.permissionDenied("A caller-scoped read must name its graph by IRI");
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
        leaseTimer.shutdownNow();
        IllegalStateException failures = null;
        for (String id : new ArrayList<>(activeTransactions.keySet())) {
            RemoteTxnWorker worker = activeTransactions.remove(id);
            if (worker == null) {
                continue;
            }
            try {
                worker.abortAndClose();
            } catch (Exception ex) {
                if (failures == null) {
                    failures = new IllegalStateException(
                            "Remote transactions could not be aborted while closing the service");
                }
                failures.addSuppressed(ex);
            }
        }
        if (failures != null) {
            throw failures;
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
}
