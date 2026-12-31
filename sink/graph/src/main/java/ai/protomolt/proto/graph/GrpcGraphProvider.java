package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.SparqlDatasetAuthorizer.AuthorizedQuery;
import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.GraphServiceProfileDiscovery.VerifiedGraphProfile;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteSummary;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryResponse;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteUpdateRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteUpdateResponse;
import ai.protomolt.proto.graph.spi.jena.v1.QueryResultForm;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionType;
import ai.protomolt.proto.graph.spi.jena.v1.WriteDisposition;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfHeader;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfResponse;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_DataTuple;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Quad;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Stream;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_StreamRow;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Term;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Var;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Remote {@link GraphProvider} adapter speaking the binary {@code PB_RDF}
 * {@code org.apache.jena.grpc.v1.RdfDatasetService} protocol over a host-configured gRPC channel.
 * <p>
 * Refuses a query that names a graph outside the caller's restriction before it sends it. Which
 * functions a query may call is up to the server.
 * <p>
 * Never sends or accepts {@code QUERY_RESULT_FORM_JSON}. Streams writes in bounded
 * {@code RDF_Stream} batches and executes repository-aware publication guards, purge fences,
 * and feed checkpoints atomically inside one remote {@code Transaction} stream.
 */
public final class GrpcGraphProvider implements GraphProvider {
    private final GraphProviderCapabilities capabilities;
    private final Channel channel;
    private final boolean closeChannelOnShutdown;
    private final Duration callDeadline;
    private final RdfDatasetServiceGrpc.RdfDatasetServiceBlockingStub blockingStub;
    private final GrpcRemoteTransactionRunner remoteRunner;
    private final CopyOnWriteArrayList<PatchSubscription> openSubscriptions = new CopyOnWriteArrayList<>();
    private volatile boolean closed;

    /** Constructs a remote provider from a verified {@link VerifiedGraphProfile} and channel. */
    public GrpcGraphProvider(
            VerifiedGraphProfile verifiedProfile,
            Channel channel,
            boolean closeChannelOnShutdown,
            Duration callDeadline) {
        this(verifiedProfile.capabilities(), channel, closeChannelOnShutdown, callDeadline);
    }

    /** Constructs a remote provider over {@code channel} with explicit {@code capabilities}. */
    public GrpcGraphProvider(
            GraphProviderCapabilities capabilities,
            Channel channel,
            boolean closeChannelOnShutdown,
            Duration callDeadline) {
        this.capabilities = GraphCapabilityGuards.validateCapabilities(capabilities);
        this.channel = Objects.requireNonNull(channel, "channel");
        this.closeChannelOnShutdown = closeChannelOnShutdown;
        this.callDeadline = Objects.requireNonNull(callDeadline, "callDeadline");
        if (callDeadline.isZero() || callDeadline.isNegative()) {
            throw new IllegalArgumentException("callDeadline must be positive");
        }
        int inboundLimit = (int) Math.min(
                Integer.MAX_VALUE - 65536L,
                Math.max(capabilities.getMaxResponseBytes(), 4L * 1024 * 1024));
        this.blockingStub = RdfDatasetServiceGrpc.newBlockingStub(channel)
                .withMaxInboundMessageSize(inboundLimit + 65536);
        RdfDatasetServiceGrpc.RdfDatasetServiceStub asyncStub = RdfDatasetServiceGrpc.newStub(channel)
                .withMaxInboundMessageSize(inboundLimit + 65536);
        this.remoteRunner = new GrpcRemoteTransactionRunner(this.capabilities, asyncStub, callDeadline);
    }

    @Override
    public GraphProviderCapabilities capabilities() {
        return capabilities;
    }

    @Override
    public GraphReadResult readGraph(GraphReadSelection selection, Cancellation cancellation) {
        return readGraphWithTxn(selection, null, cancellation);
    }

    @Override
    public GraphWriteSummary writeGraph(GraphWriteCommand command, Cancellation cancellation) {
        return writeGraphWithTxn(command, null, cancellation);
    }

    @Override
    public SparqlQueryResult query(SparqlQueryCall call, Cancellation cancellation) {
        return queryWithTxn(call, null, cancellation);
    }

    @Override
    public long update(SparqlUpdateCall call, Cancellation cancellation) {
        return updateWithTxn(call, null, cancellation);
    }

    @Override
    public <T> T inReadTransaction(Function<TransactionSession, T> work, Cancellation cancellation) {
        return remoteRunner.executeTransaction(
                TransactionType.TRANSACTION_TYPE_READ,
                false,
                txnId -> sessionForTxn(txnId, false),
                work,
                cancellation);
    }

    @Override
    public <T> T inWriteTransaction(Function<TransactionSession, T> work, Cancellation cancellation) {
        return remoteRunner.executeTransaction(
                TransactionType.TRANSACTION_TYPE_WRITE,
                true,
                txnId -> sessionForTxn(txnId, true),
                work,
                cancellation);
    }

    @Override
    public long applyPatch(List<RdfPatchOperation> operations, Cancellation cancellation) {
        return remoteRunner.applyPatch(operations, cancellation);
    }

    @Override
    public PatchSubscription subscribePatches(
            GraphTargetSpec graphFilter, Consumer<List<RdfPatchOperation>> subscriber) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_PATCH_FEED);
        var subscription = new GrpcPatchSubscription(Objects.requireNonNull(subscriber, "subscriber"));
        openSubscriptions.add(subscription);
        subscription.completion().whenComplete((ignored, failure) -> openSubscriptions.remove(subscription));
        // Register before checking shutdown so close() also reaches calls awaiting the handshake.
        if (closed) {
            subscription.close();
            throw GraphProviderException.failedPrecondition("Graph provider is closed");
        }
        try {
            remoteRunner.subscribePatches(graphFilter, subscription);
            return subscription;
        } catch (RuntimeException failure) {
            subscription.close();
            throw failure;
        }
    }

    @Override
    public GraphPublicationReceipt publishRevision(PublicationIntent intent, Cancellation cancellation) {
        return JenaPublicationEngine.publishRevision(this, intent, cancellation);
    }

    @Override
    public GraphPublicationReceipt fencePurge(PurgeFenceIntent intent, Cancellation cancellation) {
        return JenaPublicationEngine.fencePurge(this, intent, cancellation);
    }

    @Override
    public boolean isEventProcessed(String eventId) {
        return JenaPublicationEngine.isEventProcessed(this, eventId);
    }

    @Override
    public boolean isPurgeFenced(String documentGuardIri) {
        return JenaPublicationEngine.isPurgeFenced(this, documentGuardIri);
    }

    @Override
    public OptionalLong partitionCheckpoint(String topic, int partition) {
        return JenaPublicationEngine.partitionCheckpoint(this, topic, partition);
    }

    @Override
    public void advancePartitionCheckpoint(String topic, int partition, long nextOffset, Cancellation cancellation) {
        JenaPublicationEngine.advancePartitionCheckpoint(this, topic, partition, nextOffset, cancellation);
    }

    @Override
    public void recordCheckpoint(EventCheckpoint checkpoint, Cancellation cancellation) {
        JenaPublicationEngine.recordCheckpoint(this, checkpoint, cancellation);
    }

    @Override
    public void close() {
        closed = true;
        openSubscriptions.forEach(PatchSubscription::close);
        if (closeChannelOnShutdown && channel instanceof ManagedChannel mc) {
            mc.shutdownNow();
        }
    }

    private TransactionSession sessionForTxn(String activeTxnId, boolean writable) {
        return new TransactionSession() {
            @Override
            public GraphReadResult readGraph(GraphReadSelection sel, Cancellation c) {
                return readGraphWithTxn(sel, activeTxnId, c);
            }

            @Override
            public GraphWriteSummary writeGraph(GraphWriteCommand cmd, Cancellation c) {
                if (!writable) {
                    throw GraphProviderException.failedPrecondition("Cannot write in READ transaction");
                }
                return writeGraphWithTxn(cmd, activeTxnId, c);
            }

            @Override
            public SparqlQueryResult query(SparqlQueryCall q, Cancellation c) {
                return queryWithTxn(q, activeTxnId, c);
            }

            @Override
            public long update(SparqlUpdateCall u, Cancellation c) {
                if (!writable) {
                    throw GraphProviderException.failedPrecondition("Cannot update in READ transaction");
                }
                return updateWithTxn(u, activeTxnId, c);
            }
        };
    }

    private GraphReadResult readGraphWithTxn(
            GraphReadSelection selection, String txnId, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_GRAPH_READ);
        Objects.requireNonNull(selection, "selection");
        Objects.requireNonNull(cancellation, "cancellation").check();

        StreamRdfRequest.Builder req = StreamRdfRequest.newBuilder();
        if (txnId != null) {
            req.setTxnId(txnId);
        }
        boolean singleGraph = false;
        boolean failIfAbsent = false;
        switch (selection) {
            case GraphReadSelection.TargetGraph tg -> {
                req.setGraph(PbRdfCodec.toPbGraphTarget(tg.target()));
                singleGraph = true;
                failIfAbsent = tg.failIfAbsent();
            }
            case GraphReadSelection.EntireDataset ignored -> req.setEntireDataset(true);
            case GraphReadSelection.QuadPattern qp -> {
                RDF_Quad.Builder qb = RDF_Quad.newBuilder()
                        .setS(PbRdfCodec.toPbTerm(qp.subject()))
                        .setP(PbRdfCodec.toPbTerm(qp.predicate()))
                        .setO(PbRdfCodec.toPbTerm(qp.object()));
                if (qp.graph() != null) {
                    qb.setG(PbRdfCodec.toPbTerm(qp.graph()));
                }
                req.setQuadPattern(qb);
            }
        }

        Context.CancellableContext callCtx = Context.current().withCancellation();
        try (CallerWatch caller = new CallerWatch(cancellation, () -> callCtx.cancel(null))) {
            var prefixes = new LinkedHashMap<String, String>();
            var triples = new ArrayList<RdfTriple>();
            var quads = new ArrayList<RdfQuad>();
            long responseBytes = 0L;
            Iterator<StreamRdfResponse> stream = callCtx.call(
                    () -> blockingWithDeadline().streamRdf(req.build()));
            while (stream.hasNext()) {
                cancellation.check();
                StreamRdfResponse chunk = stream.next();
                responseBytes += chunk.getSerializedSize();
                GraphCapabilityGuards.requireResponseBudget(capabilities, responseBytes);
                for (RDF_StreamRow row : chunk.getRowsList()) {
                    switch (row.getRowCase()) {
                        case PREFIXDECL -> prefixes.put(
                                row.getPrefixDecl().getPrefix(), row.getPrefixDecl().getUri());
                        case TRIPLE -> triples.add(PbRdfCodec.fromPbTriple(row.getTriple(), prefixes));
                        case QUAD -> {
                            RdfQuad q = PbRdfCodec.fromPbQuad(row.getQuad(), prefixes);
                            if (singleGraph) {
                                triples.add(q.asTriple());
                            } else {
                                quads.add(q);
                            }
                        }
                        case BASE, ROW_NOT_SET -> {
                            // Ignore base metadata.
                        }
                    }
                }
            }
            return new GraphReadResult(true, triples, quads, prefixes);
        } catch (StatusRuntimeException sre) {
            if (sre.getStatus().getCode() == Status.Code.NOT_FOUND && singleGraph && !failIfAbsent) {
                return GraphReadResult.absent();
            }
            throw failed(sre, cancellation);
        } catch (GraphProviderException gpe) {
            throw gpe;
        } catch (Exception ex) {
            throw new GraphProviderException(Status.Code.INTERNAL, "StreamRdf read failed", ex);
        } finally {
            callCtx.cancel(null);
        }
    }

    private GraphWriteSummary writeGraphWithTxn(
            GraphWriteCommand command, String txnId, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(
                capabilities, GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE);
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(cancellation, "cancellation").check();
        if (!command.entireDataset() && command.target().graphName() != null) {
            GraphCapabilityGuards.requireTermSupported(capabilities, command.target().graphName());
        }
        GraphCapabilityGuards.requireStatementsSupported(
                capabilities, command.triples(), command.quads());

        WriteRdfHeader.Builder hdr = WriteRdfHeader.newBuilder()
                .setDisposition(switch (command.disposition()) {
                    case APPEND -> WriteDisposition.WRITE_DISPOSITION_APPEND;
                    case REPLACE -> WriteDisposition.WRITE_DISPOSITION_REPLACE;
                    case CLEAR -> WriteDisposition.WRITE_DISPOSITION_CLEAR;
                });
        if (command.entireDataset()) {
            hdr.setEntireDataset(true);
        } else {
            hdr.setGraph(PbRdfCodec.toPbGraphTarget(command.target()));
        }
        if (txnId != null) {
            hdr.setTxnId(txnId);
        }

        var responseFuture = new CompletableFuture<WriteRdfResponse>();
        StreamObserver<WriteRdfRequest> reqStream = remoteRunner.asyncWithDeadline().writeRdf(
                GrpcRemoteTransactionRunner.completingObserver(responseFuture));
        try {
            WriteRdfRequest headerFrame = WriteRdfRequest.newBuilder().setHeader(hdr).build();
            long sentBytes = headerFrame.getSerializedSize();
            GraphCapabilityGuards.requireRequestBudget(capabilities, sentBytes);
            reqStream.onNext(headerFrame);

            int batchMax = capabilities.getMaxRowsPerBatch();
            RDF_Stream.Builder batch = RDF_Stream.newBuilder();
            for (RdfTriple triple : command.triples()) {
                cancellation.check();
                batch.addRow(RDF_StreamRow.newBuilder().setTriple(PbRdfCodec.toPbTriple(triple)));
                if (batch.getRowCount() >= batchMax) {
                    sentBytes = sendWriteBatch(reqStream, batch.build(), sentBytes);
                    batch = RDF_Stream.newBuilder();
                }
            }
            for (RdfQuad quad : command.quads()) {
                cancellation.check();
                batch.addRow(RDF_StreamRow.newBuilder().setQuad(PbRdfCodec.toPbQuad(quad)));
                if (batch.getRowCount() >= batchMax) {
                    sentBytes = sendWriteBatch(reqStream, batch.build(), sentBytes);
                    batch = RDF_Stream.newBuilder();
                }
            }
            if (batch.getRowCount() > 0) {
                sendWriteBatch(reqStream, batch.build(), sentBytes);
            }
            reqStream.onCompleted();
            WriteRdfResponse resp = remoteRunner.awaitFuture(responseFuture, cancellation);
            return new GraphWriteSummary(resp.getQuadCount(), resp.getPrefixCount());
        } catch (RuntimeException ex) {
            reqStream.onError(ex);
            throw ex;
        }
    }

    private long sendWriteBatch(
            StreamObserver<WriteRdfRequest> stream, RDF_Stream batch, long cumulativeBytes) {
        GraphCapabilityGuards.requireBatchRowBudget(capabilities, batch.getRowCount());
        WriteRdfRequest frame = WriteRdfRequest.newBuilder().setBatch(batch).build();
        long updated = cumulativeBytes + frame.getSerializedSize();
        GraphCapabilityGuards.requireRequestBudget(capabilities, updated);
        stream.onNext(frame);
        return updated;
    }

    private SparqlQueryResult queryWithTxn(
            SparqlQueryCall call, String txnId, Cancellation cancellation) {
        Objects.requireNonNull(cancellation, "cancellation").check();
        AuthorizedQuery authorized = SparqlDatasetAuthorizer.authorizeBeforeSending(capabilities, call);
        QueryResultForm expectedForm = authorized.parsedQuery().isSelectType()
                ? QueryResultForm.QUERY_RESULT_FORM_SELECT
                : authorized.parsedQuery().isAskType()
                        ? QueryResultForm.QUERY_RESULT_FORM_ASK
                        : QueryResultForm.QUERY_RESULT_FORM_GRAPH;

        ExecuteQueryRequest.Builder req = ExecuteQueryRequest.newBuilder()
                .setQuery(call.query())
                .setResultForm(expectedForm)
                .addAllDefaultGraphUris(authorized.wireDefaultGraphIris())
                .addAllNamedGraphUris(authorized.wireNamedGraphIris());
        if (call.baseUri() != null && !call.baseUri().isEmpty()) {
            req.setBaseUri(call.baseUri());
        }
        if (txnId != null) {
            req.setTxnId(txnId);
        }

        ExecuteQueryRequest request = req.build();
        GraphCapabilityGuards.requireRequestBudget(capabilities, request.getSerializedSize());
        Context.CancellableContext callCtx = Context.current().withCancellation();
        try (CallerWatch caller = new CallerWatch(cancellation, () -> callCtx.cancel(null))) {
            Iterator<ExecuteQueryResponse> stream = callCtx.call(
                    () -> blockingWithDeadline().executeQuery(request));
            List<String> selectVars = null;
            var selectRows = new ArrayList<Map<String, RdfTerm>>();
            var triples = new ArrayList<RdfTriple>();
            var prefixes = new LinkedHashMap<String, String>();
            Boolean askAnswer = null;
            long responseBytes = 0L;

            while (stream.hasNext()) {
                cancellation.check();
                ExecuteQueryResponse frame = stream.next();
                responseBytes += frame.getSerializedSize();
                GraphCapabilityGuards.requireResponseBudget(capabilities, responseBytes);
                switch (frame.getResultCase()) {
                    case SELECT_HEADER -> {
                        if (expectedForm != QueryResultForm.QUERY_RESULT_FORM_SELECT || selectVars != null) {
                            throw new GraphProviderException(Status.Code.DATA_LOSS, "Unexpected SELECT header");
                        }
                        selectVars = new ArrayList<>(frame.getSelectHeader().getVarsCount());
                        for (RDF_Var v : frame.getSelectHeader().getVarsList()) {
                            selectVars.add(v.getName());
                        }
                    }
                    case SELECT_ROWS -> {
                        if (selectVars == null) {
                            throw new GraphProviderException(Status.Code.DATA_LOSS, "SELECT rows precede the header");
                        }
                        GraphCapabilityGuards.requireBatchRowBudget(capabilities, frame.getSelectRows().getRowsCount());
                        for (RDF_DataTuple tuple : frame.getSelectRows().getRowsList()) {
                            if (tuple.getRowCount() != selectVars.size()) {
                                throw new GraphProviderException(Status.Code.DATA_LOSS,
                                        "SELECT row width does not match the header");
                            }
                            var row = new LinkedHashMap<String, RdfTerm>();
                            for (int i = 0; i < selectVars.size(); i++) {
                                RDF_Term term = tuple.getRow(i);
                                RdfTerm decoded = PbRdfCodec.fromPbTerm(term, prefixes);
                                if (decoded != null) {
                                    row.put(selectVars.get(i), decoded);
                                }
                            }
                            selectRows.add(row);
                        }
                    }
                    case ASK_RESULT -> {
                        if (expectedForm != QueryResultForm.QUERY_RESULT_FORM_ASK || askAnswer != null) {
                            throw new GraphProviderException(Status.Code.DATA_LOSS, "Unexpected ASK result");
                        }
                        askAnswer = frame.getAskResult();
                    }
                    case RDF_BATCH -> {
                        if (expectedForm != QueryResultForm.QUERY_RESULT_FORM_GRAPH) {
                            throw new GraphProviderException(Status.Code.DATA_LOSS, "Unexpected RDF graph result");
                        }
                        GraphCapabilityGuards.requireBatchRowBudget(capabilities, frame.getRdfBatch().getRowCount());
                        for (RDF_StreamRow row : frame.getRdfBatch().getRowList()) {
                            if (row.hasPrefixDecl()) {
                                prefixes.put(
                                        row.getPrefixDecl().getPrefix(),
                                        row.getPrefixDecl().getUri());
                            } else if (row.hasTriple()) {
                                triples.add(PbRdfCodec.fromPbTriple(row.getTriple(), prefixes));
                            } else if (row.hasQuad()) {
                                triples.add(PbRdfCodec.fromPbQuad(row.getQuad(), prefixes).asTriple());
                            }
                        }
                    }
                    case JSON_RESULT -> throw GraphProviderException.invalidArgument(
                            "Remote provider returned forbidden QUERY_RESULT_FORM_JSON payload", null);
                    case RESULT_NOT_SET -> throw new GraphProviderException(
                            Status.Code.DATA_LOSS, "Query result frame has no payload");
                }
            }

            if (expectedForm == QueryResultForm.QUERY_RESULT_FORM_SELECT) {
                if (selectVars == null) {
                    throw new GraphProviderException(Status.Code.DATA_LOSS, "SELECT stream ended without a header");
                }
                return new SparqlQueryResult.Select(selectVars, selectRows);
            }
            if (expectedForm == QueryResultForm.QUERY_RESULT_FORM_ASK) {
                if (askAnswer == null) {
                    throw new GraphProviderException(Status.Code.DATA_LOSS, "ASK stream ended without an answer");
                }
                return new SparqlQueryResult.Ask(askAnswer);
            }
            return new SparqlQueryResult.Construct(triples, prefixes);
        } catch (StatusRuntimeException sre) {
            throw failed(sre, cancellation);
        } catch (GraphProviderException gpe) {
            throw gpe;
        } catch (Exception ex) {
            throw new GraphProviderException(Status.Code.INTERNAL, "ExecuteQuery failed", ex);
        } finally {
            callCtx.cancel(null);
        }
    }

    private long updateWithTxn(SparqlUpdateCall call, String txnId, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(
                capabilities, GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE);
        Objects.requireNonNull(call, "call");
        Objects.requireNonNull(cancellation, "cancellation").check();
        ExecuteUpdateRequest.Builder req = ExecuteUpdateRequest.newBuilder()
                .setUpdate(call.update())
                .addAllUsingGraphUris(call.usingGraphIris())
                .addAllUsingNamedGraphUris(call.usingNamedGraphIris());
        if (call.baseUri() != null && !call.baseUri().isEmpty()) {
            req.setBaseUri(call.baseUri());
        }
        if (txnId != null) {
            req.setTxnId(txnId);
        }
        ExecuteUpdateRequest built = req.build();
        GraphCapabilityGuards.requireRequestBudget(capabilities, built.getSerializedSize());

        var future = new CompletableFuture<ExecuteUpdateResponse>();
        StreamObserver<ExecuteUpdateRequest> stream = remoteRunner.asyncWithDeadline().executeUpdate(
                GrpcRemoteTransactionRunner.completingObserver(future));
        try {
            stream.onNext(built);
            stream.onCompleted();
            return remoteRunner.awaitFuture(future, cancellation).getUpdateCount();
        } catch (RuntimeException ex) {
            stream.onError(ex);
            throw ex;
        }
    }

    /** For the server, each caller that has gone is {@code CANCELLED}. The caller itself can have another reason. */
    private static GraphProviderException failed(StatusRuntimeException answer, Cancellation caller) {
        if (answer.getStatus().getCode() == Status.Code.CANCELLED) {
            caller.check();
        }
        return GraphProviderException.fromGrpc(answer);
    }

    private RdfDatasetServiceGrpc.RdfDatasetServiceBlockingStub blockingWithDeadline() {
        return blockingStub.withDeadlineAfter(callDeadline.toNanos(), TimeUnit.NANOSECONDS);
    }
}
