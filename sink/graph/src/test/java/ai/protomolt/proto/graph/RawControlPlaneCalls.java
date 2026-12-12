package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteUpdateRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteUpdateResponse;
import ai.protomolt.proto.graph.spi.jena.v1.GraphTarget;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfResponse;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesRequest;
import ai.protomolt.proto.graph.spi.jena.v1.SubscribePatchesResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionCommand;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionRequest;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionResponse;
import ai.protomolt.proto.graph.spi.jena.v1.TransactionType;
import ai.protomolt.proto.graph.spi.jena.v1.WriteDisposition;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfHeader;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.WriteRdfResponse;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Quad;
import io.grpc.Channel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.Iterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Raw {@code RdfDatasetService} calls for the control-plane authorization tests. */
final class RawControlPlaneCalls {
    private RawControlPlaneCalls() {}

    static GraphTarget named(String graphIri) {
        return GraphTarget.newBuilder()
                .setGraphName(PbRdfCodec.toPbTerm(new RdfTerm.Iri(graphIri)))
                .build();
    }

    /** Rows {@code StreamRdf} returns for a named graph. */
    static int streamGraphRows(RdfDatasetServiceGrpc.RdfDatasetServiceBlockingStub stub, String graphIri) {
        Iterator<StreamRdfResponse> frames = stub.streamRdf(
                StreamRdfRequest.newBuilder().setGraph(named(graphIri)).build());
        int rows = 0;
        while (frames.hasNext()) {
            rows += frames.next().getRowsCount();
        }
        return rows;
    }

    static void assertStreamDenied(RdfDatasetServiceGrpc.RdfDatasetServiceBlockingStub stub, String graphIri) {
        assertDenied(() -> streamGraphRows(stub, graphIri));
        assertDenied(() -> drain(stub.streamRdf(StreamRdfRequest.newBuilder()
                .setQuadPattern(RDF_Quad.newBuilder().setG(PbRdfCodec.toPbTerm(new RdfTerm.Iri(graphIri))))
                .build())));
    }

    /** The whole dataset, the default graph, an open graph and the control graph are refused. */
    static void assertWholeDatasetAndOpenPatternsDenied(RdfDatasetServiceGrpc.RdfDatasetServiceBlockingStub stub) {
        assertDenied(() -> drain(stub.streamRdf(StreamRdfRequest.newBuilder().setEntireDataset(true).build())));
        assertDenied(() -> drain(stub.streamRdf(StreamRdfRequest.newBuilder().build())));
        assertDenied(() -> drain(stub.streamRdf(StreamRdfRequest.newBuilder()
                .setGraph(GraphTarget.newBuilder().setDefaultGraph(true))
                .build())));
        assertDenied(() -> drain(stub.streamRdf(StreamRdfRequest.newBuilder()
                .setQuadPattern(RDF_Quad.getDefaultInstance())
                .build())));
        assertStreamDenied(stub, SnapshotProjector.CONTROL_GRAPH);
    }

    /**
     * WriteRdf, ExecuteUpdate, Transaction and SubscribePatches, and reads inside a transaction
     * id, are refused to a caller that is not the trusted projector.
     */
    static void assertEveryControlPlaneCallDenied(Channel channel, String graphIri, Metadata... headers)
            throws Exception {
        var async = RdfDatasetServiceGrpc.newStub(channel);
        var blocking = RdfDatasetServiceGrpc.newBlockingStub(channel);
        for (Metadata h : headers) {
            async = async.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(h));
            blocking = blocking.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(h));
        }

        var write = new Outcome<WriteRdfResponse>();
        StreamObserver<WriteRdfRequest> writeStream = async.writeRdf(write);
        writeStream.onNext(WriteRdfRequest.newBuilder()
                .setHeader(WriteRdfHeader.newBuilder()
                        .setGraph(named(graphIri))
                        .setDisposition(WriteDisposition.WRITE_DISPOSITION_CLEAR))
                .build());
        writeStream.onCompleted();
        assertDenied(write);

        var update = new Outcome<ExecuteUpdateResponse>();
        StreamObserver<ExecuteUpdateRequest> updateStream = async.executeUpdate(update);
        updateStream.onNext(ExecuteUpdateRequest.newBuilder()
                .setUpdate("DROP ALL")
                .build());
        updateStream.onCompleted();
        assertDenied(update);

        var txn = new Outcome<TransactionResponse>();
        StreamObserver<TransactionRequest> txnStream = async.transaction(txn);
        txnStream.onNext(TransactionRequest.newBuilder()
                .setCommand(TransactionCommand.TRANSACTION_COMMAND_BEGIN)
                .setTxnType(TransactionType.TRANSACTION_TYPE_WRITE)
                .build());
        assertDenied(txn);
        txnStream.onCompleted();

        var subscribe = new Outcome<SubscribePatchesResponse>();
        async.subscribePatches(SubscribePatchesRequest.getDefaultInstance(), subscribe);
        assertDenied(subscribe);

        var reads = blocking;
        assertDenied(() -> drain(reads.streamRdf(StreamRdfRequest.newBuilder()
                .setGraph(named(graphIri))
                .setTxnId("00000000-0000-0000-0000-000000000000")
                .build())));
    }

    private static void drain(Iterator<?> frames) {
        while (frames.hasNext()) {
            frames.next();
        }
    }

    private static void assertDenied(Runnable call) {
        assertThatThrownBy(call::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        err -> assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
    }

    private static void assertDenied(Outcome<?> outcome) throws Exception {
        Throwable failure = outcome.done.get(10, TimeUnit.SECONDS);
        assertThat(failure).isNotNull();
        assertThat(Status.fromThrowable(failure).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(outcome.received).isZero();
    }

    /** Completes with the stream's error, or with null when it completes normally. */
    private static final class Outcome<T> implements StreamObserver<T> {
        private final CompletableFuture<Throwable> done = new CompletableFuture<>();
        private volatile int received;

        @Override
        public void onNext(T value) {
            received++;
        }

        @Override
        public void onError(Throwable t) {
            done.complete(t);
        }

        @Override
        public void onCompleted() {
            done.complete(null);
        }
    }
}
