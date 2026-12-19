package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryResponse;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.v1.SelectRowBatch;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_DataTuple;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Var;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_VarTuple;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class GrpcQueryResponseTest {
    private static Stream<Arguments> malformedStreams() {
        String select = "SELECT ?value WHERE { ?s ?p ?value }";
        var header = ExecuteQueryResponse.newBuilder()
                .setSelectHeader(RDF_VarTuple.newBuilder().addVars(RDF_Var.newBuilder().setName("value")))
                .build();
        var shortRow = ExecuteQueryResponse.newBuilder()
                .setSelectRows(SelectRowBatch.newBuilder().addRows(RDF_DataTuple.getDefaultInstance()))
                .build();
        var answer = ExecuteQueryResponse.newBuilder().setAskResult(false).build();
        return Stream.of(
                Arguments.of(select, List.of()),
                Arguments.of(select, List.of(header, header)),
                Arguments.of(select, List.of(header, shortRow)),
                Arguments.of(select, List.of(header, answer)),
                Arguments.of("ASK {}", List.of(answer, answer)));
    }

    @ParameterizedTest
    @MethodSource("malformedStreams")
    void rejectsMalformedFramesOnAnOtherwiseSuccessfulStream(
            String query, List<ExecuteQueryResponse> responses) throws Exception {
        String name = InProcessServerBuilder.generateName();
        var service = new RdfDatasetServiceGrpc.RdfDatasetServiceImplBase() {
            @Override
            public void executeQuery(ExecuteQueryRequest request, StreamObserver<ExecuteQueryResponse> observer) {
                responses.forEach(observer::onNext);
                observer.onCompleted();
            }
        };
        var server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try (var provider = new GrpcGraphProvider(
                JenaGraphProvider.defaultCapabilities("test-remote"), channel, true, Duration.ofSeconds(5))) {
            var call = SparqlQueryCall.of(query, SparqlDatasetRestriction.scoped(Set.of(), Set.of()));
            assertThatThrownBy(() -> provider.query(call, Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(io.grpc.Status.Code.DATA_LOSS));
        } finally {
            server.shutdownNow();
        }
    }
}
