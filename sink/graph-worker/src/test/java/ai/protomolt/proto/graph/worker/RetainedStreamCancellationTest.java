package ai.protomolt.proto.graph.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.Config;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.DocumentReadPort;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetManifestRequest;
import ai.protomolt.proto.repo.v2.GetManifestResponse;
import ai.protomolt.proto.repo.v2.ReadDocumentRequest;
import ai.protomolt.proto.repo.v2.ReadDocumentResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class RetainedStreamCancellationTest {
    @Test
    void rejectingAMismatchedManifestReleasesTheOpenRpc() throws Exception {
        var address = NodeAddress.newBuilder().setAccountId("account").setDocId("doc")
                .setGraphId("graph").setGraphAddressId("dataset").build();
        var manifest = DocumentManifest.newBuilder().setAddress(address).setRevision(1L).build();
        var cancelled = new CountDownLatch(1);
        var service = new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getManifest(GetManifestRequest request, StreamObserver<GetManifestResponse> observer) {
                observer.onNext(GetManifestResponse.newBuilder().setManifest(manifest).build());
                observer.onCompleted();
            }

            @Override
            public void readDocument(ReadDocumentRequest request, StreamObserver<ReadDocumentResponse> observer) {
                Context.current().addListener(ignored -> cancelled.countDown(), Runnable::run);
                observer.onNext(ReadDocumentResponse.newBuilder()
                        .setManifest(manifest.toBuilder().setRevision(2L)).build());
            }
        };
        var name = InProcessServerBuilder.generateName();
        var server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            var stub = DocumentServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);
            var reader = new RetainedRevisionReader(DocumentReadPort.overGrpc(stub),
                    new Config("map-v1", Map.of(), Set.of("account"), null, null));
            assertThatThrownBy(() -> reader.readRevision(address, 1L, "read", null, Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.DATA_LOSS));
            assertThat(cancelled.await(2, TimeUnit.SECONDS)).isTrue();
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }
}
