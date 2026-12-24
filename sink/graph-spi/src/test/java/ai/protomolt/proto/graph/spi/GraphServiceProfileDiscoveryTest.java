package ai.protomolt.proto.graph.spi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.RdfVersion;
import ai.protomolt.proto.graph.v1.SparqlVersion;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.ServiceProfileValidation;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import io.grpc.Status;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GraphServiceProfileDiscoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void discoversVerifiedGraphProfileFromRepositoryAndRefusesMissingReflectedRpcs() throws Exception {
        var repository = new FileSystemServiceProfileRepository(tempDir);
        DescriptorArtifact fullArtifact = GraphServiceProfileDiscovery.packagedJenaDescriptorArtifact();
        repository.saveDescriptorArtifact(fullArtifact);

        ServiceProfile profile = ServiceProfile.newBuilder()
                .setName("jena-graph-remote")
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("primary")
                        .setHost("127.0.0.1")
                        .setPort(9443)
                        .setTransport(Transport.TRANSPORT_TLS)
                        .setCredentialRef("secret:jena-token")
                        .build())
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef("org.apache.jena.grpc.v1.RdfDatasetService")
                        .setDescriptorFingerprint(fullArtifact.getFingerprint())
                        .setDescriptorArtifactRef("descriptors/" + fullArtifact.getFingerprint())
                        .build())
                .build();
        repository.save(profile);

        GraphProviderCapabilities capabilities = GraphProviderCapabilities.newBuilder()
                .setProviderName("apache-jena-grpc")
                .setProviderVersion("6.3.0")
                .setServiceProfileName("jena-graph-remote")
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_READ)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION)
                .setRdfVersion(RdfVersion.RDF_VERSION_1_2)
                .setSparqlVersion(SparqlVersion.SPARQL_VERSION_1_2)
                .setMaxRequestBytes(1024 * 1024)
                .setMaxResponseBytes(4 * 1024 * 1024)
                .setMaxRowsPerBatch(512)
                .build();

        var verified = GraphServiceProfileDiscovery.discover(
                repository, "jena-graph-remote", "primary", capabilities);
        assertThat(verified.selectedEndpoint().getPort()).isEqualTo(9443);
        assertThat(verified.reflectedMethods())
                .contains("StreamRdf", "WriteRdf", "ExecuteQuery", "ExecuteUpdate",
                        "ApplyPatch", "SubscribePatches", "Transaction");

        // Now verify fail-closed refusal when a reflected service omits Transaction.
        byte[] incompleteBytes = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("org/apache/jena/grpc/v1/partial.proto")
                        .setPackage("org.apache.jena.grpc.v1")
                        .setSyntax("proto3")
                        .addService(ServiceDescriptorProto.newBuilder()
                                .setName("RdfDatasetService")
                                .addMethod(MethodDescriptorProto.newBuilder()
                                        .setName("StreamRdf")
                                        .setInputType(".google.protobuf.Empty")
                                        .setOutputType(".google.protobuf.Empty")
                                        .build())
                                .build())
                        .build())
                .build()
                .toByteArray();
        DescriptorArtifact partialArtifact = DescriptorArtifact.newBuilder()
                .setFingerprint(ServiceProfileValidation.sha256(incompleteBytes))
                .setDescriptorSet(ByteString.copyFrom(incompleteBytes))
                .build();
        ServiceProfile partialProfile = profile.toBuilder()
                .setSchemaSource(profile.getSchemaSource().toBuilder()
                        .setDescriptorFingerprint(partialArtifact.getFingerprint())
                        .setDescriptorArtifactRef("descriptors/" + partialArtifact.getFingerprint())
                        .build())
                .build();

        assertThatThrownBy(() -> GraphServiceProfileDiscovery.verify(
                        partialProfile, partialArtifact, "primary", capabilities))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(error -> assertThat(((GraphProviderException) error).code())
                        .isEqualTo(Status.Code.UNIMPLEMENTED))
                .hasMessageContaining("WriteRdf");

        // LOAD is an update, so its capability needs the update RPC too.
        assertThatThrownBy(() -> GraphServiceProfileDiscovery.verify(
                        partialProfile, partialArtifact, "primary", capabilities.toBuilder()
                                .clearCapabilities()
                                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD)
                                .build()))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        error -> assertThat(error.code()).isEqualTo(Status.Code.UNIMPLEMENTED))
                .hasMessageContaining("ExecuteUpdate");
    }
}
