package ai.protomolt.proto.schema.confluent;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.StoreFederationPeer;
import ai.protomolt.proto.registry.service.SchemaRegistryServer;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link ConfluentFederationPeer}: shared outbound policy enforcement, credential
 * sanitization in target labels and errors, and HTTP binary/text selective federation against
 * {@link SchemaRegistryServer}.
 */
class ConfluentFederationPeerTest {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();
    private static final OutboundChannelPolicy LOOPBACK_POLICY =
            OutboundAllowedCidrs.policy("127.0.0.0/8,::1/128", "test");

    private static final String SHARED_PROTO = """
            syntax = "proto3";
            package httpfed.v1;
            message Tag {
              string key = 1;
              string value = 2;
            }
            """;

    private static final String DOC_PROTO = """
            syntax = "proto3";
            package httpfed.v1;
            import "httpfed/v1/tag.proto";
            message Document {
              string id = 1;
              repeated Tag tags = 2;
            }
            """;

    @TempDir
    Path tempDir;

    @Test
    void enforcesOutboundPolicyAndSanitizesCredentialsInTarget() {
        ConfluentFederationPeer peerWithCreds = ConfluentFederationPeer.builder(
                        URI.create("http://user:top-secret-pass@127.0.0.1:18081"))
                .apiToken("hidden-api-token")
                .build();

        assertThat(peerWithCreds.target())
                .doesNotContain("top-secret-pass")
                .doesNotContain("hidden-api-token");

        assertThatThrownBy(peerWithCreds::subjects)
                .isInstanceOf(OutboundChannelPolicyException.class)
                .satisfies(err -> assertThat(err.getMessage())
                        .doesNotContain("top-secret-pass")
                        .doesNotContain("hidden-api-token"));
    }

    @Test
    void compatibilityReadFailsClosedUnlessTheConfigIsMissing() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            if ("/config/orders".equals(path)) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            if ("/config".equals(path)) {
                byte[] body = "{\"compatibilityLevel\":\"FULL\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
                return;
            }
            exchange.sendResponseHeaders(503, -1);
            exchange.close();
        });
        server.start();
        try {
            ConfluentFederationPeer peer = ConfluentFederationPeer.builder(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                    .outboundPolicy(LOOPBACK_POLICY)
                    .build();
            assertThat(peer.compatibilityMode("orders")).contains("FULL");
            assertThatThrownBy(() -> peer.compatibilityMode("broken"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("503");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void mirrorsSelectedBinaryAndTextSubjectsOverAuthenticatedHttpServer() throws Exception {
        ByteString exactBinaryBytes = buildNonCanonicalDescriptorSet();
        SchemaRegistryServerConfig serverCfg = SchemaRegistryServerConfig.defaults()
                .withHost("127.0.0.1")
                .withPort(0)
                .withApiToken("registry-token-123");

        try (GitSchemaRegistryStore serverStore = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("http-server-git"))
                .writeGate(new CompatibilityWriteGate())
                .build();
             GitSchemaRegistryStore localStore = GitSchemaRegistryStore.builder()
                     .repositoryDir(tempDir.resolve("local-git"))
                     .writeGate(new CompatibilityWriteGate())
                     .build();
             SchemaRegistryServer server = new SchemaRegistryServer(serverCfg, serverStore)) {

            URI baseUri = URI.create("http://127.0.0.1:" + server.start());

            localStore.registerDescriptorSet(new DescriptorRegistrationRequest(
                    "httpfed/v1/doc-bundle", exactBinaryBytes, "", "op-http-1"));
            localStore.register("local-unselected.proto", SHARED_PROTO, List.of());

            ConfluentFederationPeer httpPeer = ConfluentFederationPeer.builder(baseUri)
                    .apiToken("registry-token-123")
                    .nativePathPrefix("/protomolt")
                    .outboundPolicy(LOOPBACK_POLICY)
                    .build();

            // Push selected binary subject from local Git -> HTTP SchemaRegistryServer
            SelectiveRegistryFederation.SyncReport push =
                    SelectiveRegistryFederation.mirror(
                            StoreFederationPeer.of(localStore, "git:local"),
                            httpPeer,
                            SelectiveRegistryFederation.Options
                                    .forSubjects(Set.of("httpfed/v1/doc-bundle"))
                                    .withOperationIdPrefix("fed-http"));
            assertThat(push.hasConflicts()).isFalse();
            assertThat(push.totalVersionsMirrored()).isEqualTo(1);
            assertThat(serverStore.subjects()).containsExactly("httpfed/v1/doc-bundle");
            assertThat(serverStore.versionDescriptorSet("httpfed/v1/doc-bundle", 1))
                    .contains(exactBinaryBytes);

            // Pull back into a third fresh Git store over HTTP and confirm exact bytes survive
            try (GitSchemaRegistryStore pulledStore = GitSchemaRegistryStore.builder()
                    .repositoryDir(tempDir.resolve("pulled-git"))
                    .build()) {
                SelectiveRegistryFederation.SyncReport pull =
                        SelectiveRegistryFederation.mirrorSelected(
                                httpPeer,
                                StoreFederationPeer.of(pulledStore, "git:pulled"),
                                Set.of("httpfed/v1/doc-bundle"));
                assertThat(pull.hasConflicts()).isFalse();
                assertThat(pulledStore.versionDescriptorSet("httpfed/v1/doc-bundle", 1))
                        .contains(exactBinaryBytes);
            }
        }
    }

    private static ByteString buildNonCanonicalDescriptorSet() throws Exception {
        CompiledProtos compiled = COMPILER.compile(ProtoSourceSet.builder()
                .add("httpfed/v1/tag.proto", SHARED_PROTO, "test")
                .add("httpfed/v1/doc.proto", DOC_PROTO, "test")
                .build());
        FileDescriptorProto tag = null;
        FileDescriptorProto doc = null;
        for (FileDescriptorProto p : compiled.descriptorSet().getFileList()) {
            if ("httpfed/v1/tag.proto".equals(p.getName())) {
                tag = p;
            } else if ("httpfed/v1/doc.proto".equals(p.getName())) {
                doc = p.toBuilder()
                        .setSourceCodeInfo(SourceCodeInfo.newBuilder()
                                .addLocation(SourceCodeInfo.Location.newBuilder()
                                        .addPath(4)
                                        .addSpan(1)
                                        .addSpan(0)
                                        .addSpan(4)
                                        .setLeadingComments("http exact byte marker")))
                        .build();
            }
        }
        return FileDescriptorSet.newBuilder()
                .addFile(doc)
                .addFile(tag)
                .build()
                .toByteString();
    }
}
