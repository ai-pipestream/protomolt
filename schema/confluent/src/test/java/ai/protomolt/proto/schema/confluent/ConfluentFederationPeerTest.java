package ai.protomolt.proto.schema.confluent;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.StoreFederationPeer;
import ai.protomolt.proto.registry.service.SchemaRegistryServer;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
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

    private static final String CYRILLIC_ORDER = "\u0437\u0430\u043a\u0430\u0437";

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
    void unexpectedBinaryAndConfigAnswersFailClosedInsteadOfReadingAsAbsent() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            String body;
            int status = 200;
            switch (path) {
                case "/subjects/orders/versions" -> body = "[1]";
                case "/subjects/orders/versions/1" -> body = "{\"schema\":\"syntax = \\\"proto3\\\";\","
                        + "\"schemaType\":\"PROTOBUF\",\"references\":[]}";
                case "/protomolt/subjects/orders/descriptor-set" -> {
                    status = 503;
                    body = "{\"message\":\"registry warming up\"}";
                }
                case "/protomolt/subjects/orders/versions/descriptor-set" -> body = "{\"replayed\":false}";
                case "/config/sideways" -> body = "{\"compatibilityLevel\":\"SIDEWAYS\"}";
                case "/config/garbled" -> body = "not json";
                default -> {
                    status = 404;
                    body = "{}";
                }
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        try {
            ConfluentFederationPeer peer = ConfluentFederationPeer.builder(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                    .outboundPolicy(LOOPBACK_POLICY)
                    .nativePathPrefix("/protomolt")
                    .build();

            // A 503 on the binary read must not turn the version into a text-only one.
            assertThatThrownBy(() -> peer.history("orders"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("503")
                    .hasMessageContaining("fetching binary descriptor for orders v1");

            // A 2xx registration answer without a version must not read as version 1.
            ByteString set = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("orders.proto")
                            .setSyntax("proto3"))
                    .build()
                    .toByteString();
            assertThatThrownBy(() -> peer.registerBinaryVersion(
                    "orders",
                    new DescriptorRegistrationResult.Artifact(
                            "orders.proto",
                            DescriptorSetArtifacts.sha256(set),
                            DescriptorSetArtifacts.sha256(set),
                            set),
                    "op-1"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("names no positive version");

            // A 2xx config answer that names no mode must not fall back to the default mode.
            assertThatThrownBy(() -> peer.compatibilityMode("sideways"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("no compatibility mode");
            assertThatThrownBy(() -> peer.compatibilityMode("garbled"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("no compatibility mode");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void namesOutsideAsciiSurviveAPushAndAPull() throws Exception {
        assertRoundTrip("orders", "orders.proto");
        assertRoundTrip("orders", CYRILLIC_ORDER + "/a+b 100%.proto");
        assertRoundTrip(CYRILLIC_ORDER, "orders.proto");
    }

    @Test
    void subjectsThatDifferOnlyOutsideAsciiGetTheirOwnOperationIds() throws Exception {
        String other = "\u0442\u043e\u0432\u0430\u0440";
        try (InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore();
             InMemorySchemaRegistryStore remote = new InMemorySchemaRegistryStore();
             SchemaRegistryServer server = new SchemaRegistryServer(
                     SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                     remote)) {
            local.registerDescriptorSet(
                    DescriptorRegistrationRequest.of(CYRILLIC_ORDER, eventSet("a.proto")));
            local.registerDescriptorSet(
                    DescriptorRegistrationRequest.of(other, eventSet("b.proto")));

            SelectiveRegistryFederation.SyncReport push = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(local), peerOf(server.start()),
                    SelectiveRegistryFederation.Options
                            .forSubjects(Set.of(CYRILLIC_ORDER, other))
                            .withOperationIdPrefix("fed"));

            assertThat(push.subjects()).hasSize(2)
                    .allSatisfy(outcome -> assertThat(outcome.conflicts()).isEmpty());
            assertThat(remote.subjects()).containsExactlyInAnyOrder(CYRILLIC_ORDER, other);
        }
    }

    @Test
    void aLostWriteRaceIsNotReportedAsAnIncompatibleSchema() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            // The text path asks first whether the schema is registered already.
            boolean lookup = exchange.getRequestURI().getPath().equals("/subjects/e");
            byte[] body = (lookup
                    ? "{\"error_code\":40403,\"message\":\"Schema not found\"}"
                    : "{\"error_code\":40902,\"message\":\"head moved\"}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(lookup ? 404 : 409, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        try (InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            DescriptorRegistrationResult registered = local.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("e", eventSet("e.proto")));
            ConfluentFederationPeer peer = peerOf(server.getAddress().getPort());

            assertThatThrownBy(() -> peer.registerBinaryVersion("e", registered.artifact(), "op"))
                    .isInstanceOf(ConcurrentRegistrationConflictException.class)
                    .hasMessageContaining("head moved");
            assertThatThrownBy(() -> peer.registerTextVersion(
                    "e", "syntax = \"proto3\"; message E {}", List.of()))
                    .isInstanceOf(ConcurrentRegistrationConflictException.class)
                    .hasMessageContaining("head moved");
        } finally {
            server.stop(0);
        }
    }

    private static void assertRoundTrip(String subject, String entryFile) throws Exception {
        ByteString set = eventSet(entryFile);
        try (InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore();
             InMemorySchemaRegistryStore remote = new InMemorySchemaRegistryStore();
             InMemorySchemaRegistryStore copy = new InMemorySchemaRegistryStore();
             SchemaRegistryServer server = new SchemaRegistryServer(
                     SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                     remote)) {
            local.registerDescriptorSet(DescriptorRegistrationRequest.of(subject, set));
            ConfluentFederationPeer peer = peerOf(server.start());

            SelectiveRegistryFederation.SyncReport push = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(local), peer,
                    SelectiveRegistryFederation.Options.forSubjects(Set.of(subject))
                            .withOperationIdPrefix("fed"));
            assertThat(push.hasConflicts()).as("push %s", push).isFalse();
            assertThat(remote.versionDescriptorArtifact(subject, 1).orElseThrow().entryFile())
                    .isEqualTo(entryFile);

            SelectiveRegistryFederation.SyncReport pull = SelectiveRegistryFederation
                    .mirrorSelected(peer, StoreFederationPeer.of(copy), Set.of(subject));
            assertThat(pull.hasConflicts()).as("pull %s", pull).isFalse();
            assertThat(copy.versionDescriptorArtifact(subject, 1))
                    .isEqualTo(local.versionDescriptorArtifact(subject, 1));
        }
    }

    private static ConfluentFederationPeer peerOf(int port) {
        return ConfluentFederationPeer.builder(URI.create("http://127.0.0.1:" + port))
                .nativePathPrefix("/protomolt")
                .outboundPolicy(LOOPBACK_POLICY)
                .build();
    }

    private static ByteString eventSet(String fileName) {
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName(fileName).setPackage("event").setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("Event")))
                .build()
                .toByteString();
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

    @Test
    void aNativePrefixTheServerDoesNotServeStopsTheReadInsteadOfHidingTheBinaries()
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            String body = switch (path) {
                case "/subjects/orders/versions" -> "[1]";
                case "/subjects/orders/versions/1" -> "{\"schema\":\"syntax = \\\"proto3\\\";\","
                        + "\"schemaType\":\"PROTOBUF\",\"references\":[]}";
                default -> "{\"error_code\":404,\"message\":\"HTTP 404 Not Found\"}";
            };
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(path.startsWith("/subjects/") ? 200 : 404, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        try {
            ConfluentFederationPeer peer = ConfluentFederationPeer.builder(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                    .outboundPolicy(LOOPBACK_POLICY)
                    .nativePathPrefix("/native")
                    .build();

            assertThatThrownBy(() -> peer.history("orders"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("404")
                    .hasMessageContaining("orders v1")
                    .hasMessageContaining("'/native'");
        } finally {
            server.stop(0);
        }
    }
}
