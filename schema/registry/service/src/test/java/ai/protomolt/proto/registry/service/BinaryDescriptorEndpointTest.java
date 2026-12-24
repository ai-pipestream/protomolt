package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end HTTP tests for {@code POST /protomolt/subjects/{subject}/versions/descriptor-set}
 * and byte-exact {@code GET /protomolt/subjects/{subject}/descriptor-set} readback across
 * {@link GitSchemaRegistryStore} restarts, operation-id replay/conflict, compatibility refusal,
 * validation failures, CAS conflicts, and scope/budget authorization.
 */
class BinaryDescriptorEndpointTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final String BASE_ITEM_PROTO = """
            syntax = "proto3";
            package shop.v1;
            message Money {
              string currency = 1;
              int64 micros = 2;
            }
            """;

    private static final String ORDER_PROTO_V1 = """
            syntax = "proto3";
            package shop.v1;
            import "shop/v1/money.proto";
            message Order {
              string order_id = 1;
              Money total = 2;
            }
            """;

    private static final String ORDER_PROTO_V2 = """
            syntax = "proto3";
            package shop.v1;
            import "shop/v1/money.proto";
            message Order {
              string order_id = 1;
              Money total = 2;
              string customer_id = 3;
            }
            """;

    private static final String ORDER_PROTO_INCOMPAT = """
            syntax = "proto3";
            package shop.v1;
            import "shop/v1/money.proto";
            message Order {
              int64 order_id = 1;
              Money total = 2;
            }
            """;

    @TempDir
    Path tempDir;

    @Test
    void registersMultiFileDescriptorSetPreservesExactBytesAcrossRestartAndEnforcesOperationId()
            throws Exception {
        Path repoDir = tempDir.resolve("git-http-binary");
        byte[] v1Bytes = buildNonCanonicalSet(BASE_ITEM_PROTO, ORDER_PROTO_V1, "v1 marker");
        byte[] v2Bytes = buildNonCanonicalSet(BASE_ITEM_PROTO, ORDER_PROTO_V2, "v2 marker");
        byte[] incompatBytes = buildNonCanonicalSet(
                BASE_ITEM_PROTO, ORDER_PROTO_INCOMPAT, "broken marker");
        String expectedV1Sha = DescriptorSetArtifacts.sha256(ByteString.copyFrom(v1Bytes));
        String expectedV2Sha = DescriptorSetArtifacts.sha256(ByteString.copyFrom(v2Bytes));
        String subject = "shop/v1/order.proto";

        HttpClient client = HttpClient.newHttpClient();
        int firstId;

        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(repoDir)
                .writeGate(new CompatibilityWriteGate())
                .build();
             SchemaRegistryServer server = new SchemaRegistryServer(
                     SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                     store)) {
            URI base = URI.create("http://127.0.0.1:" + server.start());

            // 1. Register v1 with X-Operation-Id
            HttpResponse<String> regV1 = client.send(
                    HttpRequest.newBuilder(base.resolve(registerPath(subject)))
                            .header("Content-Type", "application/x-protobuf")
                            .header("X-Operation-Id", "op-order-v1")
                            .header("X-Content-Sha256", expectedV1Sha)
                            .POST(HttpRequest.BodyPublishers.ofByteArray(v1Bytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(regV1.statusCode()).as(regV1.body()).isEqualTo(200);
            assertThat(regV1.headers().firstValue("X-Replayed")).contains("false");
            assertThat(regV1.headers().firstValue("X-Operation-Id")).contains("op-order-v1");
            assertThat(regV1.headers().firstValue("X-Descriptor-Sha256")).contains(expectedV1Sha);

            JsonNode regJson = JSON.readTree(regV1.body());
            firstId = regJson.path("id").asInt();
            assertThat(regJson.path("version").asInt()).isEqualTo(1);
            assertThat(regJson.path("entryFile").asText()).isEqualTo("shop/v1/order.proto");
            assertThat(regJson.path("sha256").asText()).isEqualTo(expectedV1Sha);
            assertThat(regJson.path("replayed").asBoolean()).isFalse();

            // 2. Byte-exact readback before restart
            HttpResponse<byte[]> getV1 = client.send(
                    HttpRequest.newBuilder(base.resolve(readPath(subject))).GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertThat(getV1.statusCode()).isEqualTo(200);
            assertThat(getV1.body()).isEqualTo(v1Bytes);

            // 3. Register compatible v2
            HttpResponse<String> regV2 = client.send(
                    HttpRequest.newBuilder(
                                    base.resolve(registerPath(subject) + "?operation_id=op-order-v2"))
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(v2Bytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(regV2.statusCode()).isEqualTo(200);
            assertThat(JSON.readTree(regV2.body()).path("version").asInt()).isEqualTo(2);

            // 4. Incompatible evolution rejected with 409
            HttpResponse<String> regBroken = client.send(
                    HttpRequest.newBuilder(base.resolve(registerPath(subject)))
                            .header("Content-Type", "application/x-protobuf")
                            .header("X-Operation-Id", "op-order-broken")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(incompatBytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(regBroken.statusCode()).isEqualTo(409);
            assertThat(JSON.readTree(regBroken.body()).path("error_code").asInt()).isEqualTo(409);
        }

        // 5. Reopen fresh GitSchemaRegistryStore + SchemaRegistryServer (simulated restart)
        try (GitSchemaRegistryStore reopened = GitSchemaRegistryStore.builder()
                .repositoryDir(repoDir)
                .writeGate(new CompatibilityWriteGate())
                .build();
             SchemaRegistryServer server = new SchemaRegistryServer(
                     SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                     reopened)) {
            URI base = URI.create("http://127.0.0.1:" + server.start());

            // Exact v1 and v2 bytes survive restart
            HttpResponse<byte[]> readV1AfterRestart = client.send(
                    HttpRequest.newBuilder(base.resolve(readPath(subject) + "?version=1"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertThat(readV1AfterRestart.statusCode()).isEqualTo(200);
            assertThat(readV1AfterRestart.body()).isEqualTo(v1Bytes);
            assertThat(readV1AfterRestart.headers().firstValue("X-Descriptor-Sha256"))
                    .contains(expectedV1Sha);

            HttpResponse<byte[]> readLatestAfterRestart = client.send(
                    HttpRequest.newBuilder(base.resolve(readPath(subject))).GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertThat(readLatestAfterRestart.statusCode()).isEqualTo(200);
            assertThat(readLatestAfterRestart.body()).isEqualTo(v2Bytes);
            assertThat(readLatestAfterRestart.headers().firstValue("X-Descriptor-Sha256"))
                    .contains(expectedV2Sha);

            // Replay of op-order-v1 after restart returns replayed=true and original globalId
            HttpResponse<String> replayAfterRestart = client.send(
                    HttpRequest.newBuilder(base.resolve(registerPath(subject)))
                            .header("Content-Type", "application/x-protobuf")
                            .header("X-Operation-Id", "op-order-v1")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(v1Bytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(replayAfterRestart.statusCode()).isEqualTo(200);
            assertThat(replayAfterRestart.headers().firstValue("X-Replayed")).contains("true");
            JsonNode replayedBody = JSON.readTree(replayAfterRestart.body());
            assertThat(replayedBody.path("replayed").asBoolean()).isTrue();
            assertThat(replayedBody.path("id").asInt()).isEqualTo(firstId);
            assertThat(replayedBody.path("version").asInt()).isEqualTo(1);
            assertThat(reopened.versions(subject)).containsExactly(1, 2);

            // Altered-intent reuse of op-order-v1 after restart returns 409 Conflict
            HttpResponse<String> conflictBytes = client.send(
                    HttpRequest.newBuilder(base.resolve(registerPath(subject)))
                            .header("Content-Type", "application/x-protobuf")
                            .header("X-Operation-Id", "op-order-v1")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(v2Bytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(conflictBytes.statusCode()).isEqualTo(409);
            assertThat(JSON.readTree(conflictBytes.body()).path("error_code").asInt())
                    .isEqualTo(40901);

            HttpResponse<String> conflictSubject = client.send(
                    HttpRequest.newBuilder(base.resolve(registerPath("other/order.proto")))
                            .header("Content-Type", "application/x-protobuf")
                            .header("X-Operation-Id", "op-order-v1")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(v1Bytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(conflictSubject.statusCode()).isEqualTo(409);

            // Parquet schema derivation works directly over preserved binary descriptors
            HttpResponse<String> parquet = client.send(
                    HttpRequest.newBuilder(base.resolve("/protomolt/subjects/"
                                    + encode(subject)
                                    + "/parquet-schema?message=shop.v1.Order&version=1"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(parquet.statusCode()).isEqualTo(200);
            assertThat(parquet.body()).contains("order_id");
        }
    }

    @Test
    void enforcesValidationMediaTypesCasConflictAndWriteScopeAuthorization() throws Exception {
        byte[] validBytes = buildNonCanonicalSet(BASE_ITEM_PROTO, ORDER_PROTO_V1, "auth test");
        Caller readerOnly = Caller.scoped("reader", Set.of(Scopes.SCHEMA_READ));
        Caller writer = Caller.scoped("writer", Set.of(Scopes.SCHEMA_READ, Scopes.SCHEMA_WRITE));
        Caller cappedWriter = Caller.scoped(
                "capped-writer",
                Set.of(Scopes.SCHEMA_WRITE),
                Map.of(Scopes.SCHEMA_WRITE, new Caller.Budget(0, 16)));
        CallerResolver resolver = token -> switch (token) {
            case "reader-tok" -> Optional.of(readerOnly);
            case "writer-tok" -> Optional.of(writer);
            case "capped-tok" -> Optional.of(cappedWriter);
            default -> Optional.empty();
        };

        SchemaRegistryServerConfig cfg = SchemaRegistryServerConfig.defaults()
                .withHost("127.0.0.1")
                .withPort(0)
                .withApiToken("operator-secret");

        HttpClient client = HttpClient.newHttpClient();
        try (SchemaRegistryStore store = new InMemorySchemaRegistryStore();
             SchemaRegistryServer server = new SchemaRegistryServer(cfg, store, null, resolver)) {
            URI base = URI.create("http://127.0.0.1:" + server.start());
            String path = registerPath("shop/v1/order.proto");

            // Unauthenticated -> 401
            HttpResponse<String> unauth = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(validBytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(unauth.statusCode()).isEqualTo(401);

            // Reader-only scope -> 403
            HttpResponse<String> forbidden = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Authorization", "Bearer reader-tok")
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(validBytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(forbidden.statusCode()).isEqualTo(403);

            // Wrong Content-Type -> 415
            HttpResponse<String> wrongMedia = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Authorization", "Bearer writer-tok")
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(wrongMedia.statusCode()).isEqualTo(415);

            // Empty body -> 400
            HttpResponse<String> emptyBody = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Authorization", "Bearer writer-tok")
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(emptyBody.statusCode()).isEqualTo(400);

            // Malformed protobuf bytes -> 400
            HttpResponse<String> malformed = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Authorization", "Bearer writer-tok")
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(
                                    new byte[]{(byte) 0xFF, 0x02, 0x03}))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(malformed.statusCode()).isEqualTo(400);

            // Missing transitive import -> 422
            byte[] missingImport = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("broken.proto")
                            .setSyntax("proto3")
                            .addDependency("absent.proto"))
                    .build()
                    .toByteArray();
            HttpResponse<String> unprocessable = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Authorization", "Bearer writer-tok")
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(missingImport))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(unprocessable.statusCode()).isEqualTo(422);

            // Scope budget payload cap exceeded -> 413
            HttpResponse<String> overBudget = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Authorization", "Bearer capped-tok")
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(validBytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(overBudget.statusCode()).isEqualTo(413);
            assertThat(overBudget.body()).contains("capped-writer").contains("16-byte");

            // Writer scope -> 200
            HttpResponse<String> allowed = client.send(
                    HttpRequest.newBuilder(base.resolve(path))
                            .header("Authorization", "Bearer writer-tok")
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(validBytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(allowed.statusCode()).isEqualTo(200);
        }

        // Concurrent CAS conflict surfaces as 409 (never 500)
        try (SchemaRegistryStore casConflictStore = new CasConflictStore();
             SchemaRegistryServer casServer = new SchemaRegistryServer(
                     SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                     casConflictStore)) {
            URI base = URI.create("http://127.0.0.1:" + casServer.start());
            HttpResponse<String> casResp = client.send(
                    HttpRequest.newBuilder(base.resolve(registerPath("cas.proto")))
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(validBytes))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(casResp.statusCode()).isEqualTo(409);
            assertThat(JSON.readTree(casResp.body()).path("error_code").asInt()).isEqualTo(40902);
        }
    }

    @Test
    void namesOutsideAsciiTravelInTheQueryAndComeBackEncodedInTheHeaders() throws Exception {
        String subject = "\u0437\u0430\u043a\u0430\u0437";
        String entryFile = "\u0437\u0430\u043a\u0430\u0437/a+b 100%.proto";
        String operationId = "fed:" + subject + ":v1";
        byte[] set = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName(entryFile).setPackage("orders").setSyntax("proto3"))
                .build()
                .toByteArray();
        HttpClient client = HttpClient.newHttpClient();
        try (InMemorySchemaRegistryStore store = new InMemorySchemaRegistryStore();
             SchemaRegistryServer server = new SchemaRegistryServer(
                     SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                     store)) {
            URI base = URI.create("http://127.0.0.1:" + server.start());

            HttpResponse<String> registered = client.send(
                    HttpRequest.newBuilder(base.resolve(registerPath(subject)
                                    + "?file=" + encode(entryFile)
                                    + "&operation_id=" + encode(operationId)))
                            .header("Content-Type", "application/x-protobuf")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(set))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(registered.statusCode()).as(registered.body()).isEqualTo(200);
            assertThat(registered.headers().firstValue("X-Operation-Id"))
                    .contains("fed:%D0%B7%D0%B0%D0%BA%D0%B0%D0%B7:v1");
            assertThat(JSON.readTree(registered.body()).path("operationId").asText())
                    .isEqualTo(operationId);

            HttpResponse<byte[]> read = client.send(
                    HttpRequest.newBuilder(base.resolve(readPath(subject))).build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertThat(read.statusCode()).isEqualTo(200);
            assertThat(read.headers().firstValue("X-Entry-File"))
                    .contains("%D0%B7%D0%B0%D0%BA%D0%B0%D0%B7/a%2Bb%20100%25.proto");
            assertThat(read.body()).isEqualTo(set);
        }
    }

    private static String registerPath(String subject) {
        return "/protomolt/subjects/" + encode(subject) + "/versions/descriptor-set";
    }

    private static String readPath(String subject) {
        return "/protomolt/subjects/" + encode(subject) + "/descriptor-set";
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static byte[] buildNonCanonicalSet(
            String moneyProto,
            String orderProto,
            String commentMarker) throws Exception {
        CompiledProtos compiled = COMPILER.compile(ProtoSourceSet.builder()
                .add("shop/v1/money.proto", moneyProto, "test")
                .add("shop/v1/order.proto", orderProto, "test")
                .build());
        FileDescriptorProto money = null;
        FileDescriptorProto order = null;
        for (FileDescriptorProto f : compiled.descriptorSet().getFileList()) {
            if ("shop/v1/money.proto".equals(f.getName())) {
                money = f;
            } else if ("shop/v1/order.proto".equals(f.getName())) {
                order = f.toBuilder()
                        .setSourceCodeInfo(SourceCodeInfo.newBuilder()
                                .addLocation(SourceCodeInfo.Location.newBuilder()
                                        .addPath(4)
                                        .addSpan(1)
                                        .addSpan(0)
                                        .addSpan(5)
                                        .setLeadingComments(commentMarker)))
                        .build();
            }
        }
        return FileDescriptorSet.newBuilder()
                .addFile(order)
                .addFile(money)
                .build()
                .toByteArray();
    }

    private static final class CasConflictStore implements SchemaRegistryStore {
        private final InMemorySchemaRegistryStore delegate = new InMemorySchemaRegistryStore();

        @Override
        public DescriptorRegistrationResult registerDescriptorSet(
                DescriptorRegistrationRequest request) {
            throw new ConcurrentRegistrationConflictException(
                    "Simulated concurrent HEAD advance", null);
        }

        @Override public List<String> subjects() { return delegate.subjects(); }
        @Override public List<Integer> versions(String s) { return delegate.versions(s); }
        @Override public Optional<StoredSchema> version(String s, int v) { return delegate.version(s, v); }
        @Override public Optional<StoredSchema> latest(String s) { return delegate.latest(s); }
        @Override public Optional<StoredSchema> byGlobalId(int id) { return delegate.byGlobalId(id); }
        @Override public Optional<StoredSchema> findByContent(String s, String t, List<SchemaReference> r) {
            return delegate.findByContent(s, t, r);
        }
        @Override public StoredSchema register(String s, String t, List<SchemaReference> r) {
            throw new ConcurrentRegistrationConflictException(
                    "Simulated concurrent HEAD advance", null);
        }
        @Override public Optional<String> compatibilityMode(String s) { return delegate.compatibilityMode(s); }
        @Override public void setCompatibilityMode(String s, String m) { delegate.setCompatibilityMode(s, m); }
        @Override public String globalCompatibilityMode() { return delegate.globalCompatibilityMode(); }
        @Override public void setGlobalCompatibilityMode(String m) { delegate.setGlobalCompatibilityMode(m); }
        @Override public void close() { delegate.close(); }
    }
}
