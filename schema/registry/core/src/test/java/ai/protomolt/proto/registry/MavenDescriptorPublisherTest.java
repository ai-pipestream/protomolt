package ai.protomolt.proto.registry;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies deterministic bit-for-bit reproducibility, JAR/POM/checksum/metadata structure,
 * write-once release immutability, {@link OutboundChannelPolicy} enforcement, and credential
 * redaction for {@link MavenDescriptorArtifact} and {@link MavenDescriptorPublisher}.
 */
class MavenDescriptorPublisherTest {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final String COMMON_PROTO = """
            syntax = "proto3";
            package shop.common.v1;
            message Money {
              string currency = 1;
              int64 minor_units = 2;
            }
            """;

    private static final String ORDER_PROTO_V1 = """
            syntax = "proto3";
            package shop.orders.v1;
            import "shop/common/v1/money.proto";
            message Order {
              string order_id = 1;
              shop.common.v1.Money total = 2;
            }
            """;

    private static final String ORDER_PROTO_V2 = """
            syntax = "proto3";
            package shop.orders.v1;
            import "shop/common/v1/money.proto";
            message Order {
              string order_id = 1;
              shop.common.v1.Money total = 2;
              string customer_ref = 3;
            }
            """;

    @TempDir
    Path tempDir;

    private HttpServer httpServer;
    private int port;
    private final Map<String, byte[]> remoteStorage = new ConcurrentHashMap<>();
    private final AtomicReference<String> lastAuthHeader = new AtomicReference<>();
    private final Set<String> failGetPaths = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void setUp() throws IOException {
        remoteStorage.clear();
        failGetPaths.clear();
        lastAuthHeader.set(null);
        httpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        httpServer.createContext("/maven2/", this::handleMavenExchange);
        port = httpServer.getAddress().getPort();
        httpServer.start();
    }

    @AfterEach
    void tearDown() {
        if (httpServer != null) {
            httpServer.stop(0);
        }
    }

    private void handleMavenExchange(HttpExchange exchange) throws IOException {
        lastAuthHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
        String path = exchange.getRequestURI().getRawPath();
        String method = exchange.getRequestMethod();
        if ("GET".equalsIgnoreCase(method) || "HEAD".equalsIgnoreCase(method)) {
            if (failGetPaths.contains(path)) {
                exchange.sendResponseHeaders(500, -1);
                exchange.close();
                return;
            }
            byte[] existing = remoteStorage.get(path);
            if (existing == null) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            if ("HEAD".equalsIgnoreCase(method)) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, existing.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(existing);
            }
            return;
        }
        if ("PUT".equalsIgnoreCase(method)) {
            byte[] body;
            try (InputStream in = exchange.getRequestBody()) {
                body = in.readAllBytes();
            }
            remoteStorage.put(path, body);
            exchange.sendResponseHeaders(201, -1);
            exchange.close();
            return;
        }
        exchange.sendResponseHeaders(405, -1);
        exchange.close();
    }

    @Test
    void rejectsUnsafeOrSnapshotMavenCoordinates() {
        assertThatThrownBy(() -> new MavenCoordinate("com.example", "protos", "1.0.0-SNAPSHOT"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SNAPSHOT");
        assertThatThrownBy(() -> new MavenCoordinate("com..example", "protos", "1.0.0"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MavenCoordinate("com/example", "protos", "1.0.0"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MavenCoordinate("com.example", "../protos", "1.0.0"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MavenCoordinate("com.example", "protos", "1.0.0."))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MavenCoordinate.parse("com.example:protos"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void producesBitForBitReproducibleJarPomAndMetadataAcrossBuildsAndSubjectOrder()
            throws Exception {
        InMemorySchemaRegistryStore storeA = new InMemorySchemaRegistryStore();
        storeA.register("shop/common/v1/money.proto", COMMON_PROTO, List.of());
        storeA.register(
                "shop/orders/v1/order.proto",
                ORDER_PROTO_V1,
                List.of(new SchemaReference(
                        "shop/common/v1/money.proto", "shop/common/v1/money.proto", 1)));

        InMemorySchemaRegistryStore storeB = new InMemorySchemaRegistryStore();
        storeB.register("shop/common/v1/money.proto", COMMON_PROTO, List.of());
        storeB.register(
                "shop/orders/v1/order.proto",
                ORDER_PROTO_V1,
                List.of(new SchemaReference(
                        "shop/common/v1/money.proto", "shop/common/v1/money.proto", 1)));

        MavenCoordinate coord = MavenCoordinate.parse("ai.protomolt.schemas:shop-orders:1.2.0");

        Map<String, Integer> forwardOrder = new LinkedHashMap<>();
        forwardOrder.put("shop/common/v1/money.proto", 1);
        forwardOrder.put("shop/orders/v1/order.proto", 1);

        Map<String, Integer> reverseOrder = new LinkedHashMap<>();
        reverseOrder.put("shop/orders/v1/order.proto", 1);
        reverseOrder.put("shop/common/v1/money.proto", 1);

        MavenDescriptorArtifact first =
                MavenDescriptorArtifact.fromSubjectVersions(storeA, coord, forwardOrder);
        MavenDescriptorArtifact second =
                MavenDescriptorArtifact.fromSubjectVersions(storeB, coord, reverseOrder);

        assertThat(first.jarBytes()).isEqualTo(second.jarBytes());
        assertThat(first.jarSha256()).isEqualTo(second.jarSha256());
        assertThat(first.pomXml()).isEqualTo(second.pomXml());
        assertThat(first.pomSha256()).isEqualTo(second.pomSha256());
        assertThat(first.descriptorSetBytes()).isEqualTo(second.descriptorSetBytes());
        assertThat(first.canonicalFingerprint()).isEqualTo(second.canonicalFingerprint());

        Path repoDir1 = tempDir.resolve("repo-1");
        Path repoDir2 = tempDir.resolve("repo-2");
        MavenDescriptorPublisher publisher = MavenDescriptorPublisher.builder().build();
        MavenDescriptorPublisher.PublicationResult pub1 =
                publisher.publishToDirectory(repoDir1, first);
        MavenDescriptorPublisher.PublicationResult pub2 =
                publisher.publishToDirectory(repoDir2, second);

        assertThat(pub1.replayed()).isFalse();
        assertThat(pub2.replayed()).isFalse();

        Path jar1 = repoDir1.resolve(coord.jarRelativePath());
        Path jar2 = repoDir2.resolve(coord.jarRelativePath());
        assertThat(Files.readAllBytes(jar1)).isEqualTo(Files.readAllBytes(jar2));
        assertThat(Files.readString(repoDir1.resolve(coord.pomRelativePath())))
                .isEqualTo(Files.readString(repoDir2.resolve(coord.pomRelativePath())));
        assertThat(Files.readString(repoDir1.resolve(coord.metadataRelativePath())))
                .isEqualTo(Files.readString(repoDir2.resolve(coord.metadataRelativePath())));
        assertThat(Files.readString(repoDir1.resolve(coord.jarRelativePath() + ".sha256")))
                .isEqualTo(first.jarSha256());
        assertThat(Files.readString(repoDir1.resolve(coord.jarRelativePath() + ".sha1")))
                .isEqualTo(first.jarSha1());

        try (ZipFile zip = new ZipFile(jar1.toFile())) {
            ZipEntry manifest = zip.getEntry(MavenDescriptorArtifact.MANIFEST_ENTRY);
            ZipEntry descEntry = zip.getEntry(MavenDescriptorArtifact.DESCRIPTOR_SET_ENTRY);
            ZipEntry metaEntry = zip.getEntry(MavenDescriptorArtifact.METADATA_ENTRY);
            ZipEntry moneyProto = zip.getEntry("shop/common/v1/money.proto");
            ZipEntry orderProto = zip.getEntry("shop/orders/v1/order.proto");
            assertThat(manifest).isNotNull();
            assertThat(descEntry).isNotNull();
            assertThat(metaEntry).isNotNull();
            assertThat(moneyProto).isNotNull();
            assertThat(orderProto).isNotNull();

            byte[] descBytes = zip.getInputStream(descEntry).readAllBytes();
            FileDescriptorSet parsedSet = FileDescriptorSet.parseFrom(descBytes);
            assertThat(DescriptorFingerprints.fingerprint(parsedSet))
                    .isEqualTo(first.canonicalFingerprint());
            BinaryDescriptorValidator.validate(
                    "shop/orders/v1/order.proto",
                    ByteString.copyFrom(descBytes),
                    "shop/orders/v1/order.proto");
        }
    }

    @Test
    void enforcesWriteOnceImmutabilityOnLocalDirectoryAndRemoteHttpRepositories()
            throws Exception {
        ByteString binaryV1 = COMPILER.compile(ProtoSourceSet.builder()
                        .add("shop/common/v1/money.proto", COMMON_PROTO, "test")
                        .add("shop/orders/v1/order.proto", ORDER_PROTO_V1, "test")
                        .build())
                .descriptorSet()
                .toByteString();
        ByteString binaryV2 = COMPILER.compile(ProtoSourceSet.builder()
                        .add("shop/common/v1/money.proto", COMMON_PROTO, "test")
                        .add("shop/orders/v1/order.proto", ORDER_PROTO_V2, "test")
                        .build())
                .descriptorSet()
                .toByteString();

        MavenCoordinate coord = new MavenCoordinate("com.example", "orders-desc", "1.0.0");
        MavenDescriptorArtifact v1Artifact = MavenDescriptorArtifact.fromDescriptorSet(
                coord, "shop/orders/v1/order.proto", binaryV1, "shop/orders/v1/order.proto");
        MavenDescriptorArtifact divergentSameCoord = MavenDescriptorArtifact.fromDescriptorSet(
                coord, "shop/orders/v1/order.proto", binaryV2, "shop/orders/v1/order.proto");

        OutboundChannelPolicy allowLoopback = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        MavenDescriptorPublisher publisher = MavenDescriptorPublisher.builder()
                .outboundPolicy(allowLoopback)
                .bearerToken("super-secret-publish-token")
                .build();

        // 1. Local directory repository: publish -> idempotent replay -> conflict refusal on altered bytes
        Path dirRepo = tempDir.resolve("dir-repo");
        assertThat(publisher.publishToDirectory(dirRepo, v1Artifact).replayed()).isFalse();
        assertThat(publisher.publishToDirectory(dirRepo, v1Artifact).replayed()).isTrue();
        assertThatThrownBy(() -> publisher.publishToDirectory(dirRepo, divergentSameCoord))
                .isInstanceOf(MavenPublicationConflictException.class)
                .hasMessageContaining("com.example:orders-desc:1.0.0");
        assertThat(Files.readAllBytes(dirRepo.resolve(coord.jarRelativePath())))
                .isEqualTo(v1Artifact.jarBytes().toByteArray());

        // 2. Remote HTTP repository: publish -> idempotent replay -> conflict refusal without overwriting
        URI remoteUri = URI.create("http://127.0.0.1:" + port + "/maven2/");
        MavenDescriptorPublisher.PublicationResult remoteFirst =
                publisher.publishToRemote(remoteUri, v1Artifact);
        assertThat(remoteFirst.replayed()).isFalse();
        assertThat(lastAuthHeader.get()).isEqualTo("Bearer super-secret-publish-token");
        assertThat(publisher.toString()).doesNotContain("super-secret-publish-token");

        MavenDescriptorPublisher.PublicationResult remoteReplay =
                publisher.publishToRemote(remoteUri, v1Artifact);
        assertThat(remoteReplay.replayed()).isTrue();

        assertThatThrownBy(() -> publisher.publishToRemote(remoteUri, divergentSameCoord))
                .isInstanceOf(MavenPublicationConflictException.class)
                .satisfies(ex -> assertThat(ex.getMessage())
                        .contains("com.example:orders-desc:1.0.0")
                        .doesNotContain("super-secret-publish-token"));
        assertThat(remoteStorage.get("/maven2/" + coord.jarRelativePath()))
                .isEqualTo(v1Artifact.jarBytes().toByteArray());
    }

    @Test
    void remoteMetadataAndPomReadsFailClosedOnANon404Response() {
        InMemorySchemaRegistryStore store = new InMemorySchemaRegistryStore();
        store.register("shop/common/v1/money.proto", COMMON_PROTO, List.of());
        MavenCoordinate published = new MavenCoordinate("com.example", "money-proto", "1.0.0");
        MavenCoordinate next = new MavenCoordinate("com.example", "money-proto", "1.0.1");
        MavenCoordinate classified = new MavenCoordinate("com.example", "money-proto", "1.0.2", "sources");
        MavenDescriptorArtifact publishedArtifact =
                MavenDescriptorArtifact.fromSubject(store, published, "shop/common/v1/money.proto");
        MavenDescriptorArtifact nextArtifact =
                MavenDescriptorArtifact.fromSubject(store, next, "shop/common/v1/money.proto");
        MavenDescriptorArtifact classifiedArtifact =
                MavenDescriptorArtifact.fromSubject(store, classified, "shop/common/v1/money.proto");

        OutboundChannelPolicy allowLoopback = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        MavenDescriptorPublisher publisher = MavenDescriptorPublisher.builder()
                .outboundPolicy(allowLoopback)
                .build();
        URI remoteUri = URI.create("http://127.0.0.1:" + port + "/maven2/");
        assertThat(publisher.publishToRemote(remoteUri, publishedArtifact).replayed()).isFalse();
        String metadataPath = "/maven2/" + published.metadataRelativePath();
        byte[] metadataBefore = remoteStorage.get(metadataPath);
        assertThat(metadataBefore).isNotNull();

        failGetPaths.add(metadataPath);
        assertThatThrownBy(() -> publisher.publishToRemote(remoteUri, nextArtifact))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("HTTP 500")
                .hasMessageContaining("maven-metadata.xml");
        assertThat(remoteStorage.get(metadataPath)).isEqualTo(metadataBefore);
        assertThat(remoteStorage).doesNotContainKey("/maven2/" + next.jarRelativePath());

        failGetPaths.clear();
        failGetPaths.add("/maven2/" + classified.pomRelativePath());
        assertThatThrownBy(() -> publisher.publishToRemote(remoteUri, classifiedArtifact))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("HTTP 500")
                .hasMessageContaining("POM");
        assertThat(remoteStorage).doesNotContainKey("/maven2/" + classified.jarRelativePath());
    }

    @Test
    void refusesARepositoryUriWithAQueryOrFragmentInsteadOfUploadingBesideIt() {
        InMemorySchemaRegistryStore store = new InMemorySchemaRegistryStore();
        store.register("shop/common/v1/money.proto", COMMON_PROTO, List.of());
        MavenDescriptorArtifact artifact = MavenDescriptorArtifact.fromSubject(
                store, new MavenCoordinate("com.example", "money-proto", "1.0.0"),
                "shop/common/v1/money.proto");
        MavenDescriptorPublisher publisher = MavenDescriptorPublisher.builder()
                .outboundPolicy(OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build())
                .build();

        for (String suffix : List.of(
                "/maven2/releases?token=topsecret", "/maven2/releases/?", "/maven2/releases#topsecret")) {
            assertThatThrownBy(() -> publisher.publishToRemote(
                    URI.create("http://127.0.0.1:" + port + suffix), artifact))
                    .as(suffix)
                    .isInstanceOf(OutboundChannelPolicyException.class)
                    .hasMessageContaining("query or a fragment")
                    .satisfies(e -> assertThat(e.getMessage()).doesNotContain("topsecret"));
        }
        assertThat(remoteStorage).isEmpty();
    }

    @Test
    void enforcesOutboundChannelPolicyCidrDnsRebindingPayloadBoundsAndUserinfoRefusal() {
        InMemorySchemaRegistryStore store = new InMemorySchemaRegistryStore();
        store.register("shop/common/v1/money.proto", COMMON_PROTO, List.of());
        MavenCoordinate coord = new MavenCoordinate("com.example", "money-proto", "1.0.0");
        MavenDescriptorArtifact artifact = MavenDescriptorArtifact.fromSubject(
                store, coord, "shop/common/v1/money.proto");

        // Default policy blocks loopback & private addresses
        MavenDescriptorPublisher defaultPublisher = MavenDescriptorPublisher.builder().build();
        assertThatThrownBy(() -> defaultPublisher.publishToRemote(
                URI.create("http://127.0.0.1:" + port + "/maven2/"), artifact))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("loopback");

        // Embedded userinfo is refused and sanitized
        OutboundChannelPolicy allowLoopback = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("127.0.0.1", "maven.allowed.example"))
                .build();
        MavenDescriptorPublisher policyPublisher = MavenDescriptorPublisher.builder()
                .outboundPolicy(allowLoopback)
                .build();
        assertThatThrownBy(() -> policyPublisher.publishToRemote(
                URI.create("http://user:topsecret@127.0.0.1:" + port + "/maven2/"), artifact))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("topsecret"));

        // DNS rebinding to private 10.0.0.99 fails closed before socket connect
        AtomicReference<InetAddress> dnsIp =
                new AtomicReference<>(InetAddress.ofLiteral("10.0.0.99"));
        OutboundHttpClient rebindingClient = new OutboundHttpClient(
                allowLoopback, host -> new InetAddress[]{dnsIp.get()});
        MavenDescriptorPublisher rebindingPublisher = MavenDescriptorPublisher.builder()
                .outboundHttpClient(rebindingClient)
                .build();
        assertThatThrownBy(() -> rebindingPublisher.publishToRemote(
                URI.create("http://maven.allowed.example:" + port + "/maven2/"), artifact))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("private");

        // Outbound byte ceiling blocks oversized JAR upload
        OutboundChannelPolicy tinyOutbound = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxOutboundMessageBytes(64)
                .build();
        MavenDescriptorPublisher tinyPublisher = MavenDescriptorPublisher.builder()
                .outboundPolicy(tinyOutbound)
                .build();
        assertThatThrownBy(() -> tinyPublisher.publishToRemote(
                URI.create("http://127.0.0.1:" + port + "/maven2/"), artifact))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("outbound HTTP payload");
    }

    @Test
    void serializesConcurrentDirectoryPublishesEnforcingConflictDetectionAndMetadataMerge()
            throws Exception {
        ByteString binaryV1 = COMPILER.compile(ProtoSourceSet.builder()
                        .add("shop/common/v1/money.proto", COMMON_PROTO, "test")
                        .add("shop/orders/v1/order.proto", ORDER_PROTO_V1, "test")
                        .build())
                .descriptorSet()
                .toByteString();
        ByteString binaryV2 = COMPILER.compile(ProtoSourceSet.builder()
                        .add("shop/common/v1/money.proto", COMMON_PROTO, "test")
                        .add("shop/orders/v1/order.proto", ORDER_PROTO_V2, "test")
                        .build())
                .descriptorSet()
                .toByteString();

        MavenCoordinate sameCoord = new MavenCoordinate("com.example", "concurrent-desc", "1.0.0");
        MavenDescriptorArtifact first = MavenDescriptorArtifact.fromDescriptorSet(
                sameCoord, "shop/orders/v1/order.proto", binaryV1, "shop/orders/v1/order.proto");
        MavenDescriptorArtifact divergent = MavenDescriptorArtifact.fromDescriptorSet(
                sameCoord, "shop/orders/v1/order.proto", binaryV2, "shop/orders/v1/order.proto");

        Path dirRepo = tempDir.resolve("concurrent-dir-repo");
        MavenDescriptorPublisher pubA = MavenDescriptorPublisher.builder().build();
        MavenDescriptorPublisher pubB = MavenDescriptorPublisher.builder().build();
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            Future<Throwable> f1 = pool.submit(() -> {
                start.await();
                try {
                    pubA.publishToDirectory(dirRepo, first);
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            Future<Throwable> f2 = pool.submit(() -> {
                start.await();
                try {
                    pubB.publishToDirectory(dirRepo, divergent);
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });
            start.countDown();
            List<Throwable> outcomes = new java.util.ArrayList<>();
            if (f1.get() != null) {
                outcomes.add(f1.get());
            }
            if (f2.get() != null) {
                outcomes.add(f2.get());
            }
            assertThat(outcomes)
                    .hasSize(1)
                    .first()
                    .isInstanceOf(MavenPublicationConflictException.class);
        }

        MavenCoordinate v19 = new MavenCoordinate("com.example", "concurrent-desc", "1.9");
        MavenCoordinate v110 = new MavenCoordinate("com.example", "concurrent-desc", "1.10");
        MavenDescriptorArtifact a19 = MavenDescriptorArtifact.fromDescriptorSet(
                v19, "shop/orders/v1/order.proto", binaryV1, "shop/orders/v1/order.proto");
        MavenDescriptorArtifact a110 = MavenDescriptorArtifact.fromDescriptorSet(
                v110, "shop/orders/v1/order.proto", binaryV2, "shop/orders/v1/order.proto");
        CountDownLatch metaStart = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            Future<?> m1 = pool.submit(() -> {
                metaStart.await();
                return pubA.publishToDirectory(dirRepo, a19);
            });
            Future<?> m2 = pool.submit(() -> {
                metaStart.await();
                return pubB.publishToDirectory(dirRepo, a110);
            });
            metaStart.countDown();
            m1.get();
            m2.get();
        }
        String metadataXml = Files.readString(dirRepo.resolve(sameCoord.metadataRelativePath()));
        assertThat(metadataXml)
                .contains("<version>1.0.0</version>")
                .contains("<version>1.9</version>")
                .contains("<version>1.10</version>");
    }

    @Test
    void aBundledSubjectAnotherOneReferencesIsPackagedOnceUnderItsImportPath() {
        String order = """
                syntax = "proto3";
                package shop.orders.v1;
                import "common/money.proto";
                message Order { shop.common.v1.Money total = 1; }
                """;
        try (var store = new InMemorySchemaRegistryStore()) {
            store.register("money-value", COMMON_PROTO, List.of());
            store.register("order-value", order,
                    List.of(new SchemaReference("common/money.proto", "money-value", 1)));

            MavenDescriptorArtifact bundle = MavenDescriptorArtifact.fromSubjects(
                    store,
                    new MavenCoordinate("com.example", "bundle", "1.0.0"),
                    List.of("money-value", "order-value"));

            assertThat(bundle.protoFiles())
                    .containsExactly(
                            Map.entry("common/money.proto", COMMON_PROTO),
                            Map.entry("order-value.proto", order));
            assertThat(bundle.subjects())
                    .extracting(MavenDescriptorArtifact.SubjectProvenance::subject)
                    .containsExactly("money-value", "order-value");
        }
    }

    @Test
    void aBundledSubjectReferencedAtAnotherVersionIsRefused() {
        String order = """
                syntax = "proto3";
                package shop.orders.v1;
                import "common/money.proto";
                message Order { shop.common.v1.Money total = 1; }
                """;
        try (var store = new InMemorySchemaRegistryStore()) {
            store.register("money-value", COMMON_PROTO, List.of());
            store.register("order-value", order,
                    List.of(new SchemaReference("common/money.proto", "money-value", 1)));
            store.register("money-value",
                    COMMON_PROTO.replace("int64 minor_units = 2;",
                            "int64 minor_units = 2;\n  string note = 3;"),
                    List.of());

            // Order needs version 1 of Money; the bundle asks for version 2 beside it.
            assertThatThrownBy(() -> MavenDescriptorArtifact.fromSubjects(
                    store,
                    new MavenCoordinate("com.example", "bundle", "1.0.0"),
                    List.of("money-value", "order-value")))
                    .isInstanceOf(InvalidSchemaException.class);
        }
    }
}
