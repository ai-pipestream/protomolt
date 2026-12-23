package ai.protomolt.proto.acquire.gather.maven;

import ai.protomolt.proto.acquire.gather.GatheringDescriptorLoader;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.MavenCoordinate;
import ai.protomolt.proto.registry.MavenDescriptorArtifact;
import ai.protomolt.proto.registry.MavenDescriptorPublisher;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionRequest;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.ZipFile;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Qualifies a clean external Maven consumer ({@link MavenProtoGatherer} and
 * {@link GatheringDescriptorLoader} with a cold, empty local {@code .m2} repository cache)
 * resolving versioned descriptor artifacts published from a promoted registry scope branch over
 * HTTP under {@link OutboundChannelPolicy}.
 */
class MavenPublishedConsumerQualificationTest {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final String ADDRESS_PROTO = """
            syntax = "proto3";
            package qualify.checkout.v1;
            option java_package = "com.example.qualify.checkout.v1";
            message ShippingAddress {
              string country_code = 1;
              string postal_code = 2;
            }
            """;

    private static final String CART_PROTO = """
            syntax = "proto3";
            package qualify.checkout.v1;
            option java_package = "com.example.qualify.checkout.v1";
            import "qualify/checkout/v1/address.proto";
            import "google/protobuf/timestamp.proto";
            message CheckoutOrder {
              string checkout_id = 1;
              ShippingAddress destination = 2;
              google.protobuf.Timestamp placed_at = 3;
            }
            """;

    private static final String RECEIPT_PROTO = """
            syntax = "proto3";
            package qualify.receipt.v1;
            message SettlementReceipt {
              string settlement_id = 1;
              int64 amount_minor = 2;
            }
            """;

    @TempDir
    Path tempDir;

    private HttpServer mavenHttpServer;
    private URI remoteMavenUri;
    private final Map<String, byte[]> hostedMavenFiles = new ConcurrentHashMap<>();

    @BeforeEach
    void setUp() throws IOException {
        hostedMavenFiles.clear();
        mavenHttpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mavenHttpServer.createContext("/maven-releases/", this::serveMavenRepository);
        mavenHttpServer.start();
        remoteMavenUri = URI.create(
                "http://127.0.0.1:" + mavenHttpServer.getAddress().getPort() + "/maven-releases/");
    }

    @AfterEach
    void tearDown() {
        if (mavenHttpServer != null) {
            mavenHttpServer.stop(0);
        }
    }

    private void serveMavenRepository(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getRawPath();
        String method = exchange.getRequestMethod();
        if ("GET".equalsIgnoreCase(method) || "HEAD".equalsIgnoreCase(method)) {
            byte[] payload = hostedMavenFiles.get(path);
            if (payload == null) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            if ("HEAD".equalsIgnoreCase(method)) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
            return;
        }
        if ("PUT".equalsIgnoreCase(method)) {
            try (InputStream in = exchange.getRequestBody()) {
                hostedMavenFiles.put(path, in.readAllBytes());
            }
            exchange.sendResponseHeaders(201, -1);
            exchange.close();
            return;
        }
        exchange.sendResponseHeaders(405, -1);
        exchange.close();
    }

    @Test
    void cleanExternalConsumerResolvesPublishedMavenArtifactsOverHttpAndMatchesCanonicalFingerprints()
            throws Exception {
        OutboundChannelPolicy loopbackPolicy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();

        String addrSub = "qualify/checkout/v1/address.proto";
        String cartSub = "qualify/checkout/v1/cart.proto";
        String receiptSub = "qualify/receipt/v1/settlement.proto";

        ByteString compiledReceiptSet = COMPILER.compile(ProtoSourceSet.builder()
                        .add(receiptSub, RECEIPT_PROTO, "qualify")
                        .build())
                .descriptorSet()
                .toByteString();

        MavenDescriptorArtifact publishedCheckout;
        MavenDescriptorArtifact publishedReceipt;

        // 1. Register on scope branch 'team-checkout', promote to main, and publish to HTTP Maven repo
        try (GitSchemaRegistryStore gitStore = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("producer-git-registry"))
                .bareInit(true)
                .writeGate(new CompatibilityWriteGate())
                .build()) {
            SchemaRegistryStore scoped = gitStore.forScope("team-checkout");
            scoped.register(addrSub, ADDRESS_PROTO, List.of());
            scoped.register(cartSub, CART_PROTO, List.of(new SchemaReference(addrSub, addrSub, 1)));
            scoped.registerDescriptorSet(new DescriptorRegistrationRequest(
                    receiptSub, compiledReceiptSet, receiptSub, "op-qualify-1"));

            gitStore.promoteScope(
                    ScopePromotionRequest.selectedSubjects(
                            "team-checkout", Set.of(cartSub, receiptSub)));

            MavenDescriptorPublisher publisher = MavenDescriptorPublisher.builder()
                    .outboundPolicy(loopbackPolicy)
                    .build();

            publishedCheckout = MavenDescriptorArtifact.fromSubject(
                    gitStore,
                    MavenCoordinate.parse("com.example.qualify:checkout-descriptors:2.1.0"),
                    cartSub);
            publishedReceipt = MavenDescriptorArtifact.fromSubject(
                    gitStore,
                    MavenCoordinate.parse("com.example.qualify:receipt-descriptors:1.0.0:proto"),
                    receiptSub);

            assertThat(publisher.publishToRemote(remoteMavenUri, publishedCheckout).replayed())
                    .isFalse();
            assertThat(publisher.publishToRemote(remoteMavenUri, publishedReceipt).replayed())
                    .isFalse();
        }

        // 2. Clean external consumer with cold, empty local .m2 cache resolves both coordinates over HTTP
        Path cleanConsumerLocalM2 = Files.createDirectories(tempDir.resolve("clean-consumer-m2"));
        assertThat(Files.list(cleanConsumerLocalM2).toList()).isEmpty();

        MavenProtoGatherer consumerGatherer = MavenProtoGatherer.builder()
                .coordinate("com.example.qualify:checkout-descriptors:2.1.0")
                .coordinate("com.example.qualify:receipt-descriptors:1.0.0:proto")
                .repositories(List.of(remoteMavenUri.toString()))
                .localRepository(cleanConsumerLocalM2)
                .outboundPolicy(loopbackPolicy)
                .build();

        ProtoSourceSet resolvedSources = consumerGatherer.gather();
        assertThat(resolvedSources.paths())
                .containsExactlyInAnyOrder(addrSub, cartSub, receiptSub);

        CompiledProtos consumerCompiled = COMPILER.compile(resolvedSources);
        Descriptor checkoutOrder = findMessage(
                consumerCompiled.fileDescriptors(), "qualify.checkout.v1.CheckoutOrder");
        assertThat(checkoutOrder.findFieldByName("destination").getMessageType().getFullName())
                .isEqualTo("qualify.checkout.v1.ShippingAddress");
        assertThat(checkoutOrder.findFieldByName("placed_at").getMessageType().getFullName())
                .isEqualTo("google.protobuf.Timestamp");
        assertThat(checkoutOrder.getFile().getOptions().getJavaPackage())
                .isEqualTo("com.example.qualify.checkout.v1");

        // Verify exact DescriptorFingerprints equivalence between producer artifact and consumer compilation
        CompiledProtos checkoutOnlyCompiled = COMPILER.compile(ProtoSourceSet.builder()
                .add(resolvedSources.get(addrSub).orElseThrow())
                .add(resolvedSources.get(cartSub).orElseThrow())
                .build());
        assertThat(DescriptorFingerprints.fingerprint(checkoutOnlyCompiled.descriptorSet()))
                .isEqualTo(publishedCheckout.canonicalFingerprint());

        // Also verify binary descriptor consumer reading META-INF/protomolt/descriptor-set.pb from cached JAR
        Path cachedCheckoutJar = cleanConsumerLocalM2.resolve(
                publishedCheckout.coordinate().jarRelativePath());
        assertThat(cachedCheckoutJar).isRegularFile();
        assertThat(Files.readAllBytes(cachedCheckoutJar))
                .isEqualTo(publishedCheckout.jarBytes().toByteArray());
        try (ZipFile zip = new ZipFile(cachedCheckoutJar.toFile())) {
            byte[] embeddedPb = zip.getInputStream(
                    zip.getEntry(MavenDescriptorArtifact.DESCRIPTOR_SET_ENTRY)).readAllBytes();
            FileDescriptorSet parsedEmbedded = FileDescriptorSet.parseFrom(embeddedPb);
            assertThat(DescriptorFingerprints.fingerprint(parsedEmbedded))
                    .isEqualTo(publishedCheckout.canonicalFingerprint());
        }

        // Verify GatheringDescriptorLoader SPI integration over the clean external consumer
        GatheringDescriptorLoader loader = new GatheringDescriptorLoader(consumerGatherer);
        List<FileDescriptor> loadedDescriptors = loader.loadDescriptors();
        assertThat(findMessage(loadedDescriptors, "qualify.receipt.v1.SettlementReceipt")
                .findFieldByName("amount_minor").getNumber()).isEqualTo(2);
    }

    private static Descriptor findMessage(List<FileDescriptor> files, String fullName) {
        return files.stream()
                .flatMap(f -> f.getMessageTypes().stream())
                .filter(d -> d.getFullName().equals(fullName))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing message " + fullName));
    }
}
