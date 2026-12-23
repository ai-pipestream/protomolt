package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.acquire.gather.maven.MavenProtoGatherer;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.MavenCoordinate;
import ai.protomolt.proto.registry.MavenDescriptorArtifact;
import ai.protomolt.proto.registry.MavenDescriptorPublisher;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionRequest;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionResult;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.StoreFederationPeer;
import ai.protomolt.proto.registry.StoredSchemaSources;
import ai.protomolt.proto.schema.confluent.ConfluentFederationPeer;
import ai.protomolt.proto.schema.confluent.ConfluentSchemaRegistryLoader;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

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
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end Testcontainers qualification combining branch-per-scope registry isolation, atomic
 * promotion to {@code main}, reproducible Maven descriptor publication, clean external
 * {@link MavenProtoGatherer} consumer resolution over HTTP, and bidirectional subject-selective
 * federation across {@link GitSchemaRegistryStore}, Confluent Schema Registry (Redpanda), and
 * Apicurio Registry v3.
 */
@Tag("integration")
@Testcontainers
class BranchScopeMavenThreeWayIntegrationTest {

    @Container
    static final ApicurioRegistryContainer APICURIO = new ApicurioRegistryContainer();

    @Container
    static final RedpandaContainer CONFLUENT = new RedpandaContainer(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.redpanda.image",
                    "docker.redpanda.com/redpandadata/redpanda:v26.3.2")))
            .waitingFor(Wait.forHttp("/subjects").forPort(8081).forStatusCode(200));

    private static final OutboundChannelPolicy LOOPBACK_POLICY =
            OutboundAllowedCidrs.policy("127.0.0.0/8,::1/128", "test");
    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    @TempDir
    Path tempDir;

    private HttpServer mavenHttpServer;
    private URI mavenRepoUri;
    private final Map<String, byte[]> hostedMavenObjects = new ConcurrentHashMap<>();

    @BeforeEach
    void setUp() throws IOException {
        hostedMavenObjects.clear();
        mavenHttpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mavenHttpServer.createContext("/maven2/", this::handleMavenExchange);
        mavenHttpServer.start();
        mavenRepoUri = URI.create(
                "http://127.0.0.1:" + mavenHttpServer.getAddress().getPort() + "/maven2/");
    }

    @AfterEach
    void tearDown() {
        if (mavenHttpServer != null) {
            mavenHttpServer.stop(0);
        }
    }

    private void handleMavenExchange(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getRawPath();
        String method = exchange.getRequestMethod();
        if ("GET".equalsIgnoreCase(method) || "HEAD".equalsIgnoreCase(method)) {
            byte[] found = hostedMavenObjects.get(path);
            if (found == null) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            if ("HEAD".equalsIgnoreCase(method)) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, found.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(found);
            }
            return;
        }
        if ("PUT".equalsIgnoreCase(method)) {
            try (InputStream in = exchange.getRequestBody()) {
                hostedMavenObjects.put(path, in.readAllBytes());
            }
            exchange.sendResponseHeaders(201, -1);
            exchange.close();
            return;
        }
        exchange.sendResponseHeaders(405, -1);
        exchange.close();
    }

    @Test
    void qualifiesBranchScopePromotionMavenPublicationCleanConsumerAndThreeWaySelectiveRoundTrip()
            throws Exception {
        String runId = UUID.randomUUID().toString().substring(0, 8);
        String prefix = "e2e-" + runId + "-";
        String groupId = "protomolt-e2e-" + runId;

        String moneySub = prefix + "money.proto";
        String ledgerSub = prefix + "ledger.proto";
        String binaryAuditSub = prefix + "binary_audit.proto";
        String draftScopeOnlySub = prefix + "draft_experiment.proto";
        String unselectedMainSub = prefix + "main_internal.proto";

        String moneyProto = """
                syntax = "proto3";
                package e2e.finance.v1;
                option java_package = "com.example.e2e.finance.v1";
                message MonetaryValue {
                  string currency = 1;
                  int64 minor_amount = 2;
                }
                """;
        String ledgerV1 = "syntax = \"proto3\";\npackage e2e.finance.v1;\n"
                + "option java_package = \"com.example.e2e.finance.v1\";\nimport \""
                + moneySub + "\";\nmessage LedgerEntry {\n"
                + "  string entry_id = 1;\n  MonetaryValue amount = 2;\n}\n";
        String ledgerV2 = "syntax = \"proto3\";\npackage e2e.finance.v1;\n"
                + "option java_package = \"com.example.e2e.finance.v1\";\nimport \""
                + moneySub + "\";\nmessage LedgerEntry {\n"
                + "  string entry_id = 1;\n  MonetaryValue amount = 2;\n"
                + "  string cost_center = 3;\n}\n";
        String binaryAuditProto = """
                syntax = "proto3";
                package e2e.audit.v1;
                message SignedAudit {
                  string audit_id = 1;
                  bytes digest = 2;
                }
                """;

        ByteString binaryAuditBytes = COMPILER.compile(ProtoSourceSet.builder()
                        .add(binaryAuditSub, binaryAuditProto, "e2e")
                        .build())
                .descriptorSet()
                .toByteString();

        String apicurioUrl = ApicurioDescriptorLoaderIntegrationTest
                .configuredRegistryUrl(APICURIO.getUrl());
        URI confluentUri = URI.create(CONFLUENT.getSchemaRegistryAddress());

        ConfluentFederationPeer confluentPeer = ConfluentFederationPeer.builder(confluentUri)
                .outboundPolicy(LOOPBACK_POLICY)
                .build();
        ApicurioFederationPeer apicurioPeer = ApicurioFederationPeer.builder()
                .registryUrl(apicurioUrl)
                .groupId(groupId)
                .outboundPolicy(LOOPBACK_POLICY)
                .build();
        MavenDescriptorPublisher mavenPublisher = MavenDescriptorPublisher.builder()
                .outboundPolicy(LOOPBACK_POLICY)
                .build();

        Path gitDir = tempDir.resolve("e2e-git-registry");
        MavenCoordinate v1Coord = new MavenCoordinate(
                "ai.protomolt.e2e", "finance-ledger-" + runId, "1.0.0");
        MavenCoordinate v2Coord = new MavenCoordinate(
                "ai.protomolt.e2e", "finance-ledger-" + runId, "1.1.0");

        MavenDescriptorArtifact publishedV1;
        MavenDescriptorArtifact publishedV2;

        try (GitSchemaRegistryStore gitStore = GitSchemaRegistryStore.builder()
                .repositoryDir(gitDir)
                .bareInit(true)
                .writeGate(new CompatibilityWriteGate())
                .build()) {

            // Seed main with an internal unselected subject
            gitStore.register(unselectedMainSub, moneyProto, List.of());

            // 1. Register schemas on scope branch 'finance-v1' + isolated sibling scope 'experimental'
            SchemaRegistryStore financeScope = gitStore.forScope("finance-v1");
            financeScope.register(moneySub, moneyProto, List.of());
            financeScope.register(
                    ledgerSub, ledgerV1, List.of(new SchemaReference(moneySub, moneySub, 1)));
            financeScope.registerDescriptorSet(new DescriptorRegistrationRequest(
                    binaryAuditSub, binaryAuditBytes, binaryAuditSub, "op-e2e-audit-1"));

            SchemaRegistryStore experimentalScope = gitStore.forScope("experimental");
            experimentalScope.setGlobalCompatibilityMode("NONE");
            experimentalScope.register(draftScopeOnlySub, moneyProto, List.of());

            // Verify main is completely untouched prior to promotion
            assertThat(gitStore.subjects()).containsExactly(unselectedMainSub);

            // 2. Atomically promote selected subjects {ledgerSub, binaryAuditSub} (+ transitive moneySub) to main
            ScopePromotionResult promotion = gitStore.promoteScope(
                    ScopePromotionRequest.selectedSubjects(
                            "finance-v1", Set.of(ledgerSub, binaryAuditSub)));
            assertThat(promotion.noop()).isFalse();
            assertThat(promotion.promoted()).hasSize(3);
            assertThat(gitStore.subjects())
                    .containsExactlyInAnyOrder(
                            unselectedMainSub, moneySub, ledgerSub, binaryAuditSub)
                    .doesNotContain(draftScopeOnlySub);

            // 3. Publish promoted ledger v1 to HTTP Maven repository & verify clean external consumer 1.0.0
            publishedV1 = MavenDescriptorArtifact.fromSubject(gitStore, v1Coord, ledgerSub);
            assertThat(mavenPublisher.publishToRemote(mavenRepoUri, publishedV1).replayed())
                    .isFalse();

            // 4. Mirror selected {ledgerSub, binaryAuditSub} from Git main -> Confluent -> Apicurio
            assertThat(SelectiveRegistryFederation.mirrorSelected(
                    StoreFederationPeer.of(gitStore, "git"),
                    confluentPeer,
                    Set.of(ledgerSub, binaryAuditSub)).hasConflicts()).isFalse();
            assertThat(SelectiveRegistryFederation.mirrorSelected(
                    confluentPeer,
                    apicurioPeer,
                    Set.of(ledgerSub, binaryAuditSub)).hasConflicts()).isFalse();

            assertThat(confluentPeer.subjects())
                    .contains(moneySub, ledgerSub, binaryAuditSub)
                    .doesNotContain(unselectedMainSub, draftScopeOnlySub);
            assertThat(apicurioPeer.subjects())
                    .contains(moneySub, ledgerSub, binaryAuditSub)
                    .doesNotContain(unselectedMainSub, draftScopeOnlySub);

            // 5. Evolve compatible ledgerV2 on Apicurio, mirror back Apicurio -> Confluent -> Git main
            apicurioPeer.registerTextVersion(
                    ledgerSub,
                    ledgerV2,
                    List.of(new FederatedReference(moneySub, moneySub, "1")));
            assertThat(SelectiveRegistryFederation.mirrorSelected(
                    apicurioPeer, confluentPeer, Set.of(ledgerSub)).totalVersionsMirrored())
                    .isEqualTo(1);
            assertThat(SelectiveRegistryFederation.mirrorSelected(
                    apicurioPeer,
                    StoreFederationPeer.of(gitStore, "git"),
                    Set.of(ledgerSub)).totalVersionsMirrored())
                    .isEqualTo(1);

            // 6. Publish evolved ledger v2 as Maven release 1.1.0
            publishedV2 = MavenDescriptorArtifact.fromSubject(gitStore, v2Coord, ledgerSub);
            assertThat(mavenPublisher.publishToRemote(mavenRepoUri, publishedV2).replayed())
                    .isFalse();
        }

        // 7. Clean external consumer resolves both 1.0.0 and 1.1.0 from HTTP Maven repository
        ProtoSourceSet externalV1Sources = MavenProtoGatherer.builder()
                .coordinate(v1Coord.toCanonicalString())
                .repositories(List.of(mavenRepoUri.toString()))
                .localRepository(Files.createDirectories(tempDir.resolve("clean-m2-v1")))
                .outboundPolicy(LOOPBACK_POLICY)
                .build()
                .gather();
        CompiledProtos externalV1Compiled = COMPILER.compile(externalV1Sources);
        assertThat(DescriptorFingerprints.fingerprint(externalV1Compiled.descriptorSet()))
                .isEqualTo(publishedV1.canonicalFingerprint());

        ProtoSourceSet externalV2Sources = MavenProtoGatherer.builder()
                .coordinate(v2Coord.toCanonicalString())
                .repositories(List.of(mavenRepoUri.toString()))
                .localRepository(Files.createDirectories(tempDir.resolve("clean-m2-v2")))
                .outboundPolicy(LOOPBACK_POLICY)
                .build()
                .gather();
        CompiledProtos externalV2Compiled = COMPILER.compile(externalV2Sources);
        assertThat(DescriptorFingerprints.fingerprint(externalV2Compiled.descriptorSet()))
                .isEqualTo(publishedV2.canonicalFingerprint());

        // 8. Reopen Git store from disk and assert identical v2 schema across Git, Confluent, Apicurio, and Maven consumer
        try (GitSchemaRegistryStore reopenedGit = GitSchemaRegistryStore.builder()
                .repositoryDir(gitDir)
                .build();
             ConfluentSchemaRegistryLoader confluentLoader =
                     new ConfluentSchemaRegistryLoader(confluentUri, LOOPBACK_POLICY)) {
            CompiledProtos gitCompiled = COMPILER.compile(
                    StoredSchemaSources.resolve(
                            reopenedGit, reopenedGit.latest(ledgerSub).orElseThrow()).sources());
            ApicurioDescriptorLoader apicurioLoader = ApicurioDescriptorLoader.builder()
                    .registryUrl(apicurioUrl)
                    .groupId(groupId)
                    .outboundPolicy(LOOPBACK_POLICY)
                    .build();

            Descriptor gitEntry = findMessage(
                    gitCompiled.fileDescriptors(), "e2e.finance.v1.LedgerEntry");
            Descriptor confluentEntry = findMessage(
                    confluentLoader.loadDescriptors(), "e2e.finance.v1.LedgerEntry");
            Descriptor apicurioEntry = findMessage(
                    apicurioLoader.loadDescriptors(), "e2e.finance.v1.LedgerEntry");
            Descriptor mavenConsumerEntry = findMessage(
                    externalV2Compiled.fileDescriptors(), "e2e.finance.v1.LedgerEntry");

            for (Descriptor d : List.of(
                    gitEntry, confluentEntry, apicurioEntry, mavenConsumerEntry)) {
                assertThat(d.findFieldByName("entry_id").getNumber()).isEqualTo(1);
                assertThat(d.findFieldByName("amount").getMessageType().getFullName())
                        .isEqualTo("e2e.finance.v1.MonetaryValue");
                assertThat(d.findFieldByName("cost_center").getNumber()).isEqualTo(3);
            }
            assertThat(reopenedGit.subjects()).doesNotContain(draftScopeOnlySub);
        }
    }

    private static Descriptor findMessage(List<FileDescriptor> files, String fullName) {
        return files.stream()
                .flatMap(fd -> fd.getMessageTypes().stream())
                .filter(d -> d.getFullName().equals(fullName))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing message " + fullName));
    }
}
