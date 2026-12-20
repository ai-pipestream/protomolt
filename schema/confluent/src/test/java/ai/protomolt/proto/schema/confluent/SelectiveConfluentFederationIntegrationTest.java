package ai.protomolt.proto.schema.confluent;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.StoreFederationPeer;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Live Testcontainers integration tests for bidirectional subject-selective federation between
 * {@link GitSchemaRegistryStore} and Redpanda's Confluent Schema Registry implementation.
 */
@Tag("integration")
@Testcontainers
class SelectiveConfluentFederationIntegrationTest {

    @Container
    static final RedpandaContainer REDPANDA = new RedpandaContainer(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.redpanda.image",
                    "docker.redpanda.com/redpandadata/redpanda:v26.3.2")))
            .waitingFor(Wait.forHttp("/subjects").forPort(8081).forStatusCode(200));

    private static final OutboundChannelPolicy LOOPBACK_POLICY =
            OutboundAllowedCidrs.policy("127.0.0.0/8,::1/128", "test");

    @TempDir
    Path tempDir;

    @Test
    void roundTripsSelectedSubjectsWithImportsIdempotencyConflictsAndRestartIsolation()
            throws Exception {
        String prefix = "fed-cflt-" + UUID.randomUUID().toString().substring(0, 8) + "-";
        String coreSub = prefix + "core.proto";
        String orderSub = prefix + "order.proto";
        String unselectedGitSub = prefix + "git-only.proto";
        String unselectedConfluentSub = prefix + "confluent-only.proto";
        String conflictSub = prefix + "conflict.proto";

        String coreProto = """
                syntax = "proto3";
                package it.confluent.v1;
                message Item {
                  string sku = 1;
                  int32 qty = 2;
                }
                """;
        String orderV1 = "syntax = \"proto3\";\npackage it.confluent.v1;\nimport \""
                + coreSub + "\";\nmessage Purchase {\n  string id = 1;\n  repeated Item items = 2;\n}\n";
        String orderV2 = "syntax = \"proto3\";\npackage it.confluent.v1;\nimport \""
                + coreSub
                + "\";\nmessage Purchase {\n  string id = 1;\n  repeated Item items = 2;\n  string buyer = 3;\n}\n";
        String conflictV1String = """
                syntax = "proto3";
                package it.confluent.v1;
                message Ledger {
                  string amount = 1;
                }
                """;
        String conflictV1Int = """
                syntax = "proto3";
                package it.confluent.v1;
                message Ledger {
                  int64 amount = 1;
                }
                """;

        URI confluentUri = URI.create(REDPANDA.getSchemaRegistryAddress());
        ConfluentFederationPeer confluentPeer = ConfluentFederationPeer.builder(confluentUri)
                .outboundPolicy(LOOPBACK_POLICY)
                .build();

        Path gitDir = tempDir.resolve("git-confluent-it");
        try (GitSchemaRegistryStore gitStore = GitSchemaRegistryStore.builder()
                .repositoryDir(gitDir)
                .writeGate(new CompatibilityWriteGate())
                .build()) {
            gitStore.register(coreSub, coreProto, List.of());
            gitStore.register(orderSub, orderV1,
                    List.of(new SchemaReference(coreSub, coreSub, 1)));
            gitStore.register(unselectedGitSub, coreProto, List.of());
            gitStore.register(conflictSub, conflictV1Int, List.of());

            // Pre-seed Confluent with an unselected subject and an incompatible conflict subject
            confluentPeer.registerTextVersion(unselectedConfluentSub, coreProto, List.of());
            confluentPeer.registerTextVersion(conflictSub, conflictV1String, List.of());

            // 1. Mirror selected orderSub (plus transitive coreSub) and conflictSub from Git -> Confluent
            SelectiveRegistryFederation.SyncReport toConfluent =
                    SelectiveRegistryFederation.mirrorSelected(
                            StoreFederationPeer.of(gitStore, "git"),
                            confluentPeer,
                            Set.of(orderSub, conflictSub));

            assertThat(toConfluent.hasConflicts()).isTrue();
            assertThat(confluentPeer.subjects())
                    .contains(coreSub, orderSub, unselectedConfluentSub, conflictSub)
                    .doesNotContain(unselectedGitSub);

            // 2. Idempotent retry of orderSub writes zero new versions
            SelectiveRegistryFederation.SyncReport retry =
                    SelectiveRegistryFederation.mirrorSelected(
                            StoreFederationPeer.of(gitStore, "git"),
                            confluentPeer,
                            Set.of(orderSub));
            assertThat(retry.hasConflicts()).isFalse();
            assertThat(retry.totalVersionsMirrored()).isZero();
            assertThat(retry.totalVersionsAlreadyPresent()).isEqualTo(2);

            // 3. Evolve orderSub v2 on Confluent and mirror selected orderSub Confluent -> Git
            confluentPeer.registerTextVersion(
                    orderSub,
                    orderV2,
                    List.of(new ConfluentFederationPeer.FederatedReference(coreSub, coreSub, "1")));

            SelectiveRegistryFederation.SyncReport backToGit =
                    SelectiveRegistryFederation.mirrorSelected(
                            confluentPeer,
                            StoreFederationPeer.of(gitStore, "git"),
                            Set.of(orderSub));
            assertThat(backToGit.hasConflicts()).isFalse();
            assertThat(backToGit.totalVersionsMirrored()).isEqualTo(1);
            assertThat(gitStore.subjects()).doesNotContain(unselectedConfluentSub);
        }

        // 4. Reopen Git store from disk and verify v2 + ConfluentSchemaRegistryLoader match
        try (GitSchemaRegistryStore reopened = GitSchemaRegistryStore.builder()
                .repositoryDir(gitDir).build();
             ConfluentSchemaRegistryLoader loader =
                     new ConfluentSchemaRegistryLoader(confluentUri, LOOPBACK_POLICY)) {
            assertThat(reopened.versions(orderSub)).containsExactly(1, 2);
            assertThat(reopened.latest(orderSub).orElseThrow().schemaText()).contains("buyer");

            List<FileDescriptor> loaded = loader.loadDescriptors();
            Descriptor purchase = loaded.stream()
                    .map(fd -> fd.findMessageTypeByName("Purchase"))
                    .filter(d -> d != null && d.findFieldByName("buyer") != null)
                    .findFirst()
                    .orElseThrow();
            assertThat(purchase.findFieldByName("buyer").getNumber()).isEqualTo(3);
            assertThat(purchase.findFieldByName("items").getMessageType().getFullName())
                    .isEqualTo("it.confluent.v1.Item");
        }
    }
}
