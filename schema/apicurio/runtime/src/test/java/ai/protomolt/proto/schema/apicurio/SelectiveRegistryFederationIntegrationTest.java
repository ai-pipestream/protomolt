package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SubjectMirrorOutcome;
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
import com.google.protobuf.Descriptors.FieldDescriptor;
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
 * Live Testcontainers 3-way round-trip integration suite exercising bidirectional
 * subject-selective federation across {@link GitSchemaRegistryStore}, Confluent Schema Registry
 * (Redpanda), and Apicurio Registry v3.
 *
 * <p>Proves multi-file import closure synchronization (including binary {@code FileDescriptorSet}
 * registrations decomposed for text registries), unselected subject isolation in all three
 * registries, idempotent retries, per-subject conflict reporting on incompatible evolution,
 * canonical protobuf schema identity preservation, and persistence across Git store restarts.</p>
 */
@Tag("integration")
@Testcontainers
class SelectiveRegistryFederationIntegrationTest {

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

    @Test
    void mirrorsSelectedMultiFileAndBinarySubjectsAcrossGitConfluentAndApicurio() throws Exception {
        String runId = UUID.randomUUID().toString().substring(0, 8);
        String prefix = "tri-" + runId + "-";
        String groupId = "protomolt-tri-" + runId;

        String locSub = prefix + "location.proto";
        String deptSub = prefix + "department.proto";
        String orgSub = prefix + "organization.proto";
        String binBaseSub = prefix + "bin_base.proto";
        String binRootSub = prefix + "bin_invoice.proto";

        String gitPrivateSub = prefix + "git-secret.proto";
        String confluentPrivateSub = prefix + "confluent-secret.proto";
        String apicurioPrivateSub = prefix + "apicurio-secret.proto";
        String conflictSub = prefix + "audit-conflict.proto";

        String locationProto = """
                syntax = "proto3";
                package tri.fed.v1;
                option java_package = "com.example.tri.v1";
                message Coordinates {
                  double latitude = 1;
                  double longitude = 2;
                }
                """;
        String departmentProto = "syntax = \"proto3\";\npackage tri.fed.v1;\nimport \""
                + locSub
                + "\";\nmessage Department {\n  string code = 1;\n  Coordinates hq = 2;\n}\n";
        String orgProtoV1 = "syntax = \"proto3\";\npackage tri.fed.v1;\nimport \""
                + deptSub
                + "\";\nimport \"google/protobuf/timestamp.proto\";\nmessage Organization {\n"
                + "  string org_id = 1;\n  repeated Department departments = 2;\n"
                + "  google.protobuf.Timestamp established = 3;\n}\n";
        String orgProtoV2 = "syntax = \"proto3\";\npackage tri.fed.v1;\nimport \""
                + deptSub
                + "\";\nimport \"google/protobuf/timestamp.proto\";\nmessage Organization {\n"
                + "  string org_id = 1;\n  repeated Department departments = 2;\n"
                + "  google.protobuf.Timestamp established = 3;\n"
                + "  optional string legal_name = 4;\n}\n";

        String binBaseProto = """
                syntax = "proto3";
                package tri.bin.v1;
                message CurrencyAmount {
                  string iso_code = 1;
                  int64 minor_units = 2;
                }
                """;
        String binRootProto = "syntax = \"proto3\";\npackage tri.bin.v1;\nimport \""
                + binBaseSub
                + "\";\nmessage Invoice {\n  string invoice_id = 1;\n  CurrencyAmount subtotal = 2;\n}\n";

        String auditV1 = """
                syntax = "proto3";
                package tri.audit.v1;
                message AuditEvent {
                  string actor = 1;
                }
                """;
        String auditIncompatible = """
                syntax = "proto3";
                package tri.audit.v1;
                message AuditEvent {
                  int32 actor = 1;
                }
                """;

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

        ByteString compiledBinaryInvoice = COMPILER.compile(ProtoSourceSet.builder()
                .add(binBaseSub, binBaseProto, "it")
                .add(binRootSub, binRootProto, "it")
                .build())
                .descriptorSet()
                .toByteString();

        Path gitDir = tempDir.resolve("tri-git-store");
        try (GitSchemaRegistryStore gitStore = GitSchemaRegistryStore.builder()
                .repositoryDir(gitDir)
                .writeGate(new CompatibilityWriteGate())
                .build()) {

            // Seed Git with 3-file text import chain, 2-file binary FileDescriptorSet, and private subject
            gitStore.register(locSub, locationProto, List.of());
            gitStore.register(deptSub, departmentProto,
                    List.of(new SchemaReference(locSub, locSub, 1)));
            gitStore.register(orgSub, orgProtoV1,
                    List.of(new SchemaReference(deptSub, deptSub, 1)));
            gitStore.registerDescriptorSet(new DescriptorRegistrationRequest(
                    binRootSub, compiledBinaryInvoice, binRootSub, "op-tri-bin-1"));
            gitStore.register(gitPrivateSub, locationProto, List.of());

            // Seed unselected private subjects in Confluent and Apicurio
            confluentPeer.registerTextVersion(confluentPrivateSub, locationProto, List.of());
            apicurioPeer.registerTextVersion(apicurioPrivateSub, locationProto, List.of());

            // Step 1: Mirror selected {orgSub, binRootSub} from Git -> Confluent
            SelectiveRegistryFederation.SyncReport gitToConfluent =
                    SelectiveRegistryFederation.mirrorSelected(
                            StoreFederationPeer.of(gitStore, "git"),
                            confluentPeer,
                            Set.of(orgSub, binRootSub));
            assertThat(gitToConfluent.hasConflicts()).isFalse();
            assertThat(confluentPeer.subjects())
                    .contains(locSub, deptSub, orgSub, binBaseSub, binRootSub, confluentPrivateSub)
                    .doesNotContain(gitPrivateSub, apicurioPrivateSub);

            // Step 2: Mirror selected {orgSub, binRootSub} from Confluent -> Apicurio
            SelectiveRegistryFederation.SyncReport confluentToApicurio =
                    SelectiveRegistryFederation.mirrorSelected(
                            confluentPeer,
                            apicurioPeer,
                            Set.of(orgSub, binRootSub));
            assertThat(confluentToApicurio.hasConflicts()).isFalse();
            assertThat(apicurioPeer.subjects())
                    .contains(locSub, deptSub, orgSub, binBaseSub, binRootSub, apicurioPrivateSub)
                    .doesNotContain(gitPrivateSub, confluentPrivateSub);

            // Step 3: Evolve compatible orgSub v2 on Apicurio, then mirror Apicurio -> Confluent -> Git
            apicurioPeer.registerTextVersion(
                    orgSub,
                    orgProtoV2,
                    List.of(new FederatedReference(deptSub, deptSub, "1")));

            SelectiveRegistryFederation.SyncReport apicurioToConfluent =
                    SelectiveRegistryFederation.mirrorSelected(
                            apicurioPeer, confluentPeer, Set.of(orgSub));
            assertThat(apicurioToConfluent.hasConflicts()).isFalse();
            assertThat(apicurioToConfluent.totalVersionsMirrored()).isEqualTo(1);

            SelectiveRegistryFederation.SyncReport apicurioToGit =
                    SelectiveRegistryFederation.mirrorSelected(
                            apicurioPeer,
                            StoreFederationPeer.of(gitStore, "git"),
                            Set.of(orgSub));
            assertThat(apicurioToGit.hasConflicts()).isFalse();
            assertThat(apicurioToGit.totalVersionsMirrored()).isEqualTo(1);
            assertThat(gitStore.subjects())
                    .contains(locSub, deptSub, orgSub, binRootSub, gitPrivateSub)
                    .doesNotContain(confluentPrivateSub, apicurioPrivateSub);

            // Step 4: Idempotent retries across all 3 legs write zero versions
            assertThat(SelectiveRegistryFederation.mirrorSelected(
                    StoreFederationPeer.of(gitStore, "git"),
                    confluentPeer,
                    Set.of(orgSub, binRootSub)).totalVersionsMirrored()).isZero();
            assertThat(SelectiveRegistryFederation.mirrorSelected(
                    confluentPeer,
                    apicurioPeer,
                    Set.of(orgSub, binRootSub)).totalVersionsMirrored()).isZero();
            assertThat(SelectiveRegistryFederation.mirrorSelected(
                    apicurioPeer,
                    StoreFederationPeer.of(gitStore, "git"),
                    Set.of(orgSub)).totalVersionsMirrored()).isZero();

            // Step 5: Incompatible evolution on conflictSub reports explicit conflict without corruption
            apicurioPeer.registerTextVersion(conflictSub, auditV1, List.of());
            confluentPeer.registerTextVersion(conflictSub, auditIncompatible, List.of());

            SelectiveRegistryFederation.SyncReport conflictReport =
                    SelectiveRegistryFederation.mirrorSelected(
                            confluentPeer, apicurioPeer, Set.of(conflictSub, orgSub));
            assertThat(conflictReport.hasConflicts()).isTrue();
            SubjectMirrorOutcome conflictOutcome = conflictReport.subjects().stream()
                    .filter(s -> s.sourceSubject().equals(conflictSub))
                    .findFirst().orElseThrow();
            assertThat(conflictOutcome.versionsMirrored()).isZero();
            assertThat(conflictOutcome.conflicts()).isNotEmpty();
            assertThat(apicurioPeer.history(conflictSub)).hasSize(1);
        }

        // Step 6: Reopen Git store from disk and verify canonical schema identity across all 3!
        try (GitSchemaRegistryStore reopenedGit = GitSchemaRegistryStore.builder()
                .repositoryDir(gitDir).build();
             ConfluentSchemaRegistryLoader confluentLoader =
                     new ConfluentSchemaRegistryLoader(confluentUri, LOOPBACK_POLICY)) {

            assertThat(reopenedGit.versions(orgSub)).containsExactly(1, 2);
            assertThat(reopenedGit.versionDescriptorSet(binRootSub, 1))
                    .contains(compiledBinaryInvoice);

            CompiledProtos gitCompiled = COMPILER.compile(
                    StoredSchemaSources.resolve(
                            reopenedGit, reopenedGit.latest(orgSub).orElseThrow()).sources());
            Descriptor gitOrg = findMessageByFullName(
                    gitCompiled.fileDescriptors(), "tri.fed.v1.Organization");
            Descriptor confluentOrg = findMessageByFullName(
                    confluentLoader.loadDescriptors(), "tri.fed.v1.Organization");

            ApicurioDescriptorLoader apicurioLoader = ApicurioDescriptorLoader.builder()
                    .registryUrl(apicurioUrl)
                    .groupId(groupId)
                    .outboundPolicy(LOOPBACK_POLICY)
                    .build();
            List<FileDescriptor> apicurioFiles = apicurioLoader.loadDescriptors();
            Descriptor apicurioOrg = findMessageByFullName(
                    apicurioFiles, "tri.fed.v1.Organization");
            Descriptor apicurioInvoice = findMessageByFullName(
                    apicurioFiles, "tri.bin.v1.Invoice");

            for (Descriptor org : List.of(gitOrg, confluentOrg, apicurioOrg)) {
                assertThat(org.getFile().getPackage()).isEqualTo("tri.fed.v1");
                assertThat(org.findFieldByName("org_id").getNumber()).isEqualTo(1);
                assertThat(org.findFieldByName("departments").isRepeated()).isTrue();
                Descriptor dept = org.findFieldByName("departments").getMessageType();
                assertThat(dept.getFullName()).isEqualTo("tri.fed.v1.Department");
                assertThat(dept.findFieldByName("hq").getMessageType().getFullName())
                        .isEqualTo("tri.fed.v1.Coordinates");
                assertThat(dept.findFieldByName("hq").getMessageType().getFile()
                        .getOptions().getJavaPackage())
                        .isEqualTo("com.example.tri.v1");
                assertThat(org.findFieldByName("established").getMessageType().getFullName())
                        .isEqualTo("google.protobuf.Timestamp");
                assertThat(org.findFieldByName("legal_name").getNumber()).isEqualTo(4);
                assertThat(org.findFieldByName("legal_name").getType())
                        .isEqualTo(FieldDescriptor.Type.STRING);
                assertThat(org.findFieldByName("legal_name").isRepeated()).isFalse();
            }

            assertThat(apicurioInvoice.findFieldByName("subtotal").getMessageType().getFullName())
                    .isEqualTo("tri.bin.v1.CurrencyAmount");
        }
    }

    private static Descriptor findMessageByFullName(
            List<FileDescriptor> files,
            String fullName) {
        return files.stream()
                .flatMap(fd -> fd.getMessageTypes().stream())
                .filter(d -> d.getFullName().equals(fullName))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing message " + fullName));
    }
}
