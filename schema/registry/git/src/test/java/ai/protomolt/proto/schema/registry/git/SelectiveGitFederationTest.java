package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.OperationConflictException;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SubjectMirrorOutcome;
import ai.protomolt.proto.registry.StoreFederationPeer;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Bidirectional subject-selective federation tests across two {@link GitSchemaRegistryStore}
 * repositories (both via JGit remote {@code pushSelected}/{@code pullSelected} and
 * {@link StoreFederationPeer}), proving unselected subject isolation, byte-exact binary
 * {@code FileDescriptorSet} preservation across restarts, idempotency, conflict isolation, and
 * outbound policy enforcement.
 */
class SelectiveGitFederationTest {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final String SHARED_ID_PROTO = """
            syntax = "proto3";
            package mesh.v1;
            message ResourceId {
              string uuid = 1;
            }
            """;

    private static final String ASSET_PROTO_V1 = """
            syntax = "proto3";
            package mesh.v1;
            import "mesh/v1/id.proto";
            message Asset {
              ResourceId id = 1;
              string title = 2;
            }
            """;

    private static final String ASSET_PROTO_V2 = """
            syntax = "proto3";
            package mesh.v1;
            import "mesh/v1/id.proto";
            message Asset {
              ResourceId id = 1;
              string title = 2;
              string owner = 3;
            }
            """;

    private static final String PRIVATE_PROTO = """
            syntax = "proto3";
            package internal.v1;
            message SecretConfig {
              string note = 1;
            }
            """;

    private static final String CONFLICT_SOURCE_PROTO = """
            syntax = "proto3";
            package conflict.v1;
            message Clash {
              int32 value = 1;
            }
            """;

    private static final String CONFLICT_TARGET_PROTO = """
            syntax = "proto3";
            package conflict.v1;
            message Clash {
              string value = 1;
            }
            """;

    @TempDir
    Path tempDir;

    @Test
    void selectivePushMeasuresReuseOnTheReceivingBranchAndPersistsIt() throws Exception {
        var destination = tempDir.resolve("receiving");
        String subject = "mesh/v1/id.proto";
        try (var source = GitSchemaRegistryStore.builder().repositoryDir(tempDir.resolve("sending")).build();
             var target = GitSchemaRegistryStore.builder().repositoryDir(destination).bareInit(true).build()) {
            source.register(subject, SHARED_ID_PROTO, List.of());
            var next = source.register(subject, SHARED_ID_PROTO.replace("uuid", "identifier"), List.of());
            assertThat(next.documentationScore().orElseThrow().reusedBy()).isZero();
            target.register(subject, SHARED_ID_PROTO, List.of());
            target.register("consumer.proto", ASSET_PROTO_V1, List.of(new SchemaReference(subject, subject, 1)));
            var federation = RegistryFederation.over(source,
                    OutboundChannelPolicy.builder().allowScheme("file").build());
            federation.addRemote("destination", destination.toUri().toString());
            var report = federation.pushSelected("destination", Set.of(subject));
            assertThat(report.hasConflicts()).isFalse();
            assertThat(report.totalVersionsMirrored()).isOne();
        }
        try (var reopened = GitSchemaRegistryStore.builder().repositoryDir(destination).bareInit(true).build()) {
            assertThat(reopened.version(subject, 1).orElseThrow().documentationScore().orElseThrow().total()).isZero();
            var score = reopened.version(subject, 2).orElseThrow().documentationScore().orElseThrow();
            assertThat(score.reusedBy()).isOne();
            assertThat(score.total()).isEqualTo(10);
        }
    }

    @Test
    void gitRemotePushAndPullMirrorSelectedSubjectsPreserveExactBinaryBytesAndIsolateUnselected()
            throws Exception {
        Path dirA = tempDir.resolve("git-a");
        Path dirB = tempDir.resolve("git-b");
        ByteString binarySet = buildBinarySet();

        try (GitSchemaRegistryStore storeA = GitSchemaRegistryStore.builder()
                .repositoryDir(dirA)
                .writeGate(new CompatibilityWriteGate())
                .build();
             GitSchemaRegistryStore storeB = GitSchemaRegistryStore.builder()
                     .repositoryDir(dirB)
                     .bareInit(true)
                     .writeGate(new CompatibilityWriteGate())
                     .build()) {

            // Seed storeA with text chain + binary descriptor subject + unselected private subject
            storeA.register("mesh/v1/id.proto", SHARED_ID_PROTO, List.of());
            storeA.register("mesh/v1/asset.proto", ASSET_PROTO_V1,
                    List.of(new SchemaReference("mesh/v1/id.proto", "mesh/v1/id.proto", 1)));
            DescriptorRegistrationResult binaryReg = storeA.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "binary-asset-bundle", binarySet, "", "op-git-bin-1"));
            storeA.register("internal/a-only.proto", PRIVATE_PROTO, List.of());

            // Seed storeB with its own unselected subject and workflow so push must not clobber it
            storeB.register("internal/b-only.proto", PRIVATE_PROTO, List.of());
            storeB.putWorkflow("keep-me", "{\"name\":\"keep-me\"}");

            OutboundChannelPolicy fileAllowed =
                    OutboundChannelPolicy.builder().allowScheme("file").build();
            RegistryFederation fedA = RegistryFederation.over(storeA, fileAllowed);
            fedA.addRemote("peerb", dirB.toUri().toString());

            // 1. Push ONLY mesh/v1/asset.proto and binary-asset-bundle from A -> B
            SelectiveRegistryFederation.SyncReport pushReport = fedA.pushSelected(
                    "peerb", Set.of("mesh/v1/asset.proto", "binary-asset-bundle"));
            assertThat(pushReport.hasConflicts()).isFalse();
            assertThat(pushReport.totalVersionsMirrored()).isEqualTo(3);

            // Refresh B to observe the pushed commit
            storeB.refresh();
            assertThat(storeB.subjects()).containsExactly(
                    "binary-asset-bundle",
                    "internal/b-only.proto",
                    "mesh/v1/asset.proto",
                    "mesh/v1/id.proto");
            assertThat(storeB.subjects()).doesNotContain("internal/a-only.proto");
            assertThat(storeB.latest("binary-asset-bundle").orElseThrow().documentationScore())
                    .isPresent().isEqualTo(binaryReg.schema().documentationScore());
            assertThat(storeB.workflow("keep-me")).contains("{\"name\":\"keep-me\"}");
            assertThat(storeB.versionDescriptorSet("binary-asset-bundle", 1))
                    .contains(binarySet);
            assertThat(storeB.versionDescriptorArtifact("binary-asset-bundle", 1).orElseThrow()
                    .descriptorSha256())
                    .isEqualTo(binaryReg.descriptorSha256());

            // 2. Re-pushing identical selection is an idempotent no-op (zero commits, zero versions)
            String headBeforeRetry = RegistryGitTestSupport.head(dirB);
            SelectiveRegistryFederation.SyncReport retryPush = fedA.pushSelected(
                    "peerb", Set.of("mesh/v1/asset.proto", "binary-asset-bundle"));
            assertThat(retryPush.totalVersionsMirrored()).isZero();
            assertThat(retryPush.totalVersionsAlreadyPresent()).isEqualTo(3);
            assertThat(RegistryGitTestSupport.head(dirB)).isEqualTo(headBeforeRetry);

            // 3. Evolve mesh/v1/asset.proto v2 on B (plus another B-only subject) and pullSelected B -> A
            storeB.register("mesh/v1/asset.proto", ASSET_PROTO_V2,
                    List.of(new SchemaReference("mesh/v1/id.proto", "mesh/v1/id.proto", 1)));
            storeB.register("internal/b-second.proto", PRIVATE_PROTO, List.of());

            SelectiveRegistryFederation.SyncReport pullReport = fedA.pullSelected(
                    "peerb", Set.of("mesh/v1/asset.proto"));
            assertThat(pullReport.hasConflicts()).isFalse();
            assertThat(pullReport.totalVersionsMirrored()).isEqualTo(1);
            assertThat(storeA.versions("mesh/v1/asset.proto")).containsExactly(1, 2);
            assertThat(storeA.subjects()).doesNotContain(
                    "internal/b-only.proto", "internal/b-second.proto");
        }

        // 4. Reopen both repositories from disk and verify exact binary bytes + versions persisted
        try (GitSchemaRegistryStore reopenedA = GitSchemaRegistryStore.builder()
                .repositoryDir(dirA).build();
             GitSchemaRegistryStore reopenedB = GitSchemaRegistryStore.builder()
                     .repositoryDir(dirB).build()) {
            assertThat(reopenedA.versions("mesh/v1/asset.proto")).containsExactly(1, 2);
            assertThat(reopenedB.versions("mesh/v1/asset.proto")).containsExactly(1, 2);
            assertThat(reopenedB.versionDescriptorSet("binary-asset-bundle", 1))
                    .contains(binarySet);
            assertThat(reopenedB.workflow("keep-me")).contains("{\"name\":\"keep-me\"}");
        }
    }

    @Test
    void isolatesConflictingSubjectsAndEnforcesOutboundPolicyOnPushAndPull() {
        Path dirA = tempDir.resolve("conflict-a");
        Path dirB = tempDir.resolve("conflict-b");

        try (GitSchemaRegistryStore storeA = GitSchemaRegistryStore.builder()
                .repositoryDir(dirA).build();
             GitSchemaRegistryStore storeB = GitSchemaRegistryStore.builder()
                     .repositoryDir(dirB).bareInit(true).build()) {

            storeA.register("conflict.proto", CONFLICT_SOURCE_PROTO, List.of());
            storeA.register("mesh/v1/id.proto", SHARED_ID_PROTO, List.of());
            storeB.register("conflict.proto", CONFLICT_TARGET_PROTO, List.of());

            SelectiveRegistryFederation.SyncReport report =
                    SelectiveRegistryFederation.mirrorSelected(
                            StoreFederationPeer.of(storeA, "git:a"),
                            StoreFederationPeer.of(storeB, "git:b"),
                            Set.of("conflict.proto", "mesh/v1/id.proto"));

            assertThat(report.hasConflicts()).isTrue();
            SubjectMirrorOutcome conflictOutcome = report.subjects().stream()
                    .filter(s -> s.sourceSubject().equals("conflict.proto"))
                    .findFirst().orElseThrow();
            assertThat(conflictOutcome.versionsMirrored()).isZero();
            assertThat(conflictOutcome.conflicts()).isNotEmpty();

            // Valid selected subject still mirrored cleanly despite sibling conflict
            assertThat(storeB.versions("mesh/v1/id.proto")).containsExactly(1);
            // Conflicting target subject was not overwritten or appended
            assertThat(storeB.versions("conflict.proto")).containsExactly(1);
            assertThat(storeB.latest("conflict.proto").orElseThrow().schemaText())
                    .isEqualTo(CONFLICT_TARGET_PROTO);

            // Default outbound policy (no file:// allowed) refuses remote add/push/pull
            RegistryFederation defaultPolicyFed = RegistryFederation.over(storeA);
            assertThatThrownBy(() -> defaultPolicyFed.addRemote("peerb", dirB.toUri().toString()))
                    .isInstanceOf(OutboundChannelPolicyException.class);
        }
    }

    @Test
    void aPushRecordsItsOperationIdsOnTheRemote() throws Exception {
        Path remoteDir = tempDir.resolve("operations-remote");
        ByteString first = noteSet("title");
        ByteString other = noteSet("subtitle");
        try (GitSchemaRegistryStore local = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("operations-local")).build();
             GitSchemaRegistryStore remote = GitSchemaRegistryStore.builder()
                     .repositoryDir(remoteDir).bareInit(true).build()) {
            remote.register("internal/b-only.proto", PRIVATE_PROTO, List.of());
            local.registerDescriptorSet(DescriptorRegistrationRequest.of("note", first));
            RegistryFederation federation = RegistryFederation.over(
                    local, OutboundChannelPolicy.builder().allowScheme("file").build());
            federation.addRemote("peer", remoteDir.toUri().toString());
            SelectiveRegistryFederation.Options options = SelectiveRegistryFederation.Options
                    .forSubjects(Set.of("note")).withOperationIdPrefix("fed");

            assertThat(federation.pushSelected("peer", options).totalVersionsMirrored())
                    .isEqualTo(1);
            remote.refresh();

            // The refusal comes first: a replay of the same bytes would record the id by itself.
            assertThatThrownBy(() -> remote.registerDescriptorSet(DescriptorRegistrationRequest
                    .withOperationId("note", other, "fed:note:v1")))
                    .isInstanceOf(OperationConflictException.class);
            assertThat(remote.registerDescriptorSet(DescriptorRegistrationRequest
                    .withOperationId("note", first, "fed:note:v1")))
                    .satisfies(replay -> assertThat(replay.replayed()).isTrue())
                    .satisfies(replay -> assertThat(replay.schema().version()).isEqualTo(1));
        }
    }

    @Test
    void aPushIsRefusedWhenTheRemoteUsedTheOperationIdForOtherBytes() throws Exception {
        Path remoteDir = tempDir.resolve("reused-remote");
        try (GitSchemaRegistryStore local = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("reused-local")).build();
             GitSchemaRegistryStore remote = GitSchemaRegistryStore.builder()
                     .repositoryDir(remoteDir).bareInit(true).build()) {
            remote.registerDescriptorSet(DescriptorRegistrationRequest
                    .withOperationId("elsewhere", noteSet("subtitle"), "fed:note:v1"));
            local.registerDescriptorSet(DescriptorRegistrationRequest.of("note", noteSet("title")));
            RegistryFederation federation = RegistryFederation.over(
                    local, OutboundChannelPolicy.builder().allowScheme("file").build());
            federation.addRemote("peer", remoteDir.toUri().toString());
            String before = RegistryGitTestSupport.head(remoteDir);

            SelectiveRegistryFederation.SyncReport report = federation.pushSelected(
                    "peer", SelectiveRegistryFederation.Options
                            .forSubjects(Set.of("note")).withOperationIdPrefix("fed"));

            assertThat(report.subjects()).singleElement().satisfies(outcome ->
                    assertThat(outcome.conflicts()).singleElement().asString()
                            .contains("fed:note:v1"));
            assertThat(RegistryGitTestSupport.head(remoteDir)).isEqualTo(before);
        }
    }

    @Test
    void anOperationIdIsComparedOnTheEntryFileAnOmittedNameResolvesTo() {
        ByteString set = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("b.proto").setPackage("b").setSyntax("proto3"))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("a.proto").setPackage("a").setSyntax("proto3")
                        .addDependency("b.proto"))
                .build()
                .toByteString();
        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("entry-file")).build()) {
            store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "b.proto", "op-b"));

            // Without a name the set's only root is a.proto, not the recorded b.proto.
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "", "op-b")))
                    .isInstanceOf(OperationConflictException.class)
                    .hasMessageContaining("a.proto");
            store.registerDescriptorSet(new DescriptorRegistrationRequest("s", set, "", "op-a"));
            assertThat(store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "", "op-a")).replayed()).isTrue();
        }
    }

    private static ByteString noteSet(String field) {
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("note.proto").setPackage("note").setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("Note")
                                .addField(FieldDescriptorProto.newBuilder()
                                        .setName(field).setNumber(1)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                        .setType(FieldDescriptorProto.Type.TYPE_STRING))))
                .build()
                .toByteString();
    }

    private static ByteString buildBinarySet() throws Exception {
        CompiledProtos compiled = COMPILER.compile(ProtoSourceSet.builder()
                .add("mesh/v1/id.proto", SHARED_ID_PROTO, "test")
                .add("mesh/v1/asset.proto", ASSET_PROTO_V1, "test")
                .build());
        FileDescriptorSet.Builder builder = FileDescriptorSet.newBuilder();
        List<FileDescriptorProto> protos = compiled.descriptorSet().getFileList();
        for (int i = protos.size() - 1; i >= 0; i--) {
            FileDescriptorProto p = protos.get(i);
            if ("mesh/v1/asset.proto".equals(p.getName())) {
                p = p.toBuilder()
                        .setSourceCodeInfo(SourceCodeInfo.newBuilder()
                                .addLocation(SourceCodeInfo.Location.newBuilder()
                                        .addPath(4)
                                        .addSpan(1)
                                        .addSpan(0)
                                        .addSpan(3)
                                        .setLeadingComments("preserved comment")))
                        .build();
            }
            builder.addFile(p);
        }
        return builder.build().toByteString();
    }
}
