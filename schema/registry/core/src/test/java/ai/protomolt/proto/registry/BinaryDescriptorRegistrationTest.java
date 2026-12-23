package ai.protomolt.proto.registry;

import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for binary {@link FileDescriptorSet} validation, deterministic {@code .proto}
 * rendering, operation-id idempotency and conflict refusal, compatibility gating, and exact byte
 * preservation on {@link InMemorySchemaRegistryStore}.
 */
class BinaryDescriptorRegistrationTest {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final String COMMON_PROTO = """
            syntax = "proto3";
            package example.fed.v1;

            enum Role {
              ROLE_UNSPECIFIED = 0;
              ROLE_OWNER = 1;
            }

            message Address {
              string street = 1;
              string city = 2;
            }
            """;

    private static final String ACCOUNT_PROTO = """
            syntax = "proto3";
            package example.fed.v1;

            import "common/v1/address.proto";
            import "google/protobuf/timestamp.proto";

            message Account {
              reserved 99, 100 to 105;
              reserved "legacy_token";
              string id = 1;
              optional string nickname = 2;
              Role primary_role = 3;
              Address billing = 4;
              map<string, int32> quotas = 5;
              oneof contact {
                string email = 6;
                string phone = 7;
              }
              google.protobuf.Timestamp created_at = 8;
            }

            service AccountService {
              rpc GetAccount(Account) returns (Account);
            }
            """;

    private static final String ACCOUNT_PROTO_V2_COMPAT = """
            syntax = "proto3";
            package example.fed.v1;

            import "common/v1/address.proto";
            import "google/protobuf/timestamp.proto";

            message Account {
              reserved 99, 100 to 105;
              reserved "legacy_token";
              string id = 1;
              optional string nickname = 2;
              Role primary_role = 3;
              Address billing = 4;
              map<string, int32> quotas = 5;
              oneof contact {
                string email = 6;
                string phone = 7;
              }
              google.protobuf.Timestamp created_at = 8;
              string display_name = 9;
            }

            service AccountService {
              rpc GetAccount(Account) returns (Account);
            }
            """;

    private static final String ACCOUNT_PROTO_INCOMPAT = """
            syntax = "proto3";
            package example.fed.v1;

            import "common/v1/address.proto";

            message Account {
              int32 id = 1;
            }
            """;

    @Test
    void preservesExactBytesInReverseFileOrderWithSourceCodeInfoAndReplaysOperationId()
            throws Exception {
        ByteString nonCanonicalBytes = compileWithReverseOrderAndSourceInfo(
                COMMON_PROTO, ACCOUNT_PROTO);
        try (SchemaRegistryStore store =
                     new InMemorySchemaRegistryStore(new CompatibilityWriteGate())) {
            DescriptorRegistrationRequest req = new DescriptorRegistrationRequest(
                    "account-subject", nonCanonicalBytes, "", "op-acc-1");
            DescriptorRegistrationResult first = store.registerDescriptorSet(req);

            assertThat(first.replayed()).isFalse();
            assertThat(first.entryFile()).isEqualTo("account/v1/account.proto");
            assertThat(first.schema().version()).isEqualTo(1);
            assertThat(first.schema().globalId()).isEqualTo(1);
            assertThat(first.descriptorSet()).isEqualTo(nonCanonicalBytes);
            assertThat(first.descriptorSha256())
                    .isEqualTo(DescriptorSetArtifacts.sha256(nonCanonicalBytes));
            assertThat(store.subjects()).containsExactly("account-subject");
            assertThat(store.versionDescriptorSet("account-subject", 1))
                    .contains(nonCanonicalBytes);

            // Exact replay of the same operationId returns replayed=true without bumping version.
            DescriptorRegistrationResult replay = store.registerDescriptorSet(req);
            assertThat(replay.replayed()).isTrue();
            assertThat(replay.schema()).isEqualTo(first.schema());
            assertThat(replay.descriptorSet()).isEqualTo(nonCanonicalBytes);
            assertThat(store.versions("account-subject")).containsExactly(1);

            // Reusing operationId for a different subject or altered payload raises conflict.
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "other-subject", nonCanonicalBytes, "", "op-acc-1")))
                    .isInstanceOf(OperationConflictException.class)
                    .hasMessageContaining("op-acc-1");

            ByteString v2Bytes = compileWithReverseOrderAndSourceInfo(
                    COMMON_PROTO, ACCOUNT_PROTO_V2_COMPAT);
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "account-subject", v2Bytes, "", "op-acc-1")))
                    .isInstanceOf(OperationConflictException.class)
                    .hasMessageContaining("op-acc-1");

            // Compatible v2 under a new operationId succeeds and StoredSchemaSources compiles both.
            DescriptorRegistrationResult v2 = store.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "account-subject", v2Bytes, "", "op-acc-2"));
            assertThat(v2.schema().version()).isEqualTo(2);
            assertThat(v2.replayed()).isFalse();
            assertThat(store.versionDescriptorSet("account-subject", 1))
                    .contains(nonCanonicalBytes);
            assertThat(store.versionDescriptorSet("account-subject", 2))
                    .contains(v2Bytes);
            assertThat(COMPILER.compile(
                    StoredSchemaSources.resolve(store, v2.schema()).sources())
                    .descriptorFor("account/v1/account.proto")).isPresent();

            // Incompatible v3 is rejected by CompatibilityWriteGate.
            ByteString brokenBytes = compileWithReverseOrderAndSourceInfo(
                    COMMON_PROTO, ACCOUNT_PROTO_INCOMPAT);
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "account-subject", brokenBytes, "", "op-acc-3")))
                    .isInstanceOf(IncompatibleRegistrationException.class);
            assertThat(store.versions("account-subject")).containsExactly(1, 2);
        }
    }

    @Test
    void rejectsMalformedWireUnknownFieldsMissingImportsCyclesDuplicatesAndLinkageErrors() {
        try (SchemaRegistryStore store = new InMemorySchemaRegistryStore()) {
            // Empty bytes
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("s", ByteString.EMPTY)))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("must not be empty");

            // Malformed wire bytes
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of(
                            "s", ByteString.copyFrom(new byte[]{(byte) 0xFF, 0x01}))))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("malformed FileDescriptorSet");

            // Disallowed unknown envelope fields on FileDescriptorSet (e.g. tag 2 = varint 7)
            ByteString unknownEnvelope = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("a.proto")
                            .setSyntax("proto3"))
                    .setUnknownFields(UnknownFieldSet.newBuilder()
                            .addField(2, UnknownFieldSet.Field.newBuilder().addVarint(7L).build())
                            .build())
                    .build()
                    .toByteString();
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("s", unknownEnvelope)))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("unknown envelope fields");

            // Duplicate file names
            FileDescriptorProto simple = FileDescriptorProto.newBuilder()
                    .setName("dup.proto")
                    .setSyntax("proto3")
                    .build();
            ByteString duplicateFiles = FileDescriptorSet.newBuilder()
                    .addFile(simple)
                    .addFile(simple)
                    .build()
                    .toByteString();
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("s", duplicateFiles)))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("duplicate file name");

            // Missing transitive import
            ByteString missingImport = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("root.proto")
                            .setSyntax("proto3")
                            .addDependency("missing/dep.proto"))
                    .build()
                    .toByteString();
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("s", missingImport)))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("missing transitive import 'missing/dep.proto'");

            // Cyclic dependency
            ByteString cyclic = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("a.proto")
                            .setSyntax("proto3")
                            .addDependency("b.proto"))
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("b.proto")
                            .setSyntax("proto3")
                            .addDependency("a.proto"))
                    .build()
                    .toByteString();
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("s", cyclic)))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("cyclic dependency");

            // Invalid FileDescriptor.buildFrom linkage (unresolved message type)
            ByteString badLinkage = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("bad.proto")
                            .setSyntax("proto3")
                            .addMessageType(DescriptorProto.newBuilder()
                                    .setName("Broken")
                                    .addField(FieldDescriptorProto.newBuilder()
                                            .setName("missing_ref")
                                            .setNumber(1)
                                            .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                            .setTypeName(".does.not.Exist"))))
                    .build()
                    .toByteString();
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("s", badLinkage)))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("failed to link");

            // Ambiguous multi-root descriptor set without explicit entry file
            ByteString multiRoot = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("one.proto")
                            .setSyntax("proto3"))
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName("two.proto")
                            .setSyntax("proto3"))
                    .build()
                    .toByteString();
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    DescriptorRegistrationRequest.of("unmatched-subject", multiRoot)))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("multiple unreferenced root files");

            // Supplying explicit entryFile resolves multi-root ambiguity cleanly
            DescriptorRegistrationResult selected = store.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "unmatched-subject", multiRoot, "two.proto", "op-multi"));
            assertThat(selected.entryFile()).isEqualTo("two.proto");
            assertThat(selected.descriptorSet()).isEqualTo(multiRoot);
            assertThat(List.copyOf(store.subjects())).containsExactly("unmatched-subject");
        }
    }

    @Test
    void proto2GroupFieldsAreRejectedInsteadOfSilentlyDropped() {
        DescriptorProto groupType = DescriptorProto.newBuilder()
                .setName("MyGroup")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("name")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .build();
        DescriptorProto outer = DescriptorProto.newBuilder()
                .setName("Outer")
                .addNestedType(groupType)
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("mygroup")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_GROUP)
                        .setTypeName(".example.groups.Outer.MyGroup"))
                .build();
        ByteString grouped = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("groups.proto")
                        .setPackage("example.groups")
                        .setSyntax("proto2")
                        .addMessageType(outer))
                .build()
                .toByteString();

        assertThatThrownBy(() -> BinaryDescriptorValidator.validate(
                "grouped", grouped, "groups.proto"))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("group");
    }

    @Test
    void anOperationIdIsComparedOnTheEntryFileAnOmittedNameResolvesTo() {
        ByteString set = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("b.proto").setPackage("b").setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("B")))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("a.proto").setPackage("a").setSyntax("proto3")
                        .addDependency("b.proto")
                        .addMessageType(DescriptorProto.newBuilder().setName("A")))
                .build()
                .toByteString();
        try (SchemaRegistryStore store = new InMemorySchemaRegistryStore()) {
            store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "b.proto", "op-b"));
            // Without a name the set's only root is a.proto, not the recorded b.proto.
            assertThatThrownBy(() -> store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "", "op-b")))
                    .isInstanceOf(OperationConflictException.class)
                    .hasMessageContaining("a.proto")
                    .hasMessageContaining("b.proto");

            DescriptorRegistrationResult first = store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "", "op-a"));
            assertThat(first.entryFile()).isEqualTo("a.proto");
            assertThat(store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "", "op-a")))
                    .satisfies(replay -> assertThat(replay.replayed()).isTrue())
                    .satisfies(replay -> assertThat(replay.schema()).isEqualTo(first.schema()));
            assertThat(store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("s", set, "a.proto", "op-a")).replayed())
                    .isTrue();
        }
    }

    @Test
    void aFileNameWithAControlCharacterIsRefused() {
        for (String name : List.of("a\nb.proto", "a\rb.proto", "a\u007Fb.proto", "a\u0085b.proto",
                "a\u0000b.proto")) {
            ByteString set = FileDescriptorSet.newBuilder()
                    .addFile(FileDescriptorProto.newBuilder()
                            .setName(name).setSyntax("proto3")
                            .addMessageType(DescriptorProto.newBuilder().setName("M")))
                    .build()
                    .toByteString();

            assertThatThrownBy(() -> BinaryDescriptorValidator.validate("control", set, ""))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("control character U+")
                    .hasMessageContaining("at index 1");
        }
    }

    @Test
    void changesOutsideTheEntryClosureDoNotAffectCompatibility() throws Exception {
        try (SchemaRegistryStore store =
                     new InMemorySchemaRegistryStore(new CompatibilityWriteGate())) {
            store.registerDescriptorSet(new DescriptorRegistrationRequest(
                    "entry-subject", entryWithStrayType(FieldDescriptorProto.Type.TYPE_STRING),
                    "entry.proto", "op-entry-1"));

            DescriptorRegistrationResult changed = store.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "entry-subject", entryWithStrayType(FieldDescriptorProto.Type.TYPE_INT32),
                            "entry.proto", "op-entry-2"));

            assertThat(changed.schema().version()).isEqualTo(2);
            assertThat(store.versions("entry-subject")).containsExactly(1, 2);
        }
    }

    private static ByteString entryWithStrayType(FieldDescriptorProto.Type strayType) {
        FileDescriptorProto stray = FileDescriptorProto.newBuilder()
                .setName("stray.proto")
                .setPackage("stray")
                .setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("Stray")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("value")
                                .setNumber(1)
                                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(strayType)))
                .build();
        FileDescriptorProto entry = FileDescriptorProto.newBuilder()
                .setName("entry.proto")
                .setPackage("entry")
                .setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder().setName("Entry"))
                .build();
        return FileDescriptorSet.newBuilder()
                .addFile(stray)
                .addFile(entry)
                .build()
                .toByteString();
    }

    private static ByteString compileWithReverseOrderAndSourceInfo(
            String commonProto,
            String accountProto) throws Exception {
        CompiledProtos compiled = COMPILER.compile(ProtoSourceSet.builder()
                .add("common/v1/address.proto", commonProto, "test")
                .add("account/v1/account.proto", accountProto, "test")
                .build());
        FileDescriptorProto common = null;
        FileDescriptorProto account = null;
        for (FileDescriptorProto file : compiled.descriptorSet().getFileList()) {
            if ("common/v1/address.proto".equals(file.getName())) {
                common = file;
            } else if ("account/v1/account.proto".equals(file.getName())) {
                account = file.toBuilder()
                        .setSourceCodeInfo(SourceCodeInfo.newBuilder()
                                .addLocation(SourceCodeInfo.Location.newBuilder()
                                        .addPath(4)
                                        .addPath(0)
                                        .addSpan(1)
                                        .addSpan(0)
                                        .addSpan(10)
                                        .setLeadingComments("Exact source comment marker")))
                        .build();
            }
        }
        // Deliberately place dependent BEFORE dependency so byte-exact preservation is tested!
        return FileDescriptorSet.newBuilder()
                .addFile(account)
                .addFile(common)
                .build()
                .toByteString();
    }
}
