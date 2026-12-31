package ai.protomolt.proto.registry;

import ai.protomolt.proto.sources.ProtoSourceCompiler;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.ExtensionRangeOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Store contract exercised against every {@link SchemaRegistryStore} implementation: version
 * numbering, content-identity idempotency, reference enforcement, compatibility-mode fallback,
 * write-gate wiring and compile verification. Implementation-specific behavior (git commits,
 * locking, refresh) lives in the concrete subclasses.
 */
public abstract class SchemaRegistryStoreContractTest {

    protected static final String CORE_SUBJECT = "common/v1/core.proto";
    protected static final String USER_SUBJECT = "common/v1/user.proto";

    protected static final String CORE_PROTO = """
            syntax = "proto3";
            package common.v1;
            message Core {
              string id = 1;
            }
            """;

    protected static final String CORE_PROTO_V2 = """
            syntax = "proto3";
            package common.v1;
            message Core {
              string id = 1;
              string name = 2;
            }
            """;

    protected static final String USER_PROTO = """
            syntax = "proto3";
            package common.v1;
            import "common/v1/core.proto";
            message User {
              Core core = 1;
            }
            """;

    protected static final String EXTENSION_RANGE_OPTIONS_PROTO = """
            syntax = "proto2";
            package ranges;
            message Extensible {
              extensions 100 to 200 [verification = DECLARATION];
            }
            """;

    private final List<SchemaRegistryStore> opened = new ArrayList<>();

    /** A fresh store with the given (possibly {@code null}) write gate. */
    protected abstract SchemaRegistryStore create(SchemaRegistryStore.WriteGate gate) throws Exception;

    protected SchemaRegistryStore store() throws Exception {
        return store(null);
    }

    protected SchemaRegistryStore store(SchemaRegistryStore.WriteGate gate) throws Exception {
        SchemaRegistryStore store = create(gate);
        opened.add(store);
        return store;
    }

    @AfterEach
    protected void closeStores() {
        opened.forEach(SchemaRegistryStore::close);
        opened.clear();
    }

    @Test
    protected void candidateCompilationResolvesReferencesWithoutRegisteringAVersion() throws Exception {
        var store = store();
        var refs = List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1));
        assertThatThrownBy(() -> RegistrationSupport.compileCandidate(store, USER_SUBJECT, USER_PROTO, refs))
                .isInstanceOf(ReferenceNotFoundException.class);
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        RegistrationSupport.compileCandidate(store, USER_SUBJECT, USER_PROTO, refs);
        assertThatThrownBy(() -> RegistrationSupport.compileCandidate(store, USER_SUBJECT, "invalid", refs))
                .isInstanceOf(InvalidSchemaException.class)
                .hasCauseInstanceOf(ai.protomolt.proto.sources.ProtoCompilationException.class);
        assertThat(store.subjects()).containsExactly(CORE_SUBJECT);
        assertThat(store.latest(USER_SUBJECT)).isEmpty();
        var supplied = new StoredSchema(USER_SUBJECT, 1, 2, USER_PROTO, refs,
                SchemaContents.contentHash(USER_PROTO, refs));
        assertThat(supplied.documentationScore()).isEmpty();
        var registered = store.register(USER_SUBJECT, USER_PROTO, refs);
        assertThat(registered.globalId()).isEqualTo(supplied.globalId());
        assertThat(registered.contentHash()).isEqualTo(supplied.contentHash());
        assertThat(registered.documentationScore()).isPresent();
    }

    @Test
    protected void scoresTextAndBinaryEntryDeclarationsWithoutCountingImports() throws Exception {
        var store = store();
        String meta = "ai/protomolt/proto/meta/v1/metadata.proto";
        String docs = "ai/protomolt/proto/meta/v1/documentation.proto";
        for (String path : List.of(meta, docs)) {
            try (var source = getClass().getResourceAsStream("/" + path)) {
                assertThat(source).as(path).isNotNull();
                store.register(path, new String(source.readAllBytes(), StandardCharsets.UTF_8), List.of());
            }
        }
        String schema = """
                syntax = "proto3";
                package catalog;
                import "ai/protomolt/proto/meta/v1/metadata.proto";
                import "ai/protomolt/proto/meta/v1/documentation.proto";
                option (ai.protomolt.proto.meta.v1.file) = {
                  owner: "search" license: "  " version_notes: "Initial release"
                };
                message Item {
                  option (ai.protomolt.proto.meta.v1.message).description = "Catalog entry";
                  map<string, string> labels = 1 [(ai.protomolt.proto.meta.v1.field).description = "Tags"];
                  message Detail {}
                  enum Status {
                    UNKNOWN = 0 [(ai.protomolt.proto.meta.v1.enum_value).description = " "];
                    ACTIVE = 1 [(ai.protomolt.proto.meta.v1.enum_value).description = "Available"];
                  }
                }
                """;
        var text = store.register("item.proto", schema,
                List.of(new SchemaReference(meta, meta, 1), new SchemaReference(docs, docs, 1)));
        var expected = new DocumentationScore(3, 5, true, false, true, 0);
        assertThat(text.documentationScore()).contains(expected);
        assertThat(expected.total()).isEqualTo(56);
        assertThat(store.byGlobalId(text.globalId()).orElseThrow()).isEqualTo(text);

        assertBinaryScore(store, text);
    }

    @Test
    protected void mixedFileOptionsKeepUnrelatedExtensionPayloadsOpaque() throws Exception {
        var store = store();
        String docs = "ai/protomolt/proto/meta/v1/documentation.proto";
        try (var source = getClass().getResourceAsStream("/" + docs)) {
            assertThat(source).isNotNull();
            store.register(docs, new String(source.readAllBytes(), StandardCharsets.UTF_8), List.of());
        }
        var text = store.register("mixed.proto", """
                syntax = "proto3";
                package other;
                import "google/protobuf/descriptor.proto";
                import "ai/protomolt/proto/meta/v1/documentation.proto";
                extend google.protobuf.FileOptions { string label = 59100493; }
                option (other.label) = "x";
                option (ai.protomolt.proto.meta.v1.file).owner = "search";
                """, List.of(new SchemaReference(docs, docs, 1)));
        assertThat(text.documentationScore()).contains(new DocumentationScore(0, 0, true, false, false, 0));
        assertBinaryScore(store, text);
    }

    @Test
    protected void sameNamedExtensionWithDifferentFieldsHasNoDocumentationCredit() throws Exception {
        var store = store();
        var text = store.register("foreign.proto", """
                syntax = "proto3";
                package ai.protomolt.proto.meta.v1;
                import "google/protobuf/descriptor.proto";
                message FileMeta { string unrelated = 1; }
                extend google.protobuf.FileOptions { FileMeta file = 59100563; }
                option (ai.protomolt.proto.meta.v1.file).unrelated = "x";
                """, List.of());
        assertThat(text.documentationScore()).contains(new DocumentationScore(0, 2, false, false, false, 0));
        assertBinaryScore(store, text);
    }

    private static void assertBinaryScore(SchemaRegistryStore store, StoredSchema text) throws Exception {
        var sources = StoredSchemaSources.resolve(store, text);
        var bytes = new ProtoSourceCompiler().compile(sources.sources()).descriptorSet().toByteString();
        var request = new DescriptorRegistrationRequest("bundle", bytes, sources.rootPath(), "doc-test");
        var binary = store.registerDescriptorSet(request);
        assertThat(binary.schema().documentationScore()).isEqualTo(text.documentationScore());
        assertThat(store.registerDescriptorSet(request).schema()).isEqualTo(binary.schema());
        assertThat(store.versionDescriptorSet("bundle", 1)).contains(bytes);
    }

    @Test
    protected void reuseCountsOnlyLatestDependentsAndPreservesScoresOnReplay() throws Exception {
        var store = store();
        var first = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        var refs = List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1));
        store.register(USER_SUBJECT, USER_PROTO, refs);
        store.register("second.proto", USER_PROTO, refs);
        store.register("retired.proto", USER_PROTO, refs);
        store.register("retired.proto", CORE_PROTO, List.of());
        assertThat(store.register(CORE_SUBJECT, CORE_PROTO, List.of())).isEqualTo(first);
        assertThat(first.documentationScore().orElseThrow().total()).isZero();
        var next = store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of());
        var score = next.documentationScore().orElseThrow();
        assertThat(score.reusedBy()).isEqualTo(2);
        assertThat(score.total()).isEqualTo(10);
        assertThat(store.version(CORE_SUBJECT, 1)).contains(first);
    }

    // ---------------------------------------------------------------- versions & lookups

    @Test
    protected void freshStoreIsEmptyWithBackwardGlobalMode() throws Exception {
        SchemaRegistryStore store = store();
        assertThat(store.subjects()).isEmpty();
        assertThat(store.versions("nope")).isEmpty();
        assertThat(store.version("nope", 1)).isEmpty();
        assertThat(store.latest("nope")).isEmpty();
        assertThat(store.byGlobalId(1)).isEmpty();
        assertThat(store.globalCompatibilityMode()).isEqualTo("BACKWARD");
        assertThat(store.compatibilityMode("nope")).isEmpty();
    }

    @Test
    protected void versionsArePerSubjectOneBasedAndAscending() throws Exception {
        SchemaRegistryStore store = store();
        StoredSchema v1 = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        StoredSchema v2 = store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of());
        StoredSchema other = store.register("other.proto", CORE_PROTO, List.of());

        assertThat(v1.version()).isEqualTo(1);
        assertThat(v2.version()).isEqualTo(2);
        assertThat(other.version()).isEqualTo(1);
        assertThat(store.versions(CORE_SUBJECT)).containsExactly(1, 2);
        assertThat(store.subjects()).containsExactly(CORE_SUBJECT, "other.proto");
        assertThat(store.latest(CORE_SUBJECT)).contains(v2);
        assertThat(store.version(CORE_SUBJECT, 1)).contains(v1);
        assertThat(store.version(CORE_SUBJECT, 3)).isEmpty();
    }

    @Test
    protected void globalIdsAreUniqueAndMonotonicAcrossSubjects() throws Exception {
        SchemaRegistryStore store = store();
        StoredSchema a = store.register("a.proto", CORE_PROTO, List.of());
        StoredSchema b = store.register("b.proto", CORE_PROTO, List.of());
        StoredSchema a2 = store.register("a.proto", CORE_PROTO_V2, List.of());

        assertThat(List.of(a.globalId(), b.globalId(), a2.globalId())).doesNotHaveDuplicates();
        assertThat(b.globalId()).isGreaterThan(a.globalId());
        assertThat(a2.globalId()).isGreaterThan(b.globalId());
        assertThat(store.byGlobalId(b.globalId())).contains(b);
        assertThat(store.byGlobalId(a2.globalId())).contains(a2);
    }

    @Test
    protected void identicalContentRegistersIdempotently() throws Exception {
        SchemaRegistryStore store = store();
        StoredSchema first = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        StoredSchema again = store.register(CORE_SUBJECT, CORE_PROTO, List.of());

        assertThat(again).isEqualTo(first);
        assertThat(store.versions(CORE_SUBJECT)).containsExactly(1);
    }

    @Test
    protected void sameTextWithDifferentReferencesIsANewVersion() throws Exception {
        SchemaRegistryStore store = store();
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of());
        StoredSchema plain = store.register(USER_SUBJECT, USER_PROTO,
                List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1)));
        StoredSchema rewired = store.register(USER_SUBJECT, USER_PROTO,
                List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 2)));

        assertThat(plain.version()).isEqualTo(1);
        assertThat(rewired.version()).isEqualTo(2);
    }

    @Test
    protected void contentHashIsStableSha256OverTextAndReferences() throws Exception {
        SchemaRegistryStore store = store();
        StoredSchema stored = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        assertThat(stored.contentHash())
                .hasSize(64)
                .isEqualTo(SchemaContents.contentHash(CORE_PROTO, List.of()));
    }

    @Test
    protected void findByContentMatchesTextAndReferencesExactly() throws Exception {
        SchemaRegistryStore store = store();
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        List<SchemaReference> refs = List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1));
        StoredSchema user = store.register(USER_SUBJECT, USER_PROTO, refs);

        assertThat(store.findByContent(USER_SUBJECT, USER_PROTO, refs)).contains(user);
        assertThat(store.findByContent(USER_SUBJECT, USER_PROTO, List.of())).isEmpty();
        assertThat(store.findByContent(USER_SUBJECT, USER_PROTO + "//x\n", refs)).isEmpty();
        assertThat(store.findByContent("unknown", CORE_PROTO, List.of())).isEmpty();
    }

    @Test
    protected void descriptorSetsAreContentAddressedAndIdempotent() throws Exception {
        SchemaRegistryStore store = store();
        ByteString descriptorSet = descriptorSet();
        String fingerprint = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(descriptorSet.toByteArray()));

        assertThat(store.supportsDescriptorSets()).isTrue();
        store.putDescriptorSet(fingerprint, descriptorSet);
        store.putDescriptorSet(fingerprint, descriptorSet);

        assertThat(store.descriptorSet(fingerprint)).contains(descriptorSet);
        assertThat(store.descriptorSet("0".repeat(64))).isEmpty();
    }

    @Test
    protected void descriptorSetIdentityIsValidatedBeforeStorage() throws Exception {
        SchemaRegistryStore store = store();

        assertThatThrownBy(() -> store.putDescriptorSet("not-a-fingerprint",
                descriptorSet()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.putDescriptorSet("0".repeat(64),
                descriptorSet()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not match");
        assertThatThrownBy(() -> store.putDescriptorSet("0".repeat(64), ByteString.EMPTY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be empty");

        ByteString invalid = ByteString.copyFromUtf8("not a descriptor set");
        String invalidFingerprint = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(invalid.toByteArray()));
        assertThatThrownBy(() -> store.putDescriptorSet(invalidFingerprint, invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("FileDescriptorSet");
    }

    public static ByteString descriptorSet() {
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("registry-test.proto")
                        .setSyntax("proto3"))
                .build()
                .toByteString();
    }

    // ---------------------------------------------------------------- reference enforcement

    @Test
    protected void registeringWithUnknownReferenceThrowsAndStoresNothing() throws Exception {
        SchemaRegistryStore store = store();
        SchemaReference dangling = new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1);

        assertThatThrownBy(() -> store.register(USER_SUBJECT, USER_PROTO, List.of(dangling)))
                .isInstanceOf(ReferenceNotFoundException.class)
                .hasMessageContaining(CORE_SUBJECT)
                .extracting(e -> ((ReferenceNotFoundException) e).reference())
                .isEqualTo(dangling);
        assertThat(store.subjects()).isEmpty();
    }

    @Test
    protected void referenceMustExistWithTheExactVersion() throws Exception {
        SchemaRegistryStore store = store();
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());

        assertThatThrownBy(() -> store.register(USER_SUBJECT, USER_PROTO,
                List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 2))))
                .isInstanceOf(ReferenceNotFoundException.class)
                .hasMessageContaining("version 2");
    }

    @Test
    protected void referencedSchemaResolvesDuringCompileVerification() throws Exception {
        SchemaRegistryStore store = store();
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        StoredSchema user = store.register(USER_SUBJECT, USER_PROTO,
                List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1)));

        assertThat(user.references()).containsExactly(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1));
    }

    // ---------------------------------------------------------------- compile verification

    @Test
    protected void unparseableSchemaTextIsRejected() throws Exception {
        SchemaRegistryStore store = store();
        assertThatThrownBy(() -> store.register(CORE_SUBJECT, "this is not proto {", List.of()))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining(CORE_SUBJECT);
        assertThat(store.subjects()).isEmpty();
    }

    @Test
    protected void refusedExtensionRangeOptionsWriteNoSubjectAndNoVersion() throws Exception {
        SchemaRegistryStore store = store();
        StoredSchema existing = store.register(CORE_SUBJECT, CORE_PROTO, List.of());

        for (String subject : List.of(CORE_SUBJECT, "ranges")) {
            assertThatThrownBy(() -> store.registerDescriptorSet(new DescriptorRegistrationRequest(
                    subject, extensionRangeOptionsSet(), "ranges.proto", "ranges-op")))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("extension range options")
                    .hasMessageContaining("ranges.proto");
            assertThatThrownBy(() -> store.register(
                    subject, EXTENSION_RANGE_OPTIONS_PROTO, List.of()))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("extension range options");
        }

        assertThat(store.subjects()).containsExactly(CORE_SUBJECT);
        assertThat(store.versions(CORE_SUBJECT)).containsExactly(1);
        assertThat(store.latest(CORE_SUBJECT)).contains(existing);
        assertThat(store.versions("ranges")).isEmpty();
        // The refused attempts used up neither the operation id nor a global id.
        DescriptorRegistrationResult accepted = store.registerDescriptorSet(
                new DescriptorRegistrationRequest(
                        "ranges", descriptorSet(), "", "ranges-op"));
        assertThat(accepted.replayed()).isFalse();
        assertThat(accepted.schema().globalId()).isEqualTo(existing.globalId() + 1);
    }

    /** The binary form of {@link #EXTENSION_RANGE_OPTIONS_PROTO}. */
    protected static ByteString extensionRangeOptionsSet() {
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("ranges.proto").setPackage("ranges").setSyntax("proto2")
                        .addMessageType(DescriptorProto.newBuilder().setName("Extensible")
                                .addExtensionRange(DescriptorProto.ExtensionRange.newBuilder()
                                        .setStart(100).setEnd(201)
                                        .setOptions(ExtensionRangeOptions.newBuilder()
                                                .setVerification(ExtensionRangeOptions
                                                        .VerificationState.DECLARATION)))))
                .build()
                .toByteString();
    }

    @Test
    protected void schemaImportingAnUndeclaredFileIsRejected() throws Exception {
        SchemaRegistryStore store = store();
        // user.proto imports core.proto but declares no reference for it: unlinkable.
        assertThatThrownBy(() -> store.register(USER_SUBJECT, USER_PROTO, List.of()))
                .isInstanceOf(InvalidSchemaException.class);
        assertThat(store.subjects()).isEmpty();
    }

    // ---------------------------------------------------------------- compatibility modes

    @Test
    protected void subjectModeFallsBackToGlobalUntilSet() throws Exception {
        SchemaRegistryStore store = store();
        assertThat(store.compatibilityMode(CORE_SUBJECT)).isEmpty();

        store.setGlobalCompatibilityMode("FULL");
        assertThat(store.globalCompatibilityMode()).isEqualTo("FULL");
        assertThat(store.compatibilityMode(CORE_SUBJECT)).isEmpty();

        store.setCompatibilityMode(CORE_SUBJECT, "FORWARD_TRANSITIVE");
        assertThat(store.compatibilityMode(CORE_SUBJECT)).contains("FORWARD_TRANSITIVE");
        assertThat(store.compatibilityMode("other")).isEmpty();
        assertThat(store.globalCompatibilityMode()).isEqualTo("FULL");
    }

    @Test
    protected void invalidCompatibilityModesAreRejected() throws Exception {
        SchemaRegistryStore store = store();
        assertThatThrownBy(() -> store.setGlobalCompatibilityMode("SIDEWAYS"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.setCompatibilityMode(CORE_SUBJECT, "backward"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(store.globalCompatibilityMode()).isEqualTo("BACKWARD");
    }

    // ---------------------------------------------------------------- write gate

    @Test
    protected void writeGateSeesEffectiveModeAndFullAscendingHistory() throws Exception {
        RecordingGate gate = new RecordingGate();
        SchemaRegistryStore store = store(gate);

        StoredSchema v1 = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of());
        assertThat(gate.calls).hasSize(2);
        assertThat(gate.calls.get(0).mode()).isEqualTo("BACKWARD"); // global default
        assertThat(gate.calls.get(0).history()).isEmpty();
        assertThat(gate.calls.get(1).history()).containsExactly(v1);
        assertThat(gate.calls.get(1).schemaText()).isEqualTo(CORE_PROTO_V2);

        store.setCompatibilityMode(CORE_SUBJECT, "FULL");
        store.register(CORE_SUBJECT, CORE_PROTO_V2 + "// v3\n", List.of());
        assertThat(gate.calls.getLast().mode()).isEqualTo("FULL");
        assertThat(gate.calls.getLast().history()).hasSize(2);
    }

    @Test
    protected void writeGateViolationsBecomeIncompatibleRegistrationException() throws Exception {
        RecordingGate gate = new RecordingGate();
        SchemaRegistryStore store = store(gate);
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());

        gate.violations = List.of("field 1 changed type", "field 2 removed");
        assertThatThrownBy(() -> store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of()))
                .isInstanceOf(IncompatibleRegistrationException.class)
                .hasMessageContaining("field 1 changed type")
                .extracting(e -> ((IncompatibleRegistrationException) e).violations())
                .isEqualTo(gate.violations);
        assertThat(store.versions(CORE_SUBJECT)).containsExactly(1);
    }

    @Test
    protected void writeGateIsSkippedWhenEffectiveModeIsNone() throws Exception {
        RecordingGate gate = new RecordingGate();
        gate.violations = List.of("would reject everything");
        SchemaRegistryStore store = store(gate);

        store.setCompatibilityMode(CORE_SUBJECT, "NONE");
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        assertThat(gate.calls).isEmpty();

        // A different subject falls back to global BACKWARD and hits the gate.
        assertThatThrownBy(() -> store.register("other.proto", CORE_PROTO, List.of()))
                .isInstanceOf(IncompatibleRegistrationException.class);
    }

    @Test
    protected void writeGateIsNotInvokedForIdenticalContent() throws Exception {
        RecordingGate gate = new RecordingGate();
        SchemaRegistryStore store = store(gate);
        store.register(CORE_SUBJECT, CORE_PROTO, List.of());

        gate.violations = List.of("boom");
        StoredSchema again = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        assertThat(again.version()).isEqualTo(1);
        assertThat(gate.calls).hasSize(1); // only the first registration
    }

    // ---------------------------------------------------------------- stub gate

    static final class RecordingGate implements SchemaRegistryStore.WriteGate {

        record Call(String subject, String mode, List<StoredSchema> history,
                    String schemaText, List<SchemaReference> references) {
        }

        final List<Call> calls = new CopyOnWriteArrayList<>();
        volatile List<String> violations = List.of();

        @Override
        public List<String> validate(String subject, String mode, List<StoredSchema> history,
                                     String schemaText, List<SchemaReference> references,
                                     SchemaRegistryStore store) {
            calls.add(new Call(subject, mode, List.copyOf(history), schemaText, List.copyOf(references)));
            return violations;
        }
    }
}
