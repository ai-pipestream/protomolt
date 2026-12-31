package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.IncompatibleRegistrationException;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.ScopeNotFoundException;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopeInfo;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionRequest;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionResult;
import ai.protomolt.proto.registry.StoredSchema;
import ai.protomolt.proto.registry.WorkflowDocumentStore;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Exercises branch-per-scope registry isolation ({@code refs/heads/scopes/<scope>}), bare-repo
 * compatibility, zero working-tree/DirCache pollution, atomic multi-subject promotion, conflict
 * isolation, and CAS fault injection on {@link GitSchemaRegistryStore}.
 */
class BranchPerScopeWorkflowTest {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final String BASE_ID_PROTO = """
            syntax = "proto3";
            package scoped.common.v1;
            message EntityId {
              string uuid = 1;
            }
            """;

    private static final String ORDER_V1_PROTO = """
            syntax = "proto3";
            package scoped.orders.v1;
            import "scoped/common/v1/id.proto";
            message Order {
              scoped.common.v1.EntityId id = 1;
              int64 cents = 2;
            }
            """;

    private static final String ORDER_V2_COMPATIBLE = """
            syntax = "proto3";
            package scoped.orders.v1;
            import "scoped/common/v1/id.proto";
            message Order {
              scoped.common.v1.EntityId id = 1;
              int64 cents = 2;
              string note = 3;
            }
            """;

    private static final String ORDER_INCOMPATIBLE = """
            syntax = "proto3";
            package scoped.orders.v1;
            import "scoped/common/v1/id.proto";
            message Order {
              scoped.common.v1.EntityId id = 1;
              string cents = 2;
            }
            """;

    private static final String PAYMENT_BINARY_PROTO = """
            syntax = "proto3";
            package scoped.payments.v1;
            message PaymentReceipt {
              string receipt_id = 1;
              int64 settled_cents = 2;
            }
            """;

    @TempDir
    Path tempDir;

    @Test
    void validatesScopeNamesRejectingTraversalSlashesLocksAndReservedRefs() {
        ScopedSchemaRegistryStore.requireScopeName("team-a");
        ScopedSchemaRegistryStore.requireScopeName("billing.v2_rc1");

        for (String bad : List.of(
                "",
                " ",
                ".hidden",
                "-leading",
                "trailing.",
                "a..b",
                "team/sub",
                "team\\sub",
                "team.lock",
                "TEAM.LOCK",
                "HEAD",
                "main",
                "master",
                "bad space",
                "bad:colon",
                "Team",
                "team-A",
                "a".repeat(129))) {
            assertThatThrownBy(() -> ScopedSchemaRegistryStore.requireScopeName(bad))
                    .as("scope '%s' should be rejected", bad)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void promotesInterleavedSubjectHistoriesOnceInReferenceOrder() throws Exception {
        try (var store = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("interleaved")).build()) {
            store.setGlobalCompatibilityMode("NONE");
            store.createScope("team-a");
            var team = store.forScope("team-a");
            team.register("a.proto", BASE_ID_PROTO, List.of());
            team.register("b.proto", ORDER_V1_PROTO,
                    List.of(new SchemaReference("scoped/common/v1/id.proto", "a.proto", 1)));
            team.register("a.proto", """
                    syntax = "proto3";
                    package scoped.audit.v1;
                    import "b.proto";
                    message Receipt { scoped.orders.v1.Order order = 1; }
                    """, List.of(new SchemaReference("b.proto", "b.proto", 1)));
            assertThat(team.latest("a.proto").orElseThrow().documentationScore().orElseThrow().reusedBy())
                    .isOne();
            var request = ScopePromotionRequest.selectedSubjects("team-a", List.of("a.proto"));
            var before = store.repository().resolve(Constants.HEAD);
            var promoted = store.promoteScope(request);
            assertThat(promoted.promoted()).extracting(v -> v.subject() + ":" + v.scopeVersion())
                    .containsExactly("a.proto:1", "b.proto:1", "a.proto:2");
            assertThat(store.repository().resolve("HEAD^")).isEqualTo(before);
            assertThat(store.latest("a.proto").orElseThrow().documentationScore().orElseThrow().reusedBy())
                    .isOne();
            assertThat(store.version("a.proto", 2).orElseThrow().references())
                    .containsExactly(new SchemaReference("b.proto", "b.proto", 1));
            assertThat(store.version("b.proto", 1).orElseThrow().references())
                    .containsExactly(new SchemaReference("scoped/common/v1/id.proto", "a.proto", 1));
            assertThat(store.promoteScope(request).noop()).isTrue();
            assertThat(store.repository().resolve(Constants.HEAD).getName()).isEqualTo(promoted.targetCommitId());
        }
    }

    @Test
    void aCyclicImportedScopeLeavesBothRefsUntouched() throws Exception {
        try (var store = GitSchemaRegistryStore.builder().repositoryDir(tempDir.resolve("cycle")).build()) {
            store.register("base.proto", BASE_ID_PROTO, List.of());
            store.createScope("team-a");
            var scope = store.forScope("team-a");
            scope.register("order.proto", ORDER_V1_PROTO,
                    List.of(new SchemaReference("scoped/common/v1/id.proto", "base.proto", 1)));

            // An externally authored Git commit can introduce a cycle that registration cannot create.
            String ref = RegistryScopes.scopeRefName("team-a");
            var tip = store.repository().resolve(ref);
            var refs = List.of(new SchemaReference("order.proto", "order.proto", 1));
            var cyclic = new StoredSchema("base.proto", 1, 1, BASE_ID_PROTO, refs,
                    SchemaContents.contentHash(BASE_ID_PROTO, refs), Optional.empty());
            var spec = new RegistryGitObjects.CommitSpec(ref, tip, tip, store.author(), "Import cyclic scope", false);
            String path = store.layout().subjectDir("base.proto") + "/v1.json";
            String imported = RegistryGitObjects.commitToRef(store.repository(), spec,
                    Map.of(path, Optional.of(RegistryMetadata.metadataJson(store.json(), cyclic)
                            .getBytes(StandardCharsets.UTF_8))), store.writeHook());
            var before = store.repository().resolve(Constants.HEAD);

            assertThatThrownBy(() -> store.promoteScope(ScopePromotionRequest.allSubjects("team-a")))
                    .isInstanceOf(InvalidSchemaException.class).hasMessageContaining("cyclic");
            assertThat(store.repository().resolve(Constants.HEAD)).isEqualTo(before);
            assertThat(store.repository().resolve(ref).getName()).isEqualTo(imported);
        }
    }

    @Test
    void aWriteThroughAnExistingScopeViewIsRefusedOnceTheScopeIsDeleted() throws Exception {
        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("scope-delete-race"))
                .writeGate(new CompatibilityWriteGate())
                .build()) {
            store.register("scoped/common/v1/id.proto", BASE_ID_PROTO, List.of());
            store.createScope("team-a");
            assertThat(store.scopeExists("team-a")).isTrue();
            SchemaRegistryStore served = store.forExistingScope("team-a");

            assertThat(store.deleteScope("team-a")).isTrue();
            assertThat(store.scopeExists("team-a")).isFalse();

            assertThatThrownBy(() -> served.register(
                    "scoped/drafts/v1/scratch.proto", BASE_ID_PROTO, List.of()))
                    .isInstanceOf(ConcurrentRegistrationConflictException.class)
                    .hasMessageContaining("no longer exists");
            assertThat(store.scopeExists("team-a")).isFalse();
            assertThat(store.subjects()).containsExactly("scoped/common/v1/id.proto");
        }
    }

    @Test
    void isolatesScopedBranchesWithoutMutatingHeadWorkingTreeOrSiblingScopesAndPromotesAtomically()
            throws Exception {
        Path repoDir = tempDir.resolve("scoped-nonbare");
        ByteString paymentDescriptorSet = COMPILER.compile(ProtoSourceSet.builder()
                        .add("scoped/payments/v1/receipt.proto", PAYMENT_BINARY_PROTO, "test")
                        .build())
                .descriptorSet()
                .toByteString();

        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(repoDir)
                .writeGate(new CompatibilityWriteGate())
                .build()) {

            // Seed main with base EntityId schema
            StoredSchema baseOnMain =
                    store.register("scoped/common/v1/id.proto", BASE_ID_PROTO, List.of());
            assertThat(baseOnMain.globalId()).isEqualTo(1);
            ObjectId initialMainHead = store.repository().resolve(Constants.HEAD);

            // Fork team-a and team-b explicitly
            ScopeInfo teamAInfo = store.createScope("team-a");
            ScopeInfo teamBInfo = store.createScope("team-b");
            assertThat(teamAInfo.commitId()).isEqualTo(initialMainHead.getName());
            assertThat(teamBInfo.commitId()).isEqualTo(initialMainHead.getName());
            assertThat(store.scopes()).containsExactly("team-a", "team-b");

            SchemaRegistryStore teamA = store.forScope("team-a");
            SchemaRegistryStore teamB = store.forScope("team-b");

            // team-a relaxes compatibility to NONE on its own branch, registers Order v1 + binary PaymentReceipt + experimental draft
            teamA.setGlobalCompatibilityMode("NONE");
            assertThat(store.globalCompatibilityMode()).isEqualTo("BACKWARD");
            assertThat(teamB.globalCompatibilityMode()).isEqualTo("BACKWARD");

            teamA.register(
                    "scoped/orders/v1/order.proto",
                    ORDER_V1_PROTO,
                    List.of(new SchemaReference(
                            "scoped/common/v1/id.proto", "scoped/common/v1/id.proto", 1)));
            DescriptorRegistrationResult binReg = teamA.registerDescriptorSet(
                    new DescriptorRegistrationRequest(
                            "scoped/payments/v1/receipt.proto",
                            paymentDescriptorSet,
                            "scoped/payments/v1/receipt.proto",
                            "op-scope-a-1"));
            assertThat(binReg.replayed()).isFalse();
            teamA.register("scoped/drafts/v1/scratch.proto", BASE_ID_PROTO, List.of());
            ((WorkflowDocumentStore) teamA).putWorkflow("draft-flow", "{\"steps\":[]}");
            ((ConfigDocumentStore) teamA).putConfig("draft-cfg", "{\"limit\":10}");

            // team-b registers an independent subject concurrently
            teamB.register("scoped/shipping/v1/shipment.proto", BASE_ID_PROTO, List.of());

            // Verify strict isolation: HEAD and working tree on main remain untouched!
            assertThat(store.repository().resolve(Constants.HEAD)).isEqualTo(initialMainHead);
            assertThat(store.subjects()).containsExactly("scoped/common/v1/id.proto");
            assertThat(store.workflows()).isEmpty();
            assertThat(store.configs()).isEmpty();
            assertThat(Files.exists(repoDir.resolve("subjects"))).isFalse();
            assertThat(teamB.subjects()).containsExactly(
                    "scoped/common/v1/id.proto", "scoped/shipping/v1/shipment.proto");

            // Promote team-b first so main advances and allocates globalId=2
            ScopePromotionResult promotedB =
                    store.promoteScope(ScopePromotionRequest.allSubjects("team-b"));
            assertThat(promotedB.noop()).isFalse();
            assertThat(promotedB.promoted()).hasSize(1);
            assertThat(promotedB.promoted().getFirst().globalId()).isEqualTo(2);

            // Selectively promote ONLY order.proto and receipt.proto from team-a (leaving scratch.proto on team-a!)
            ScopePromotionResult promotedA = store.promoteScope(
                    ScopePromotionRequest.selectedSubjects(
                            "team-a",
                            Set.of(
                                    "scoped/orders/v1/order.proto",
                                    "scoped/payments/v1/receipt.proto")));
            assertThat(promotedA.noop()).isFalse();
            assertThat(promotedA.promoted()).hasSize(2);
            // Global IDs on main must be monotonically unique (3 and 4), never colliding with team-b's globalId=2!
            assertThat(promotedA.promoted())
                    .extracting(ScopedSchemaRegistryStore.PromotedSubject::globalId)
                    .containsExactly(3, 4);

            assertThat(store.subjects())
                    .containsExactly(
                            "scoped/common/v1/id.proto",
                            "scoped/orders/v1/order.proto",
                            "scoped/payments/v1/receipt.proto",
                            "scoped/shipping/v1/shipment.proto")
                    .doesNotContain("scoped/drafts/v1/scratch.proto");
            assertThat(store.versionDescriptorSet("scoped/payments/v1/receipt.proto", 1))
                    .contains(paymentDescriptorSet);

            // Re-promoting the same selection is an idempotent no-op
            ObjectId postPromoteHead = store.repository().resolve(Constants.HEAD);
            ScopePromotionResult replay = store.promoteScope(
                    ScopePromotionRequest.selectedSubjects(
                            "team-a",
                            Set.of(
                                    "scoped/orders/v1/order.proto",
                                    "scoped/payments/v1/receipt.proto")));
            assertThat(replay.noop()).isTrue();
            assertThat(store.repository().resolve(Constants.HEAD)).isEqualTo(postPromoteHead);

            // Deleting team-b removes only refs/heads/scopes/team-b
            assertThat(store.deleteScope("team-b")).isTrue();
            assertThat(store.deleteScope("team-b")).isFalse();
            assertThat(store.scopes()).containsExactly("team-a");
        }

        // Reopen store from disk and verify durability of both main and remaining scope branch
        try (GitSchemaRegistryStore reopened = GitSchemaRegistryStore.builder()
                .repositoryDir(repoDir)
                .writeGate(new CompatibilityWriteGate())
                .build()) {
            assertThat(reopened.scopes()).containsExactly("team-a");
            assertThat(reopened.forScope("team-a").subjects())
                    .contains("scoped/drafts/v1/scratch.proto");
            assertThat(reopened.subjects())
                    .doesNotContain("scoped/drafts/v1/scratch.proto");
            assertThat(reopened.versionDescriptorSet("scoped/payments/v1/receipt.proto", 1))
                    .contains(paymentDescriptorSet);
        }
    }

    @Test
    void enforcesTargetCompatibilityAndAtomicCasFaultIsolationOnBareRepository() throws Exception {
        Path bareDir = tempDir.resolve("scoped-bare.git");
        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(bareDir)
                .bareInit(true)
                .writeGate(new CompatibilityWriteGate())
                .build()) {
            assertThat(store.repository().isBare()).isTrue();
            store.register("scoped/common/v1/id.proto", BASE_ID_PROTO, List.of());
            store.register(
                    "scoped/orders/v1/order.proto",
                    ORDER_V1_PROTO,
                    List.of(new SchemaReference(
                            "scoped/common/v1/id.proto", "scoped/common/v1/id.proto", 1)));

            // Unknown scope promotion fails with ScopeNotFoundException
            assertThatThrownBy(() -> store.promoteScope(
                    ScopePromotionRequest.allSubjects("nonexistent")))
                    .isInstanceOf(ScopeNotFoundException.class);

            // Scope 'breaking-draft' sets NONE locally and registers incompatible Order v2
            SchemaRegistryStore draft = store.forScope("breaking-draft");
            draft.setGlobalCompatibilityMode("NONE");
            draft.register(
                    "scoped/orders/v1/order.proto",
                    ORDER_INCOMPATIBLE,
                    List.of(new SchemaReference(
                            "scoped/common/v1/id.proto", "scoped/common/v1/id.proto", 1)));

            ObjectId headBeforeRefused = store.repository().resolve(Constants.HEAD);
            assertThatThrownBy(() -> store.promoteScope(
                    ScopePromotionRequest.allSubjects("breaking-draft")))
                    .isInstanceOf(IncompatibleRegistrationException.class);
            assertThat(store.repository().resolve(Constants.HEAD)).isEqualTo(headBeforeRefused);
            assertThat(store.versions("scoped/orders/v1/order.proto")).containsExactly(1);

            // Scope 'compatible-v2' registers compatible Order v2
            SchemaRegistryStore good = store.forScope("compatible-v2");
            good.register(
                    "scoped/orders/v1/order.proto",
                    ORDER_V2_COMPATIBLE,
                    List.of(new SchemaReference(
                            "scoped/common/v1/id.proto", "scoped/common/v1/id.proto", 1)));

            // Stale expectedTargetCommit precondition fails closed with ConcurrentRegistrationConflictException
            assertThatThrownBy(() -> store.promoteScope(new ScopePromotionRequest(
                    "compatible-v2",
                    Set.of("scoped/orders/v1/order.proto"),
                    "",
                    "0000000000000000000000000000000000000000")))
                    .isInstanceOf(ConcurrentRegistrationConflictException.class);

            // Fault injection before ref update leaves HEAD untouched, and retry succeeds cleanly
            store.writeHook(stage -> {
                if (stage == RegistryGitObjects.WriteStage.AFTER_COMMIT) {
                    throw new IOException("simulated crash before ref CAS");
                }
            });
            assertThatThrownBy(() -> store.promoteScope(
                    ScopePromotionRequest.allSubjects("compatible-v2")))
                    .isInstanceOf( ai.protomolt.proto.registry.RegistryStoreException.class);
            assertThat(store.repository().resolve(Constants.HEAD)).isEqualTo(headBeforeRefused);

            store.writeHook(RegistryGitObjects.WriteHook.NONE);
            ScopePromotionResult succeeded =
                    store.promoteScope(ScopePromotionRequest.allSubjects("compatible-v2"));
            assertThat(succeeded.promoted()).hasSize(1);
            assertThat(store.versions("scoped/orders/v1/order.proto")).containsExactly(1, 2);
        }
    }

    @Test
    void exposesMainAndStagedGlobalIdsToCustomWriteGateDuringPromotion() {
        java.util.List<String> observedSubjectsAtGate = new java.util.ArrayList<>();
        SchemaRegistryStore.WriteGate inspectingGate =
                (subject, mode, existingHistory, candidateText, references, stagingStore) -> {
                    for (int id = 1; id <= 6; id++) {
                        stagingStore.byGlobalId(id)
                                .ifPresent(s -> observedSubjectsAtGate.add(
                                        s.globalId() + ":" + s.subject()));
                    }
                    return List.of();
                };
        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("scoped-global-id-gate"))
                .bareInit(true)
                .writeGate(inspectingGate)
                .build()) {
            store.register("scoped/common/v1/id.proto", BASE_ID_PROTO, List.of());
            store.register(
                    "scoped/orders/v1/order.proto",
                    ORDER_V1_PROTO,
                    List.of(new SchemaReference(
                            "scoped/common/v1/id.proto", "scoped/common/v1/id.proto", 1)));
            store.createScope("team-gate");
            SchemaRegistryStore scoped = store.forScope("team-gate");
            scoped.register("scoped/a/v1/a.proto", BASE_ID_PROTO, List.of());
            scoped.register(
                    "scoped/orders/v1/order.proto",
                    ORDER_V2_COMPATIBLE,
                    List.of(new SchemaReference(
                            "scoped/common/v1/id.proto", "scoped/common/v1/id.proto", 1)));
            observedSubjectsAtGate.clear();

            ScopePromotionResult res =
                    store.promoteScope(ScopePromotionRequest.allSubjects("team-gate"));
            assertThat(res.promoted()).hasSize(2);
            assertThat(observedSubjectsAtGate)
                    .contains(
                            "1:scoped/common/v1/id.proto",
                            "2:scoped/orders/v1/order.proto",
                            "3:scoped/a/v1/a.proto");
        }
    }
}
