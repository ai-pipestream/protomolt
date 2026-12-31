package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.SchemaRegistryStoreContractTest;

import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs the store contract against {@link GitSchemaRegistryStore} plus the git-specific
 * behavior: one commit per write, persistence across reopen, {@link SchemaRegistryStore#refresh()}
 * after external commits, on-disk layout and two-store lock contention.
 */
class GitSchemaRegistryStoreTest extends SchemaRegistryStoreContractTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** A third revision of {@link #CORE_PROTO}, distinct in content from v1 and v2. */
    private static final String CORE_PROTO_V3 = """
            syntax = "proto3";
            package common.v1;
            message Core {
              string id = 1;
              string name = 2;
              string label = 3;
            }
            """;

    @TempDir
    Path tempDir;

    private int repos;

    @Override
    protected SchemaRegistryStore create(SchemaRegistryStore.WriteGate gate) {
        return GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("repo-" + repos++))
                .writeGate(gate)
                .build();
    }

    private GitSchemaRegistryStore storeAt(Path dir) {
        return GitSchemaRegistryStore.builder().repositoryDir(dir).build();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "{}", "null", "[]",
            "{\"compatibility\":\"FULL\",\"nextGlobalId\":\"1\"}",
            "{\"compatibility\":\"FULL\",\"nextGlobalId\":0}",
            "{\"compatibility\":\"TYPO\",\"nextGlobalId\":1}"
    })
    void malformedGlobalMetadataDoesNotBecomeFreshStoreDefaults(String metadata) throws Exception {
        Path dir = tempDir.resolve("corrupt-global");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            Files.writeString(dir.resolve("registry.json"), metadata);
            RegistryGitTestSupport.commitWorkingTree(dir, "Commit corrupt registry metadata");
            assertThatThrownBy(store::globalCompatibilityMode)
                    .isInstanceOf(ai.protomolt.proto.registry.RegistryStoreException.class)
                    .hasMessageContaining("registry.json");
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"{}", "null", "{\"compatibility\":\"TYPO\"}"})
    void malformedSubjectPolicyDoesNotFallBackToGlobal(String metadata) throws Exception {
        Path dir = tempDir.resolve("corrupt-subject");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register("sample.proto", CORE_PROTO, List.of());
            Path subjectDir = dir.resolve("subjects").resolve("sample.proto");
            Files.createDirectories(subjectDir);
            Files.writeString(subjectDir.resolve("config.json"), metadata);
            RegistryGitTestSupport.commitWorkingTree(dir, "Commit corrupt subject policy");
            store.refresh();
            assertThatThrownBy(() -> store.compatibilityMode("sample.proto"))
                    .isInstanceOf(ai.protomolt.proto.registry.RegistryStoreException.class)
                    .hasMessageContaining("config.json");
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "null", "{}", "negative", "fractional", "overflow", "inconsistent", "coerced", "wrong-total"
    })
    void corruptCommittedScoreFailsOnRead(String mutation) throws Exception {
        Path dir = tempDir.resolve("corrupt-score");
        try (var store = storeAt(dir)) {
            store.register("sample.proto", CORE_PROTO, List.of());
            RegistryGitTestSupport.checkoutHead(dir);
            var path = dir.resolve("subjects/sample.proto/v1.json");
            var metadata = JSON.readValue(path.toFile(), ObjectNode.class);
            var score = (ObjectNode) metadata.required("documentationScore");
            switch (mutation) {
                case "null" -> metadata.putNull("documentationScore");
                case "{}" -> score.removeAll();
                case "negative" -> score.put("reusedBy", -1);
                case "fractional" -> score.put("eligible", 2.5);
                case "overflow" -> score.put("documented", 1L << 32);
                case "inconsistent" -> score.put("documented", 3);
                case "coerced" -> score.put("owner", "false");
                case "wrong-total" -> score.put("total", 100);
                default -> throw new AssertionError(mutation);
            }
            JSON.writeValue(path.toFile(), metadata);
            RegistryGitTestSupport.commitWorkingTree(dir, "Commit corrupt documentation score");
            store.refresh();
            assertThatThrownBy(() -> store.latest("sample.proto"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("documentation score").hasMessageContaining("sample.proto");
        }
    }

    // ---------------------------------------------------------------- git behavior

    @Test
    void descriptorLookupDistinguishesAbsentArtifactFromUnavailableRepository() throws Exception {
        Path dir = tempDir.resolve("descriptor-unavailable");
        String fingerprint = "a".repeat(64);
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            assertThat(store.descriptorSet(fingerprint)).isEmpty();
            Files.move(dir, tempDir.resolve("descriptor-moved"));
            assertThatThrownBy(() -> store.descriptorSet(fingerprint))
                    .isInstanceOf(ai.protomolt.proto.registry.RegistryStoreException.class)
                    .hasMessageContaining("unavailable");
        }
    }

    @Test
    void descriptorDirectoryIsCorruptionNotAbsence() throws Exception {
        Path dir = tempDir.resolve("descriptor-directory");
        String fingerprint = "a".repeat(64);
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            // A committed tree where the artifact blob belongs is corruption, not absence.
            Path artifact = dir.resolve("descriptors/sha256/" + fingerprint + ".pb");
            Files.createDirectories(artifact);
            Files.writeString(artifact.resolve("inner.bin"), "noise");
            RegistryGitTestSupport.commitWorkingTree(dir, "Commit a tree at the artifact path");
            assertThatThrownBy(() -> store.descriptorSet(fingerprint))
                    .isInstanceOf(ai.protomolt.proto.registry.RegistryStoreException.class)
                    .hasMessageContaining(fingerprint);
        }
    }

    @Test
    void descriptorParentFileIsCorruptionNotAbsence() throws Exception {
        Path dir = tempDir.resolve("descriptor-parent-file");
        String fingerprint = "a".repeat(64);
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            // A committed blob where the descriptors directory belongs is corruption.
            Files.writeString(dir.resolve("descriptors"), "not a directory");
            RegistryGitTestSupport.commitWorkingTree(dir, "Commit a file at the descriptors path");
            assertThatThrownBy(() -> store.descriptorSet(fingerprint))
                    .isInstanceOf(ai.protomolt.proto.registry.RegistryStoreException.class)
                    .hasMessageContaining(fingerprint);
        }
    }

    @Test
    void committedDescriptorReadsFailLoudlyWhenTheRepositoryIsUnavailable() throws Exception {
        Path dir = tempDir.resolve("descriptor-link");
        var bytes = descriptorSet();
        String fingerprint = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.putDescriptorSet(fingerprint, bytes);
            assertThat(store.descriptorSet(fingerprint)).contains(bytes);
            Files.move(dir, tempDir.resolve("descriptor-moved"));
            assertThatThrownBy(() -> store.descriptorSet(fingerprint))
                    .isInstanceOf(ai.protomolt.proto.registry.RegistryStoreException.class)
                    .hasMessageContaining("unavailable");
        }
    }

    @Test
    void oversizedCommittedDescriptorIsCorruptionNotAnOutage() throws Exception {
        Path dir = tempDir.resolve("descriptor-oversized");
        var bytes = descriptorSet();
        String fingerprint = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            RegistryGitTestSupport.checkoutHead(dir);
            String relative = "descriptors/sha256/" + fingerprint + ".pb";
            Path artifact = dir.resolve(relative);
            Files.createDirectories(artifact.getParent());
            Files.write(artifact, new byte[ai.protomolt.proto.registry.DescriptorSetArtifacts.MAX_BYTES + 1]);
            RegistryGitTestSupport.commitWorkingTree(dir, "Oversize descriptor");

            assertThatThrownBy(() -> store.descriptorSet(fingerprint))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("descriptor set exceeds the 16 MiB limit");
            assertThatThrownBy(() -> store.putDescriptorSet(fingerprint, bytes))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("descriptor set exceeds the 16 MiB limit");
        }
    }

    @Test
    void descriptorSetsSurviveRegistryRestart() throws Exception {
        Path dir = tempDir.resolve("descriptors");
        var bytes = descriptorSet();
        String fingerprint = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.putDescriptorSet(fingerprint, bytes);
        }
        try (GitSchemaRegistryStore reopened = storeAt(dir)) {
            assertThat(reopened.descriptorSet(fingerprint)).contains(bytes);
        }
        assertThat(RegistryGitTestSupport.headBlob(
                dir, "descriptors/sha256/" + fingerprint + ".pb")).isEqualTo(bytes.toByteArray());
    }

    @Test
    void everyWriteIsExactlyOneCommitWithADescriptiveMessage() throws Exception {
        Path dir = tempDir.resolve("commits");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of());
            store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of()); // idempotent: no commit
            store.setCompatibilityMode(CORE_SUBJECT, "FULL");
            store.setGlobalCompatibilityMode("NONE");
        }
        assertThat(commitMessages(dir)).containsExactly( // git log is newest-first
                "Set global compatibility NONE",
                "Set compatibility " + CORE_SUBJECT + " FULL",
                "Register " + CORE_SUBJECT + " v2",
                "Register " + CORE_SUBJECT + " v1");
    }

    @Test
    void refusedExtensionRangeOptionsLeaveNoCommit() throws Exception {
        Path dir = tempDir.resolve("refused");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            String head = RegistryGitTestSupport.head(dir);

            assertThatThrownBy(() -> store.registerDescriptorSet(new DescriptorRegistrationRequest(
                    CORE_SUBJECT, extensionRangeOptionsSet(), "ranges.proto", "ranges-op")))
                    .isInstanceOf(InvalidSchemaException.class);
            assertThatThrownBy(() -> store.register(
                    "ranges", EXTENSION_RANGE_OPTIONS_PROTO, List.of()))
                    .isInstanceOf(InvalidSchemaException.class);

            assertThat(RegistryGitTestSupport.head(dir)).isEqualTo(head);
        }
    }

    @Test
    void commitsCarryTheConfiguredAuthor() throws Exception {
        Path dir = tempDir.resolve("author");
        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(dir)
                .author("Registry Bot", "bot@example.com")
                .build()) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
        }
        try (Git git = Git.open(dir.toFile())) {
            RevCommit head = git.log().setMaxCount(1).call().iterator().next();
            assertThat(head.getAuthorIdent().getName()).isEqualTo("Registry Bot");
            assertThat(head.getAuthorIdent().getEmailAddress()).isEqualTo("bot@example.com");
        }
    }

    @Test
    void layoutUsesUrlEncodedSubjectDirectories() throws Exception {
        Path dir = tempDir.resolve("layout");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            store.setCompatibilityMode(CORE_SUBJECT, "FULL");
        }
        // The layout is pinned against the committed tree, not the (never written) worktree.
        String encoded = URLEncoder.encode(CORE_SUBJECT, StandardCharsets.UTF_8);
        assertThat(RegistryGitTestSupport.headBlob(dir, "subjects/" + encoded + "/v1.proto"))
                .isEqualTo(CORE_PROTO.getBytes(StandardCharsets.UTF_8));
        assertThat(RegistryGitTestSupport.headBlob(dir, "subjects/" + encoded + "/v1.json"))
                .isNotNull();
        assertThat(RegistryGitTestSupport.headBlob(dir, "subjects/" + encoded + "/config.json"))
                .isNotNull();
        assertThat(RegistryGitTestSupport.headBlob(dir, "registry.json")).isNotNull();
    }

    @Test
    void stateSurvivesReopeningTheRepository() throws Exception {
        Path dir = tempDir.resolve("reopen");
        StoredSchema user;
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            user = store.register(USER_SUBJECT, USER_PROTO,
                    List.of(new SchemaReference(CORE_SUBJECT, CORE_SUBJECT, 1)));
            store.setCompatibilityMode(USER_SUBJECT, "FULL");
            store.setGlobalCompatibilityMode("FORWARD");
        }
        try (GitSchemaRegistryStore reopened = storeAt(dir)) {
            assertThat(reopened.subjects()).containsExactly(CORE_SUBJECT, USER_SUBJECT);
            assertThat(reopened.latest(USER_SUBJECT)).contains(user);
            assertThat(reopened.byGlobalId(user.globalId())).contains(user);
            assertThat(reopened.compatibilityMode(USER_SUBJECT)).contains("FULL");
            assertThat(reopened.globalCompatibilityMode()).isEqualTo("FORWARD");
            // The globalId counter continues, never reusing ids.
            StoredSchema next = reopened.register("new.proto", CORE_PROTO, List.of());
            assertThat(next.globalId()).isGreaterThan(user.globalId());
        }
    }

    @Test
    void refreshSeesVersionsCommittedExternally() throws Exception {
        Path dir = tempDir.resolve("external");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            StoredSchema v1 = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            assertThat(store.latest(CORE_SUBJECT)).contains(v1); // populate the cached index

            commitVersionExternally(dir, CORE_SUBJECT, 2, CORE_PROTO_V2, v1.globalId() + 1);
            assertThat(store.versions(CORE_SUBJECT)).containsExactly(1); // still the cached view

            store.refresh();
            assertThat(store.versions(CORE_SUBJECT)).containsExactly(1, 2);
            StoredSchema v2 = store.latest(CORE_SUBJECT).orElseThrow();
            assertThat(v2.schemaText()).isEqualTo(CORE_PROTO_V2);
            assertThat(v2.globalId()).isEqualTo(v1.globalId() + 1);
        }
    }

    /**
     * The counter in {@code registry.json} is advisory: an external commit can add versions
     * without touching it. The index recomputes the floor from the ids actually present, so a
     * stale counter cannot hand out an id that is already in use.
     */
    @Test
    void aStaleCounterAfterAnExternalCommitDoesNotReissueAGlobalId() throws Exception {
        Path dir = tempDir.resolve("stale-counter");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            StoredSchema v1 = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            assertThat(v1.globalId()).isEqualTo(1);

            // v2 lands with globalId 5 while registry.json still claims the next id is 2.
            commitVersionExternally(dir, CORE_SUBJECT, 2, CORE_PROTO_V2, 5, 2);
            assertThat(nextGlobalIdCommitted(dir)).isEqualTo(2);

            StoredSchema v3 = store.register(CORE_SUBJECT, CORE_PROTO_V3, List.of());

            assertThat(v3.version()).isEqualTo(3);
            assertThat(v3.globalId()).isEqualTo(6);
            // The externally committed schema is still reachable under its own id.
            assertThat(store.byGlobalId(5))
                    .map(StoredSchema::schemaText)
                    .contains(CORE_PROTO_V2);
            assertThat(store.byGlobalId(6)).contains(v3);
            assertThat(nextGlobalIdCommitted(dir)).isEqualTo(7);
        }
    }

    @Test
    void twoStoresOnOneRepositoryRegisterConcurrentlyWithoutCorruption() throws Exception {
        Path dir = tempDir.resolve("contention");
        int perStore = 4;
        try (GitSchemaRegistryStore storeA = storeAt(dir);
                GitSchemaRegistryStore storeB = storeAt(dir);
                ExecutorService pool = Executors.newFixedThreadPool(2)) {
            CountDownLatch start = new CountDownLatch(1);
            Future<List<StoredSchema>> a = pool.submit(() -> registerAll(storeA, "a", perStore, start));
            Future<List<StoredSchema>> b = pool.submit(() -> registerAll(storeB, "b", perStore, start));
            start.countDown();

            List<StoredSchema> all = new ArrayList<>(a.get());
            all.addAll(b.get());
            assertThat(all).hasSize(2 * perStore);
            assertThat(all.stream().map(StoredSchema::globalId).toList()).doesNotHaveDuplicates();

            storeA.refresh();
            assertThat(storeA.subjects()).hasSize(2 * perStore);
        }
        assertThat(commitMessages(dir)).hasSize(2 * perStore);
    }

    @Test
    void writesLeaveTheWorkingTreeUntouched() throws Exception {
        Path dir = tempDir.resolve("untouched-worktree");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            store.putWorkflow("ingest.v1", "{\"steps\":[]}");
            store.putConfig("limits", "{}");
        }
        try (var files = Files.list(dir)) {
            assertThat(files.map(path -> path.getFileName().toString()))
                    .containsExactlyInAnyOrder(".git", RegistryLayout.LOCK_FILE);
        }
    }

    @Test
    void workingTreeFilesAreNotAuthoritative() throws Exception {
        Path dir = tempDir.resolve("stale-worktree");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            StoredSchema v1 = store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            // A stale or corrupt working-tree copy of a committed document changes nothing.
            Path subjectDir = dir.resolve("subjects")
                    .resolve(URLEncoder.encode(CORE_SUBJECT, StandardCharsets.UTF_8));
            Files.createDirectories(subjectDir);
            Path proto = subjectDir.resolve("v1.proto");
            Files.writeString(proto, "this is not the committed schema");
            assertThat(store.latest(CORE_SUBJECT)).contains(v1);

            Files.delete(proto);
            Files.delete(subjectDir);
            assertThat(store.latest(CORE_SUBJECT)).contains(v1);
            assertThat(store.subjects()).containsExactly(CORE_SUBJECT);
        }
    }

    @Test
    void executableModesAndUntouchedFilesSurviveTreeReconstruction() throws Exception {
        Path dir = tempDir.resolve("executable-modes");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.register(CORE_SUBJECT, CORE_PROTO, List.of());
            // An external tool checks out the registry and adds an executable helper.
            RegistryGitTestSupport.checkoutHead(dir);
            Path tool = dir.resolve("tool.sh");
            Files.writeString(tool, "#!/bin/sh\nexit 0\n");
            Files.setPosixFilePermissions(tool,
                    java.nio.file.attribute.PosixFilePermissions.fromString("rwxr-xr-x"));
            RegistryGitTestSupport.commitWorkingTree(dir, "Add executable helper");

            // The next registry write rebuilds the trees it touches; everything else
            // carries over byte- and mode-identical.
            store.register(CORE_SUBJECT, CORE_PROTO_V2, List.of());

            String encoded = URLEncoder.encode(CORE_SUBJECT, StandardCharsets.UTF_8);
            assertThat(RegistryGitTestSupport.headBlobMode(dir, "tool.sh"))
                    .isEqualTo(org.eclipse.jgit.lib.FileMode.EXECUTABLE_FILE);
            assertThat(RegistryGitTestSupport.headBlob(dir, "subjects/" + encoded + "/v1.proto"))
                    .isEqualTo(CORE_PROTO.getBytes(StandardCharsets.UTF_8));
            assertThat(store.versions(CORE_SUBJECT)).containsExactly(1, 2);
        }
    }

    // ---------------------------------------------------------------- workflows

    @Test
    void aWorkflowRoundTripsAndEachPutIsOneCommit() throws Exception {
        Path dir = tempDir.resolve("workflow-roundtrip");
        String workflowJson = """
                {"steps":[{"call":"enrich"},{"call":"index"}]}""";
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.putWorkflow("ingest.v1", workflowJson);

            assertThat(store.workflow("ingest.v1")).contains(workflowJson);
        }
        // The document is pinned in the committed tree.
        assertThat(RegistryGitTestSupport.headBlob(dir, "workflows/ingest.v1.json"))
                .isEqualTo(workflowJson.getBytes(StandardCharsets.UTF_8));
        assertThat(commitMessages(dir)).containsExactly("Put workflow ingest.v1");
    }

    @Test
    void puttingAnExistingNameReplacesTheDocumentAndKeepsTheOldOneInHistory() throws Exception {
        Path dir = tempDir.resolve("workflow-overwrite");
        try (GitSchemaRegistryStore store = storeAt(dir)) {
            store.putWorkflow("ingest", "{\"v\":1}");
            store.putWorkflow("ingest", "{\"v\":2}");

            assertThat(store.workflow("ingest")).contains("{\"v\":2}");
            assertThat(store.workflows()).containsExactly("ingest");
        }
        // Overwriting is a second commit, not an edit in place: the v1 document stays in the log.
        assertThat(commitMessages(dir)).containsExactly("Put workflow ingest", "Put workflow ingest");
    }

    @Test
    void anUnknownWorkflowNameReadsAsEmpty() throws Exception {
        try (GitSchemaRegistryStore store = storeAt(tempDir.resolve("workflow-missing"))) {
            assertThat(store.workflows()).isEmpty();
            assertThat(store.workflow("never-stored")).isEmpty();

            store.putWorkflow("stored", "{}");
            assertThat(store.workflow("never-stored")).isEmpty();
        }
    }

    @Test
    void workflowsAreListedSortedRegardlessOfWriteOrder() throws Exception {
        try (GitSchemaRegistryStore store = storeAt(tempDir.resolve("workflow-order"))) {
            store.putWorkflow("zeta", "{}");
            store.putWorkflow("alpha", "{}");
            store.putWorkflow("Beta_2", "{}");
            store.putWorkflow("mid.workflow-1", "{}");

            assertThat(store.workflows())
                    .containsExactly("Beta_2", "alpha", "mid.workflow-1", "zeta");
        }
    }

    @Test
    void workflowNamesOutsideTheAllowedCharacterSetAreRejected() throws Exception {
        try (GitSchemaRegistryStore store = storeAt(tempDir.resolve("workflow-names"))) {
            for (String rejected : List.of("", "   ", "has space", "a/b", "a\\b", "a:b", "a$b",
                    "workflows/../escape", "naïve")) {
                assertThatThrownBy(() -> store.putWorkflow(rejected, "{}"))
                        .as("putWorkflow(%s)", rejected)
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("Workflow names use [A-Za-z0-9._-]; got '" + rejected + "'");
                assertThatThrownBy(() -> store.workflow(rejected))
                        .as("workflow(%s)", rejected)
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> store.putWorkflow(null, "{}"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Workflow names use [A-Za-z0-9._-]; got 'null'");

            // Rejected names are refused before anything is written.
            assertThat(store.workflows()).isEmpty();
        }
    }

    @Test
    void putWorkflowRejectsANullDocument() throws Exception {
        try (GitSchemaRegistryStore store = storeAt(tempDir.resolve("workflow-null-doc"))) {
            assertThatThrownBy(() -> store.putWorkflow("ingest", null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("workflowJson");
        }
    }

    // ---------------------------------------------------------------- helpers

    private static List<StoredSchema> registerAll(SchemaRegistryStore store, String prefix,
                                                  int count, CountDownLatch start) throws Exception {
        start.await();
        List<StoredSchema> registered = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            registered.add(store.register(prefix + "/v1/s" + i + ".proto", CORE_PROTO, List.of()));
        }
        return registered;
    }

    /** Hand-crafts a new version + counter update and commits it with plain JGit. */
    private static void commitVersionExternally(Path repoDir, String subject, int version,
                                                String schemaText, int globalId) throws Exception {
        commitVersionExternally(repoDir, subject, version, schemaText, globalId, globalId + 1);
    }

    /** As above, but writes an explicit {@code nextGlobalId} so it can be left stale. */
    private static void commitVersionExternally(Path repoDir, String subject, int version,
                                                String schemaText, int globalId,
                                                int nextGlobalId) throws Exception {
        String encoded = URLEncoder.encode(subject, StandardCharsets.UTF_8);
        RegistryGitTestSupport.checkoutHead(repoDir); // porcelain stages the index: materialize it
        Path subjectDir = repoDir.resolve("subjects").resolve(encoded);
        Files.createDirectories(subjectDir);
        Files.writeString(subjectDir.resolve("v" + version + ".proto"), schemaText);
        var meta = JSON.createObjectNode()
                .put("globalId", globalId)
                .put("contentHash", SchemaContents.contentHash(schemaText, List.of()));
        meta.putArray("references");
        Files.writeString(subjectDir.resolve("v" + version + ".json"), meta.toString());
        Files.writeString(repoDir.resolve("registry.json"), JSON.createObjectNode()
                .put("compatibility", "BACKWARD")
                .put("nextGlobalId", nextGlobalId)
                .toString());
        try (Git git = Git.open(repoDir.toFile())) {
            git.add()
                    .addFilepattern("subjects/" + encoded + "/v" + version + ".proto")
                    .addFilepattern("subjects/" + encoded + "/v" + version + ".json")
                    .addFilepattern("registry.json")
                    .call();
            git.commit().setMessage("External register " + subject + " v" + version).call();
        }
    }

    private static int nextGlobalIdCommitted(Path repoDir) throws Exception {
        byte[] bytes = RegistryGitTestSupport.headBlob(repoDir, "registry.json");
        return JSON.readTree(new String(bytes, StandardCharsets.UTF_8)).path("nextGlobalId").asInt();
    }

    private static List<String> commitMessages(Path repoDir) throws Exception {
        try (Git git = Git.open(repoDir.toFile())) {
            List<String> messages = new ArrayList<>();
            for (RevCommit commit : git.log().call()) {
                messages.add(commit.getFullMessage().strip());
            }
            return messages;
        }
    }
}
