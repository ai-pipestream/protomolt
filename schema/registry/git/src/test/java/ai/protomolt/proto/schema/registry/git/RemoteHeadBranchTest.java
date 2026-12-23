package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.RegistryStoreException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A registry reads the branch its repository's HEAD names, so federation has to push to, and
 * read from, that branch of a remote, whatever its name is.
 */
class RemoteHeadBranchTest {

    private static final String NOTE = """
            syntax = "proto3";
            package note;
            message Note {
              string title = 1;
            }
            """;

    private static final String OTHER = """
            syntax = "proto3";
            package other;
            message Other {
              string title = 1;
            }
            """;

    @TempDir
    Path tempDir;

    private GitSchemaRegistryStore local;
    private RegistryFederation federation;

    @BeforeEach
    void openLocalRegistry() throws Exception {
        Path dir = tempDir.resolve("local");
        initialize(dir, "master");
        local = GitSchemaRegistryStore.builder().repositoryDir(dir).build();
        federation = RegistryFederation.over(
                local, OutboundChannelPolicy.builder().allowScheme("file").build());
        federation.addRemote("peer", remoteDir().toUri().toString());
    }

    @AfterEach
    void closeLocalRegistry() {
        local.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"main", "master"})
    void aPushToAnEmptyRemoteLandsWhereItsRegistryReads(String remoteBranch) throws Exception {
        initialize(remoteDir(), remoteBranch);
        local.register("note", NOTE, List.of());

        assertThat(federation.pushSelected("peer", Set.of("note")).totalVersionsMirrored())
                .isEqualTo(1);

        assertThat(remoteSubjects()).containsExactly("note");
        assertThat(remoteBranches()).containsExactly(remoteBranch);
    }

    @Test
    void aPushToAnEmptyRemoteTriesTheNameOfTheLocalBranchToo() throws Exception {
        initialize(remoteDir(), "trunk");
        Path dir = tempDir.resolve("local-trunk");
        initialize(dir, "trunk");
        try (GitSchemaRegistryStore onTrunk =
                GitSchemaRegistryStore.builder().repositoryDir(dir).build()) {
            onTrunk.register("note", NOTE, List.of());
            RegistryFederation fromTrunk = RegistryFederation.over(
                    onTrunk, OutboundChannelPolicy.builder().allowScheme("file").build());
            fromTrunk.addRemote("peer", remoteDir().toUri().toString());

            fromTrunk.pushSelected("peer", Set.of("note"));
        }

        assertThat(remoteSubjects()).containsExactly("note");
        assertThat(remoteBranches()).containsExactly("trunk");
    }

    @Test
    void aPushToAnEmptyRemoteWhoseHeadCannotBeFoundIsRefusedAndLeavesNothing() throws Exception {
        initialize(remoteDir(), "trunk");
        local.register("note", NOTE, List.of());

        assertThatThrownBy(() -> federation.pushSelected("peer", Set.of("note")))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContainingAll("'peer'", "HEAD", "master", "main");

        assertThat(remoteBranches()).isEmpty();
    }

    @Test
    void aPushExtendsTheBranchTheRemotesHeadNames() throws Exception {
        initialize(remoteDir(), "trunk");
        registerRemotely("other", OTHER);
        String before = RegistryGitTestSupport.head(remoteDir());
        local.register("note", NOTE, List.of());

        assertThat(federation.pushSelected("peer", Set.of("note")).totalVersionsMirrored())
                .isEqualTo(1);

        assertThat(remoteSubjects()).containsExactly("note", "other");
        assertThat(remoteBranches()).containsExactly("trunk");
        try (Git git = Git.open(remoteDir().toFile())) {
            assertThat(git.log().setMaxCount(2).call()).extracting(commit -> commit.getName())
                    .contains(before);
        }
    }

    @Test
    void anUnusedMainBranchOfTheRemoteIsNeitherPushedToNorReadFrom() throws Exception {
        initialize(remoteDir(), "master");
        registerRemotely("other", OTHER);
        String stale = RegistryGitTestSupport.head(remoteDir());
        createRemoteBranch("main", stale);
        registerRemotely("late", OTHER);
        local.register("note", NOTE, List.of());

        assertThat(federation.pushSelected("peer", Set.of("note")).totalVersionsMirrored())
                .isEqualTo(1);
        assertThat(remoteSubjects()).containsExactly("late", "note", "other");
        assertThat(remoteTip("main")).isEqualTo(stale);

        assertThat(federation.pullSelected("peer", Set.of("late")).totalVersionsMirrored())
                .isEqualTo(1);
        assertThat(federation.sync("peer").subjects()).extracting(sync -> sync.remoteSubject())
                .contains("late");
    }

    @Test
    void aPushIsRefusedWhenTheRemotesHeadNamesNoBranch() throws Exception {
        initialize(remoteDir(), "trunk");
        registerRemotely("other", OTHER);
        try (Git git = Git.open(remoteDir().toFile())) {
            git.getRepository().updateRef("HEAD").link("refs/heads/gone");
        }
        String before = remoteTip("trunk");
        local.register("note", NOTE, List.of());

        assertThatThrownBy(() -> federation.pushSelected("peer", Set.of("note")))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContainingAll("'peer'", "HEAD", "trunk");

        assertThat(remoteBranches()).containsExactly("trunk");
        assertThat(remoteTip("trunk")).isEqualTo(before);
    }

    @Test
    void aSyncReadsTheBranchTheRemotesHeadNames() throws Exception {
        initialize(remoteDir(), "trunk");
        registerRemotely("other", OTHER);

        assertThat(federation.sync("peer").subjects()).extracting(sync -> sync.localSubject())
                .containsExactly("peer:other");
        assertThat(federation.pullSelected("peer", Set.of("other")).totalVersionsMirrored())
                .isEqualTo(1);
    }

    private Path remoteDir() {
        return tempDir.resolve("remote");
    }

    private static void initialize(Path dir, String branch) throws Exception {
        Git.init().setDirectory(dir.toFile()).setBare(true).setInitialBranch(branch).call().close();
    }

    private void registerRemotely(String subject, String text) {
        try (GitSchemaRegistryStore remote =
                GitSchemaRegistryStore.builder().repositoryDir(remoteDir()).build()) {
            remote.register(subject, text, List.of());
        }
    }

    /** The subjects a registry opened on the remote repository serves. */
    private List<String> remoteSubjects() {
        try (GitSchemaRegistryStore remote =
                GitSchemaRegistryStore.builder().repositoryDir(remoteDir()).build()) {
            return remote.subjects();
        }
    }

    private List<String> remoteBranches() throws Exception {
        try (Git git = Git.open(remoteDir().toFile())) {
            return git.getRepository().getRefDatabase().getRefsByPrefix("refs/heads/").stream()
                    .map(Ref::getName)
                    .map(name -> name.substring("refs/heads/".length()))
                    .sorted()
                    .toList();
        }
    }

    private String remoteTip(String branch) throws Exception {
        try (Git git = Git.open(remoteDir().toFile())) {
            return git.getRepository().resolve("refs/heads/" + branch).getName();
        }
    }

    private void createRemoteBranch(String branch, String commit) throws Exception {
        try (Git git = Git.open(remoteDir().toFile())) {
            RefUpdate update = git.getRepository().updateRef("refs/heads/" + branch);
            update.setNewObjectId(ObjectId.fromString(commit));
            assertThat(update.update()).isEqualTo(RefUpdate.Result.NEW);
        }
    }
}
