package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.RegistryStoreException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.transport.ReceiveCommand;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Over HTTP a fetch into a registry that already has a commit does not bring the remote's
 * {@code HEAD}, and a hosting service moves {@code HEAD} some time after the first push. A push
 * has to land on, and a pull has to read, the branch {@code HEAD} names there too.
 */
class RemoteHeadOverHttpTest {

    @TempDir
    Path tempDir;

    private final List<AutoCloseable> open = new ArrayList<>();
    private GitSchemaRegistryStore local;
    private RegistryFederation federation;

    @BeforeEach
    void openLocalRegistryWithACommit() throws Exception {
        local = registry("local");
        local.register("note", schema("Note", "title"), List.of());
        federation = overHttp(local);
    }

    @AfterEach
    void closeAll() throws Exception {
        for (AutoCloseable resource : open.reversed()) {
            resource.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"main", "master", "trunk"})
    void everyPushExtendsTheBranchHeadNames(String branch) throws Exception {
        serveRemote(branch);
        registerRemotely("other", schema("Other", "title"));

        assertThat(push("note")).isEqualTo(1);
        local.register("late", schema("Late", "title"), List.of());
        assertThat(push("late")).isEqualTo(1);

        assertThat(remoteSubjects()).containsExactly("late", "note", "other");
        assertThat(remoteBranches()).containsExactly(branch);
    }

    @ParameterizedTest
    @ValueSource(strings = {"main", "master"})
    void aRemoteThatStartedEmptyTakesASecondPush(String branch) throws Exception {
        serveRemote(branch);

        assertThat(push("note")).isEqualTo(1);
        local.register("late", schema("Late", "title"), List.of());
        assertThat(push("late")).isEqualTo(1);

        assertThat(remoteSubjects()).containsExactly("late", "note");
        assertThat(remoteBranches()).containsExactly(branch);
    }

    @Test
    void aRemoteThatOnlyHasAReadmeTakesAPush() throws Exception {
        serveRemote("trunk");
        try (Git git = Git.open(remoteDir().toFile())) {
            ObjectId readme = RegistryGitObjects.buildDetachedCommit(git.getRepository(), null,
                    new PersonIdent("Someone", "someone@example.test"), "Initial commit",
                    Map.of("README.md", Optional.of("Schemas".getBytes(StandardCharsets.UTF_8))));
            createRemoteBranch("trunk", readme.getName());
        }

        assertThat(push("note")).isEqualTo(1);

        assertThat(remoteSubjects()).containsExactly("note");
        assertThat(remoteBranches()).containsExactly("trunk");
        assertThat(RegistryGitTestSupport.headBlob(remoteDir(), "README.md"))
                .isEqualTo("Schemas".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void anOldMainBranchIsNotReadInPlaceOfTheOneHeadNames() throws Exception {
        serveRemote("master");
        registerRemotely("other", schema("Other", "title"));
        createRemoteBranch("main", remoteTip("master"));
        registerRemotely("other", schema("Other", "title", "body"));

        assertThat(federation.pullSelected("peer", Set.of("other")).totalVersionsMirrored())
                .isEqualTo(2);
        assertThat(local.versions("other")).containsExactly(1, 2);
        assertThat(federation.sync("peer").errors()).isEmpty();
        assertThat(local.versions("peer:other")).containsExactly(1, 2);
    }

    @Test
    void aBranchWithAnyNameIsReadWhenHeadNamesIt() throws Exception {
        serveRemote("trunk");
        registerRemotely("other", schema("Other", "title"));

        assertThat(federation.pullSelected("peer", Set.of("other")).totalVersionsMirrored())
                .isEqualTo(1);
        assertThat(federation.sync("peer").subjects()).extracting(sync -> sync.localSubject())
                .containsExactly("peer:other");
    }

    @ParameterizedTest
    @CsvSource({"main, 0", "main, 100", "main, 300", "trunk, 0", "trunk, 100", "trunk, 300"})
    void theFirstPushIsVisibleWhenHeadFollowsItLater(String branch, long millis) throws Exception {
        GitHttpRemote remote = serveRemote(branch);
        remote.moveHeadToTheFirstBranchAfter(Duration.ofMillis(millis));

        assertThat(push("note")).isEqualTo(1);

        remote.awaitHeadMoves();
        assertThat(remoteSubjects()).containsExactly("note");
        assertThat(remoteBranches()).containsExactly("main");
    }

    @Test
    void theFirstPushIsVisibleWhenHeadMovesWhileTheNextNameIsTried() throws Exception {
        GitHttpRemote remote = serveRemote("trunk");
        remote.moveHeadToTheFirstBranchAfter(Duration.ofMillis(2_500));

        assertThat(push("note")).isEqualTo(1);

        remote.awaitHeadMoves();
        assertThat(remoteSubjects()).containsExactly("note");
        assertThat(remoteBranches()).containsExactly("main");
    }

    @Test
    void aPushWaitsForHeadToFollowAFirstPushSomeoneElseJustMade() throws Exception {
        GitHttpRemote remote = serveRemote("trunk");
        registerRemotely("other", schema("Other", "title"));
        createRemoteBranch("main", remoteTip("trunk"));
        deleteRemoteBranch("trunk");
        remote.moveHead("main", Duration.ofMillis(300));

        assertThat(push("note")).isEqualTo(1);

        remote.awaitHeadMoves();
        assertThat(remoteSubjects()).containsExactly("note", "other");
        assertThat(remoteBranches()).containsExactly("main");
    }

    @ParameterizedTest
    @ValueSource(strings = {"main", "master", "trunk"})
    void aFirstPushThatFindsTheBranchTakenIsAConflict(String branch) throws Exception {
        serveRemote(branch).beforeEachCommand(createFirst(branch, otherCommit()));

        assertThatThrownBy(() -> push("note"))
                .isInstanceOf(ConcurrentRegistrationConflictException.class)
                .hasMessageContainingAll("'peer'", "'" + branch + "'")
                .hasNoSuppressedExceptions();

        assertThat(remoteSubjects()).containsExactly("other");
        assertThat(remoteBranches()).containsExactly(branch);
    }

    @Test
    void aFirstPushInterruptedWhileItWaitsForHeadTakesItsBranchBack() throws Exception {
        serveRemote("trunk");
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean stillInterrupted = new AtomicBoolean();
        Thread pusher = Thread.ofPlatform().start(() -> {
            failure.set(catchThrowable(() -> push("note")));
            stillInterrupted.set(Thread.currentThread().isInterrupted());
        });
        while (!pusher.join(Duration.ofMillis(5))) {
            if (Stream.of(pusher.getStackTrace())
                    .anyMatch(frame -> frame.getMethodName().equals("sleep"))) {
                pusher.interrupt();
            }
        }

        assertThat(failure.get()).isInstanceOf(RegistryStoreException.class)
                .hasRootCauseInstanceOf(InterruptedException.class);
        assertThat(stillInterrupted).isTrue();
        assertThat(remoteBranches()).isEmpty();
    }

    @Test
    void aPushTheRemoteRefusesIsNotAConflict() throws Exception {
        serveRemote("main").beforeEachCommand((repository, command) -> command.setResult(
                ReceiveCommand.Result.REJECTED_OTHER_REASON, "branch is protected"));

        assertThatThrownBy(() -> push("note"))
                .isInstanceOf(RegistryStoreException.class)
                .isNotInstanceOf(ConcurrentRegistrationConflictException.class)
                .hasMessageContainingAll("'peer'", "branch is protected");
    }

    @Test
    void firstPushesAtOnceAllLandOrConflict() throws Exception {
        try (ExecutorService pushers = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < 6; round++) {
                Path dir = tempDir.resolve("race-" + round);
                try (GitHttpRemote remote = new GitHttpRemote(dir, "main")) {
                    remote.moveHeadToTheFirstBranchAfter(Duration.ofMillis(50));
                    CyclicBarrier start = new CyclicBarrier(2);
                    List<Future<Boolean>> pushes = new ArrayList<>();
                    for (String name : List.of("left", "right")) {
                        GitSchemaRegistryStore store = registry(name + round);
                        store.register(name, schema("Shared", name), List.of());
                        RegistryFederation pusher = federation(store, remote);
                        pushes.add(pushers.submit(landsOrConflicts(pusher, name, start)));
                    }
                    List<String> landed = new ArrayList<>();
                    if (pushes.get(0).get()) {
                        landed.add("left");
                    }
                    if (pushes.get(1).get()) {
                        landed.add("right");
                    }
                    remote.awaitHeadMoves();
                    assertThat(landed).isNotEmpty();
                    assertThat(subjectsOf(dir)).containsExactlyElementsOf(landed);
                }
            }
        }
    }

    @Test
    void aBranchTheRemoteDoesNotLetGoOfIsNamedInTheError() throws Exception {
        serveRemote("master").forbidDeletes();

        assertThatThrownBy(() -> push("note"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContainingAll("are on branch 'master' of remote 'peer'",
                        "keeps what the push put on 'main'");

        assertThat(remoteSubjects()).containsExactly("note");
        assertThat(push("note")).isZero();
    }

    @Test
    void aRefusedFirstPushNamesTheBranchesTheRemoteDoesNotLetGoOf() throws Exception {
        serveRemote("trunk").forbidDeletes();

        assertThatThrownBy(() -> push("note"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContainingAll("its HEAD names none of the branches [main, master]",
                        "keeps what the push put on 'main'", "'master' (REJECTED");

        assertThat(remoteBranches()).containsExactly("main", "master");
    }

    private static Callable<Boolean> landsOrConflicts(
            RegistryFederation pusher, String subject, CyclicBarrier start) {
        return () -> {
            start.await();
            try {
                pusher.pushSelected("peer", Set.of(subject));
                return true;
            } catch (ConcurrentRegistrationConflictException e) {
                return false;
            }
        };
    }

    /** Creates {@code branch} at {@code commit} when a push arrives, before the push is applied. */
    private static BiConsumer<Repository, ReceiveCommand> createFirst(
            String branch, OtherCommit commit) {
        return (repository, command) -> {
            if (command.getType() == ReceiveCommand.Type.CREATE) {
                commit.placeOn(repository, branch);
            }
        };
    }

    /** A commit another registry made, which registers the subject {@code other}. */
    private OtherCommit otherCommit() throws Exception {
        Path dir = tempDir.resolve("elsewhere");
        registry("elsewhere").register("other", schema("Other", "title"), List.of());
        return new OtherCommit(dir, RegistryGitTestSupport.head(dir));
    }

    private record OtherCommit(Path dir, String commit) {
        void placeOn(Repository repository, String branch) {
            try (Git target = Git.wrap(repository)) {
                target.fetch().setRemote(dir.toUri().toString())
                        .setRefSpecs(Constants.R_HEADS + "master:" + Constants.R_HEADS + branch)
                        .call();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private GitHttpRemote serveRemote(String branch) throws Exception {
        GitHttpRemote remote = new GitHttpRemote(remoteDir(), branch);
        open.add(remote);
        federation.addRemote("peer", remote.url());
        return remote;
    }

    private static RegistryFederation overHttp(GitSchemaRegistryStore store) {
        return RegistryFederation.over(store, OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("127.0.0.1"))
                .build());
    }

    private static RegistryFederation federation(
            GitSchemaRegistryStore store, GitHttpRemote remote) {
        RegistryFederation federation = overHttp(store);
        federation.addRemote("peer", remote.url());
        return federation;
    }

    private int push(String subject) {
        return federation.pushSelected("peer", Set.of(subject)).totalVersionsMirrored();
    }

    private GitSchemaRegistryStore registry(String name) throws Exception {
        Path dir = tempDir.resolve(name);
        Git.init().setDirectory(dir.toFile()).setBare(true).setInitialBranch("master")
                .call().close();
        GitSchemaRegistryStore store =
                GitSchemaRegistryStore.builder().repositoryDir(dir).build();
        open.add(store);
        return store;
    }

    private Path remoteDir() {
        return tempDir.resolve("remote");
    }

    private void registerRemotely(String subject, String text) {
        try (GitSchemaRegistryStore remote =
                GitSchemaRegistryStore.builder().repositoryDir(remoteDir()).build()) {
            remote.register(subject, text, List.of());
        }
    }

    /** The subjects a registry opened on the remote repository serves. */
    private List<String> remoteSubjects() {
        return subjectsOf(remoteDir());
    }

    private static List<String> subjectsOf(Path dir) {
        try (GitSchemaRegistryStore remote =
                GitSchemaRegistryStore.builder().repositoryDir(dir).build()) {
            return remote.subjects();
        }
    }

    private List<String> remoteBranches() throws Exception {
        try (Git git = Git.open(remoteDir().toFile())) {
            return git.getRepository().getRefDatabase().getRefsByPrefix(Constants.R_HEADS).stream()
                    .map(Ref::getName)
                    .map(name -> name.substring(Constants.R_HEADS.length()))
                    .sorted()
                    .toList();
        }
    }

    private String remoteTip(String branch) throws Exception {
        try (Git git = Git.open(remoteDir().toFile())) {
            return git.getRepository().resolve(Constants.R_HEADS + branch).getName();
        }
    }

    private void createRemoteBranch(String branch, String commit) throws Exception {
        try (Git git = Git.open(remoteDir().toFile())) {
            RefUpdate update = git.getRepository().updateRef(Constants.R_HEADS + branch);
            update.setNewObjectId(ObjectId.fromString(commit));
            assertThat(update.update()).isEqualTo(RefUpdate.Result.NEW);
        }
    }

    private void deleteRemoteBranch(String branch) throws Exception {
        try (Git git = Git.open(remoteDir().toFile())) {
            RefUpdate update = git.getRepository().updateRef(Constants.R_HEADS + branch);
            update.setForceUpdate(true);
            update.delete();
        }
    }

    private static String schema(String message, String... fields) {
        StringBuilder text = new StringBuilder("syntax = \"proto3\";\nmessage ")
                .append(message).append(" {\n");
        for (int i = 0; i < fields.length; i++) {
            text.append("  string ").append(fields[i]).append(" = ").append(i + 1).append(";\n");
        }
        return text.append("}\n").toString();
    }
}
