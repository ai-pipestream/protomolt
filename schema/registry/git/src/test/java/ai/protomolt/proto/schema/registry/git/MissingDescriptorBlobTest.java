package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionRequest;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.StoreFederationPeer;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A version recorded as binary whose descriptor blob is absent from the commit is an error on
 * every path that reads it, never a text version: a mirror would otherwise register the derived
 * text in place of the binary for good.
 */
class MissingDescriptorBlobTest {

    private static final String BYTES_MISSING = "bytes are missing";

    @TempDir
    Path tempDir;

    private GitSchemaRegistryStore damaged;
    private GitSchemaRegistryStore other;

    @BeforeEach
    void setUp() {
        damaged = store("damaged");
        other = store("other");
    }

    @AfterEach
    void tearDown() {
        damaged.close();
        other.close();
    }

    @Test
    void aStoreReadFailsForTheDamagedVersionOnly() throws Exception {
        damaged.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x")));
        damaged.register("text", "syntax = \"proto3\"; message Text {}", List.of());
        dropDescriptors(damaged);

        assertThatThrownBy(() -> damaged.versionDescriptorArtifact("e", 1))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("'e' version 1")
                .hasMessageContaining(BYTES_MISSING);
        assertThat(damaged.versionDescriptorArtifact("text", 1)).isEmpty();
    }

    @Test
    void aMirrorBetweenStoresReportsTheSubjectAndWritesNothing() throws Exception {
        damaged.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x")));
        dropDescriptors(damaged);

        var report = SelectiveRegistryFederation.mirrorSelected(
                StoreFederationPeer.of(damaged), StoreFederationPeer.of(other), Set.of("e"));

        assertThat(report.errors()).singleElement().asString().contains(BYTES_MISSING);
        assertThat(report.totalVersionsMirrored()).isZero();
        assertThat(other.subjects()).isEmpty();
    }

    @Test
    void aPullFromADamagedRemoteWritesNothing() throws Exception {
        damaged.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x")));
        dropDescriptors(damaged);

        var report = federationToDamaged().pullSelected("damaged", Set.of("e"));

        assertThat(report.errors()).singleElement().asString().contains(BYTES_MISSING);
        assertThat(report.totalVersionsMirrored()).isZero();
        assertThat(other.subjects()).isEmpty();
    }

    @Test
    void aPushOntoADamagedRemoteAddsNoVersion() throws Exception {
        damaged.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x")));
        dropDescriptors(damaged);
        String before = RegistryGitTestSupport.head(tempDir.resolve("damaged"));
        other.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x")));
        other.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x", "y")));

        var report = federationToDamaged().pushSelected("damaged", Set.of("e"));

        assertThat(report.subjects()).singleElement().satisfies(outcome ->
                assertThat(outcome.conflicts()).singleElement().asString()
                        .contains(BYTES_MISSING));
        assertThat(RegistryGitTestSupport.head(tempDir.resolve("damaged"))).isEqualTo(before);
    }

    @Test
    void aWholeRemoteSyncSkipsTheSubjectAndImportsTheOthers() throws Exception {
        damaged.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x")));
        damaged.register("text", "syntax = \"proto3\"; message Text {}", List.of());
        dropDescriptors(damaged);

        RegistryFederation.SyncReport report = federationToDamaged().sync("damaged");

        assertThat(report.errors()).singleElement().asString()
                .contains("subject 'e' v1")
                .contains("which the remote does not carry");
        assertThat(other.subjects()).containsExactly("damaged:text");
    }

    @Test
    void aPromotionOntoADamagedMainVersionIsRefused() throws Exception {
        damaged.register("text", "syntax = \"proto3\"; message Text {}", List.of());
        damaged.createScope("team-a");
        // Only main holds the binary, so the scope cannot supply its bytes.
        damaged.registerDescriptorSet(DescriptorRegistrationRequest.of("e", eventSet("x")));
        damaged.forScope("team-a").register("e", """
                syntax = "proto3";
                package event;
                message Event { string x = 1; string y = 2; }
                """, List.of());
        dropDescriptors(damaged);

        assertThatThrownBy(() -> damaged.promoteScope(
                ScopePromotionRequest.selectedSubjects("team-a", List.of("e"))))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining(BYTES_MISSING);
        assertThat(damaged.versions("e")).containsExactly(1);
    }

    private GitSchemaRegistryStore store(String name) {
        return GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve(name))
                .bareInit(true)
                .writeGate(new CompatibilityWriteGate())
                .build();
    }

    private RegistryFederation federationToDamaged() {
        RegistryFederation federation = RegistryFederation.over(
                other, OutboundChannelPolicy.builder().allowScheme("file").build());
        federation.addRemote("damaged", tempDir.resolve("damaged").toUri().toString());
        return federation;
    }

    private static ByteString eventSet(String... fields) {
        DescriptorProto.Builder event = DescriptorProto.newBuilder().setName("Event");
        for (String field : fields) {
            event.addField(FieldDescriptorProto.newBuilder()
                    .setName(field)
                    .setNumber(event.getFieldCount() + 1)
                    .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                    .setType(FieldDescriptorProto.Type.TYPE_STRING));
        }
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("event.proto").setPackage("event").setSyntax("proto3")
                        .addMessageType(event))
                .build()
                .toByteString();
    }

    /** Commits HEAD's tree without its descriptors directory, as a partial history import would. */
    private static void dropDescriptors(GitSchemaRegistryStore store) throws Exception {
        Repository repository = store.repository();
        ObjectId head = repository.resolve(Constants.HEAD);
        try (var walk = new RevWalk(repository);
                var tree = new TreeWalk(repository);
                var inserter = repository.newObjectInserter()) {
            tree.addTree(walk.parseCommit(head).getTree());
            TreeFormatter kept = new TreeFormatter();
            boolean dropped = false;
            while (tree.next()) {
                if (tree.getNameString().equals("descriptors")) {
                    dropped = true;
                } else {
                    kept.append(tree.getNameString(), tree.getFileMode(0), tree.getObjectId(0));
                }
            }
            assertThat(dropped).as("the commit held descriptors to lose").isTrue();
            CommitBuilder commit = new CommitBuilder();
            commit.setTreeId(kept.insertTo(inserter));
            commit.setParentId(head);
            commit.setAuthor(store.author());
            commit.setCommitter(store.author());
            commit.setMessage("Lose the descriptor blobs");
            ObjectId damagedHead = inserter.insert(commit);
            inserter.flush();
            RefUpdate update = repository.updateRef(Constants.HEAD);
            update.setNewObjectId(damagedHead);
            assertThat(update.update()).isEqualTo(RefUpdate.Result.FAST_FORWARD);
        }
        store.refresh();
    }
}
