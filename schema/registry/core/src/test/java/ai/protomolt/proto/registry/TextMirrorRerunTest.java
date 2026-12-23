package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SubjectMirrorOutcome;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A mirror to a text-only registry runs again and again against what it wrote before. The
 * destination stores equal text once and receives the files split out of binary sets, so its
 * version numbers do not follow the source's; a later run must still recognize its own work,
 * and must still refuse a history that really diverged.
 */
class TextMirrorRerunTest {

    private static final String WORDING = "Reworded.";

    private final InMemorySchemaRegistryStore source = new InMemorySchemaRegistryStore();
    private final InMemorySchemaRegistryStore destination = new InMemorySchemaRegistryStore();

    @AfterEach
    void tearDown() {
        source.close();
        destination.close();
    }

    @Test
    void rerunningATextMirrorIsANoopWhenTwoBinaryVersionsRenderAlike() {
        registerWithARewordedComment();
        assertThat(mirror("e").hasConflicts()).isFalse();
        assertThat(destination.versions("e")).containsExactly(1, 2);

        SyncReport again = mirror("e");

        assertThat(again.subjects()).singleElement().satisfies(outcome -> {
            assertThat(outcome.conflicts()).isEmpty();
            assertThat(outcome.versionsMirrored()).isZero();
            assertThat(outcome.versionsAlreadyPresent()).isEqualTo(3);
        });
        assertThat(destination.versions("e")).containsExactly(1, 2);
    }

    @Test
    void aVersionAddedAfterATextMirrorWithEqualTextsStillReachesTheDestination() {
        registerWithARewordedComment();
        assertThat(mirror("e").hasConflicts()).isFalse();
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("e", set(event("a", "b", "c"))));

        assertThat(mirror("e").hasConflicts()).isFalse();

        assertThat(destination.versions("e")).containsExactly(1, 2, 3);
        assertThat(destination.latest("e").orElseThrow().schemaText()).contains("c = 3");
    }

    @Test
    void rerunningATextMirrorIsANoopWhenABinaryVersionReturnsToEarlierContent() {
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a"))));
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a", "b"))));
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("e", set(reworded(event("a")))));
        assertThat(mirror("e").hasConflicts()).isFalse();
        assertHistory("e", "a = 1", "b = 2");

        SyncReport again = mirror("e");
        assertThat(again.hasConflicts()).isFalse();
        assertThat(again.totalVersionsMirrored()).isZero();

        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("e", set(event("a", "b", "c"))));
        assertThat(mirror("e").hasConflicts()).isFalse();
        assertHistory("e", "a = 1", "b = 2", "c = 3");

        again = mirror("e");
        assertThat(again.subjects()).singleElement().satisfies(outcome -> {
            assertThat(outcome.conflicts()).isEmpty();
            assertThat(outcome.versionsMirrored()).isZero();
            assertThat(outcome.versionsAlreadyPresent()).isEqualTo(4);
        });
    }

    @Test
    void rerunningATextMirrorIsANoopWhenTheImportIsAlsoASourceSubject() {
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("dep.proto", set(dep("x"))));
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("dep.proto", set(dep("x", "y"))));
        source.registerDescriptorSet(user("e", "entry.proto", dep("x")));
        assertThat(mirror("e").hasConflicts()).isFalse();
        assertHistory("dep.proto", "x = 1", "y = 2");

        SyncReport again = mirror("e");

        assertThat(again.subjects()).hasSize(2)
                .allSatisfy(outcome -> assertThat(outcome.conflicts()).isEmpty());
        assertThat(again.totalVersionsMirrored()).isZero();
        assertHistory("dep.proto", "x = 1", "y = 2");
    }

    @Test
    void aSubjectKeepsItsOwnOrderWhenABinarySetImportsItsLatestVersion() {
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("dep.proto", set(dep("x"))));
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("dep.proto", set(dep("x", "y"))));
        source.registerDescriptorSet(user("e", "entry.proto", dep("x", "y")));

        assertThat(mirror("e").hasConflicts()).isFalse();

        assertHistory("dep.proto", "x = 1", "y = 2");
        assertThat(destination.latest("e").orElseThrow().references())
                .containsExactly(new SchemaReference("dep.proto", "dep.proto", 2));
    }

    @Test
    void aNewTextOfAnImportThatIsAlsoASourceSubjectStillReachesTheDestination() {
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("dep.proto", set(dep("x"))));
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("dep.proto", set(dep("x", "y"))));
        source.registerDescriptorSet(user("e", "entry.proto", dep("x")));
        assertThat(mirror("e").hasConflicts()).isFalse();
        // Planned ahead of the subject's own versions, and the destination has none like it.
        source.registerDescriptorSet(user("e", "entry.proto", dep("x", "y", "z")));

        assertThat(mirror("e").hasConflicts()).isFalse();

        assertHistory("dep.proto", "x = 1", "y = 2", "z = 3");
        assertThat(destination.latest("e").orElseThrow().references())
                .containsExactly(new SchemaReference("dep.proto", "dep.proto", 3));
        SyncReport again = mirror("e");
        assertThat(again.hasConflicts()).isFalse();
        assertThat(again.totalVersionsMirrored()).isZero();
    }

    @Test
    void theOrderSubjectsAreVisitedInDoesNotMatterForAFileTheyShare() {
        source.registerDescriptorSet(user("first", "first.proto", dep("x")));
        source.registerDescriptorSet(user("second", "second.proto", dep("x", "y")));
        assertThat(mirrorAll(false).hasConflicts()).isFalse();

        SyncReport reversed = mirrorAll(true);

        assertThat(reversed.subjects()).hasSize(3)
                .allSatisfy(outcome -> assertThat(outcome.conflicts()).isEmpty());
        assertThat(reversed.totalVersionsMirrored()).isZero();
        assertHistory("dep.proto", "x = 1", "y = 2");

        source.registerDescriptorSet(user("first", "first.proto", dep("x", "y", "z")));
        assertThat(mirrorAll(true).hasConflicts()).isFalse();
        assertHistory("dep.proto", "x = 1", "y = 2", "z = 3");
        SyncReport again = mirrorAll(false);
        assertThat(again.hasConflicts()).isFalse();
        assertThat(again.totalVersionsMirrored()).isZero();
    }

    @Test
    void nothingThatNeedsAnUnreadableSubjectIsWrittenAndTheRetryCatchesUp() {
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("dep.proto", set(dep("x"))));
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("dep.proto", set(dep("x", "y"))));
        source.registerDescriptorSet(new DescriptorRegistrationRequest("e", set(
                dep("x", "y"),
                holder("mid.proto", "mid", "dep.proto", ".dep.Dep"),
                holder("entry.proto", "entry", "mid.proto", ".mid.Holder")), "entry.proto", ""));

        for (boolean reversed : new boolean[] {false, true}) {
            SyncReport failed = SelectiveRegistryFederation.mirror(
                    new TextPeer(StoreFederationPeer.of(source), reversed, Set.of("dep.proto")),
                    textPeer(destination, false), Options.matching(subject -> true));

            assertThat(failed.errors()).singleElement().asString().contains("dep.proto");
            assertThat(failed.subjects()).extracting(SubjectMirrorOutcome::sourceSubject)
                    .containsExactlyInAnyOrder("mid.proto", "e");
            assertThat(failed.subjects())
                    .allSatisfy(outcome -> assertThat(outcome.conflicts()).isNotEmpty())
                    .anySatisfy(outcome -> assertThat(outcome.conflicts()).singleElement()
                            .asString().contains("'dep.proto' is unavailable"));
            assertThat(destination.subjects()).isEmpty();
        }

        assertThat(mirrorAll(false).hasConflicts()).isFalse();
        assertHistory("dep.proto", "x = 1", "y = 2");
        assertThat(destination.versions("mid.proto")).containsExactly(1);
        assertThat(destination.versions("e")).containsExactly(1);
        assertThat(mirrorAll(false).totalVersionsMirrored()).isZero();
    }

    @Test
    void aSelectedFileThatOnlyABinarySetSuppliesIsFoundWhicheverIsVisitedFirst() {
        source.registerDescriptorSet(user("e", "entry.proto", dep("x")));
        // The named subject is visited before the filtered one; the source does not list it.
        Options options = new Options(Set.of("dep.proto"), "e"::equals, null, null, "");

        SyncReport report = SelectiveRegistryFederation.mirror(
                StoreFederationPeer.of(source), textPeer(destination, false), options);

        assertThat(report.subjects()).hasSize(2)
                .allSatisfy(outcome -> assertThat(outcome.conflicts()).isEmpty());
        assertHistory("dep.proto", "x = 1");
        assertThat(destination.versions("e")).containsExactly(1);
    }

    @Test
    void aRepeatedTextIsNotComparedAsTheLatestVersion() {
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a"))));
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a", "b"))));
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("e", set(reworded(event("a")))));
        // Compatible with version 1, whose text version 3 repeats, but not with the latest.
        FileDescriptorProto.Builder retyped = event("a", "b");
        retyped.getMessageTypeBuilder(0).getFieldBuilder(1)
                .setType(FieldDescriptorProto.Type.TYPE_INT32);
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(retyped)));

        SyncReport report = mirror("e");

        assertThat(report.subjects()).singleElement().satisfies(outcome ->
                assertThat(outcome.conflicts()).singleElement().asString()
                        .contains("v4").contains("incompatible"));
        assertThat(destination.versions("e")).containsExactly(1, 2);
    }

    @Test
    void aTextVersionThatOnlyChangesACommentIsStillMirrored() {
        String plain = "syntax = \"proto3\"; package t; message T { string a = 1; }";
        String commented = "// The T message.\n" + plain;
        source.register("t", plain, List.of());
        source.register("t", commented, List.of());

        assertThat(mirror("t").totalVersionsMirrored()).isEqualTo(2);
        assertThat(destination.latest("t").orElseThrow().schemaText()).isEqualTo(commented);
        SyncReport again = mirror("t");
        assertThat(again.hasConflicts()).isFalse();
        assertThat(again.totalVersionsMirrored()).isZero();
    }

    @Test
    void theSameVersionsInAnotherOrderAreStillADivergedHistory() {
        destination.setGlobalCompatibilityMode("NONE");
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a"))));
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a", "b"))));
        try (InMemorySchemaRegistryStore copy = new InMemorySchemaRegistryStore()) {
            copy.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a", "b"))));
            copy.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a"))));
            assertThat(mirror(copy, "e").hasConflicts()).isFalse();
        }

        assertThat(mirror("e").subjects()).singleElement().satisfies(outcome ->
                assertThat(outcome.conflicts()).singleElement().asString()
                        .contains("v1").contains("history diverged at existing version 1"));
    }

    @Test
    void aVersionTheDestinationAddedItselfStillBlocksTheMirror() {
        destination.setGlobalCompatibilityMode("NONE");
        registerWithARewordedComment();
        assertThat(mirror("e").hasConflicts()).isFalse();
        destination.register("e", """
                syntax = "proto3";
                package event;
                message Event { string a = 1; string b = 2; string local = 9; }
                """, List.of());
        assertThat(mirror("e").hasConflicts()).as("the destination is only ahead").isFalse();
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("e", set(event("a", "b", "c"))));

        assertThat(mirror("e").subjects()).singleElement().satisfies(outcome ->
                assertThat(outcome.conflicts()).singleElement().asString()
                        .contains("v4").contains("diverged at existing version 3"));
        assertThat(destination.versions("e")).containsExactly(1, 2, 3);
    }

    @Test
    void aFileSplitOutOfABinarySetIsNotAppendedToAnUnrelatedSubject() {
        destination.setGlobalCompatibilityMode("NONE");
        destination.register("dep.proto", """
                syntax = "proto3";
                package dep;
                message Dep { string local = 9; }
                """, List.of());
        source.registerDescriptorSet(user("e", "entry.proto", dep("x")));

        SyncReport report = mirror("e");

        assertThat(report.subjects())
                .filteredOn(outcome -> outcome.sourceSubject().equals("dep.proto"))
                .singleElement()
                .satisfies(outcome -> assertThat(outcome.conflicts()).singleElement().asString()
                        .contains("diverged at existing version 1"));
        assertThat(destination.versions("dep.proto")).containsExactly(1);
        assertThat(destination.versions("e")).isEmpty();
    }

    /** Three source versions, of which the second derives the text of the first. */
    private void registerWithARewordedComment() {
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a"))));
        source.registerDescriptorSet(
                DescriptorRegistrationRequest.of("e", set(reworded(event("a")))));
        source.registerDescriptorSet(DescriptorRegistrationRequest.of("e", set(event("a", "b"))));
    }

    private void assertHistory(String subject, String... newestField) {
        List<Integer> versions = destination.versions(subject);
        assertThat(versions).hasSize(newestField.length);
        for (int i = 0; i < newestField.length; i++) {
            assertThat(destination.version(subject, versions.get(i)).orElseThrow().schemaText())
                    .contains(newestField[i])
                    .doesNotContain(i + 1 < newestField.length ? newestField[i + 1] : WORDING);
        }
    }

    private SyncReport mirror(String subject) {
        return mirror(source, subject);
    }

    private SyncReport mirror(InMemorySchemaRegistryStore from, String subject) {
        return SelectiveRegistryFederation.mirrorSelected(
                StoreFederationPeer.of(from), textPeer(destination, false), Set.of(subject));
    }

    private SyncReport mirrorAll(boolean reversed) {
        return SelectiveRegistryFederation.mirror(
                textPeer(source, reversed), textPeer(destination, false),
                Options.matching(subject -> true));
    }

    private static TextPeer textPeer(InMemorySchemaRegistryStore store, boolean reversed) {
        return new TextPeer(StoreFederationPeer.of(store), reversed, Set.of());
    }

    private static DescriptorRegistrationRequest user(
            String subject, String entryFile, FileDescriptorProto.Builder dependency) {
        FileDescriptorProto.Builder entry =
                holder(entryFile, subject, dependency.getName(), ".dep.Dep");
        return new DescriptorRegistrationRequest(subject, set(dependency, entry), entryFile, "");
    }

    /** A file with one message, {@code Holder}, that has one field of the imported type. */
    private static FileDescriptorProto.Builder holder(
            String name, String packageName, String importedFile, String importedType) {
        return file(name, packageName)
                .addDependency(importedFile)
                .addMessageType(DescriptorProto.newBuilder().setName("Holder")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("held").setNumber(1)
                                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName(importedType)));
    }

    private static FileDescriptorProto.Builder event(String... fields) {
        return file("event.proto", "event").addMessageType(message("Event", fields));
    }

    private static FileDescriptorProto.Builder dep(String... fields) {
        return file("dep.proto", "dep").addMessageType(message("Dep", fields));
    }

    private static FileDescriptorProto.Builder reworded(FileDescriptorProto.Builder file) {
        return file.setSourceCodeInfo(SourceCodeInfo.newBuilder()
                .addLocation(SourceCodeInfo.Location.newBuilder()
                        .addPath(4).addPath(0).addSpan(1).addSpan(0).addSpan(4)
                        .setLeadingComments(WORDING)));
    }

    private static FileDescriptorProto.Builder file(String name, String packageName) {
        return FileDescriptorProto.newBuilder()
                .setName(name).setPackage(packageName).setSyntax("proto3");
    }

    private static DescriptorProto.Builder message(String name, String... fields) {
        DescriptorProto.Builder message = DescriptorProto.newBuilder().setName(name);
        for (String field : fields) {
            message.addField(FieldDescriptorProto.newBuilder()
                    .setName(field)
                    .setNumber(message.getFieldCount() + 1)
                    .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                    .setType(FieldDescriptorProto.Type.TYPE_STRING));
        }
        return message;
    }

    private static ByteString set(FileDescriptorProto.Builder... files) {
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        for (FileDescriptorProto.Builder file : files) {
            set.addFile(file);
        }
        return set.build().toByteString();
    }

    /**
     * A store reached as a registry that takes text only. It lists its subjects in either order
     * and fails to read the {@code unreadable} ones.
     */
    private record TextPeer(StoreFederationPeer store, boolean reversed, Set<String> unreadable)
            implements FederationPeer {

        @Override
        public String target() {
            return "text registry";
        }

        @Override
        public List<String> subjects() {
            return reversed ? store.subjects().reversed() : store.subjects();
        }

        @Override
        public List<FederatedVersion> history(String subject) {
            if (unreadable.contains(subject)) {
                throw new RegistryStoreException("timeout reading " + subject);
            }
            return store.history(subject);
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            return store.compatibilityMode(subject);
        }

        @Override
        public RegisteredVersion registerTextVersion(
                String subject, String schemaText, List<FederatedReference> references) {
            return store.registerTextVersion(subject, schemaText, references);
        }
    }
}
