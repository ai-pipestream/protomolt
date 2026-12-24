package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.FederationPeer.RegisteredVersion;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for subject renaming ({@code subjectMapper}) and discovery-failure isolation in
 * subject-selective federation: renamed mirrors land under the mapped name without spurious
 * compatibility conflicts, diverged renamed targets report against the mapped name, and
 * transport failures while reading histories are reported instead of aborting the run.
 */
class SelectiveRegistryFederationTest {

    private static final String ORDERS_V1 = """
            syntax = "proto3";
            package example.fed.rename;

            message Order {
              string id = 1;
            }
            """;

    private static final String ORDERS_V2 = """
            syntax = "proto3";
            package example.fed.rename;

            message Order {
              string id = 1;
              optional string note = 2;
            }
            """;

    private static final String DIVERGENT_V1 = """
            syntax = "proto3";
            package example.fed.rename;

            message Order {
              int32 id = 1;
            }
            """;

    @Test
    void renamedSubjectsMirrorToMappedNamesWithoutConflicts() {
        try (SchemaRegistryStore source = new InMemorySchemaRegistryStore();
             SchemaRegistryStore destination = new InMemorySchemaRegistryStore()) {
            source.register("orders", ORDERS_V1, List.of());
            source.register("orders", ORDERS_V2, List.of());

            SyncReport report = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"),
                    StoreFederationPeer.of(destination, "destination"),
                    SelectiveRegistryFederation.Options.forSubjects(Set.of("orders"))
                            .withSubjectMapper(name -> "renamed-" + name));

            assertThat(report.hasConflicts()).isFalse();
            assertThat(report.subjects()).hasSize(1);
            assertThat(report.subjects().get(0).sourceSubject()).isEqualTo("orders");
            assertThat(report.subjects().get(0).targetSubject()).isEqualTo("renamed-orders");
            assertThat(report.totalVersionsMirrored()).isEqualTo(2);
            assertThat(destination.subjects()).containsExactly("renamed-orders");
            assertThat(destination.versions("renamed-orders")).hasSize(2);
        }
    }

    @Test
    void renamedDivergedTargetReportsConflictAgainstMappedName() {
        try (SchemaRegistryStore source = new InMemorySchemaRegistryStore();
             SchemaRegistryStore destination = new InMemorySchemaRegistryStore()) {
            source.register("orders", ORDERS_V1, List.of());
            destination.register("renamed-orders", DIVERGENT_V1, List.of());

            SyncReport report = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"),
                    StoreFederationPeer.of(destination, "destination"),
                    SelectiveRegistryFederation.Options.forSubjects(Set.of("orders"))
                            .withSubjectMapper(name -> "renamed-" + name));

            assertThat(report.hasConflicts()).isTrue();
            assertThat(report.totalVersionsMirrored()).isZero();
            assertThat(report.subjects()).hasSize(1);
            assertThat(report.subjects().get(0).targetSubject()).isEqualTo("renamed-orders");
            assertThat(report.subjects().get(0).conflicts())
                    .anySatisfy(conflict -> assertThat(conflict).contains("renamed-orders"));
        }
    }

    @Test
    void sourceDiscoveryFailureIsReportedInsteadOfAborting() {
        FakePeer source = new FakePeer("source");
        source.addSubject("orders");
        source.failHistory = true;
        FakePeer destination = new FakePeer("destination");

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("orders")));

        assertThat(report.hasConflicts()).isTrue();
        assertThat(report.errors()).anySatisfy(error -> assertThat(error).contains("orders"));
        assertThat(report.subjects()).isEmpty();
    }

    @Test
    void destinationDiscoveryFailureIsIsolatedPerSubject() {
        FakePeer source = new FakePeer("source");
        source.addVersion("orders", ORDERS_V1);
        FakePeer destination = new FakePeer("destination");
        destination.failHistory = true;

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("orders")));

        assertThat(report.hasConflicts()).isTrue();
        assertThat(report.errors()).isEmpty();
        assertThat(report.subjects()).hasSize(1);
        assertThat(report.subjects().get(0).conflicts())
                .anySatisfy(conflict -> assertThat(conflict).contains("orders"));
    }

    @Test
    void selectedMissingSubjectIsReportedWithoutDroppingTheOthers() {
        FakePeer source = new FakePeer("source");
        source.addVersion("orders", ORDERS_V1);
        FakePeer destination = new FakePeer("destination");

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("missing", "orders")));

        assertThat(report.hasConflicts()).isTrue();
        assertThat(report.subjects())
                .anySatisfy(subject -> {
                    assertThat(subject.sourceSubject()).isEqualTo("missing");
                    assertThat(subject.conflicts())
                            .anySatisfy(conflict -> assertThat(conflict).contains("not found"));
                });
        assertThat(report.totalVersionsMirrored()).isEqualTo(1);
        assertThat(destination.subjects()).containsExactly("orders");
    }

    @Test
    void destinationHeadRaceIsIsolatedToTheRacingSubject() {
        FakePeer source = new FakePeer("source");
        source.addVersion("orders", ORDERS_V1);
        source.addVersion("invoices", ORDERS_V1);
        FakePeer destination = new FakePeer("destination");
        destination.conflictSubject = "orders";

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("orders", "invoices")));

        assertThat(report.errors()).isEmpty();
        assertThat(report.subjects())
                .anySatisfy(subject -> {
                    assertThat(subject.sourceSubject()).isEqualTo("orders");
                    assertThat(subject.conflicts())
                            .anySatisfy(conflict -> assertThat(conflict).contains("raced"));
                    assertThat(subject.versionsMirrored()).isZero();
                });
        assertThat(report.subjects())
                .anySatisfy(subject -> {
                    assertThat(subject.sourceSubject()).isEqualTo("invoices");
                    assertThat(subject.conflicts()).isEmpty();
                    assertThat(subject.versionsMirrored()).isEqualTo(1);
                });
    }

    /** Minimal in-memory {@link FederationPeer} with injectable history failures. */
    @Test
    void aTextOnlyMirrorOfABinarySetCreatesOnlyTheEntryClosureSubjects() {
        try (SchemaRegistryStore source = new InMemorySchemaRegistryStore()) {
            source.registerDescriptorSet(new DescriptorRegistrationRequest(
                    "entry-subject", closureWithStraySet(), "entry.proto", "op-closure"));
            FakePeer destination = new FakePeer("destination");

            SyncReport report = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"),
                    destination,
                    SelectiveRegistryFederation.Options.forSubjects(Set.of("entry-subject")));

            assertThat(report.hasConflicts()).isFalse();
            assertThat(destination.subjects())
                    .containsExactlyInAnyOrder("dep.proto", "entry-subject");
        }
    }

    @Test
    void anEntryFileNamedLikeAWellKnownFileStillBringsItsImports() {
        ByteString set = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("leaf.proto").setPackage("leaf").setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("Leaf")))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("google/protobuf/any.proto").setPackage("google.protobuf")
                        .setSyntax("proto3").addDependency("leaf.proto")
                        .addMessageType(DescriptorProto.newBuilder().setName("Any")
                                .addField(FieldDescriptorProto.newBuilder()
                                        .setName("leaf").setNumber(1)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                        .setTypeName(".leaf.Leaf"))))
                .build()
                .toByteString();
        try (SchemaRegistryStore source = new InMemorySchemaRegistryStore()) {
            source.registerDescriptorSet(new DescriptorRegistrationRequest(
                    "custom-any", set, "google/protobuf/any.proto", ""));
            FakePeer destination = new FakePeer("destination");

            SyncReport report = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"),
                    destination,
                    SelectiveRegistryFederation.Options.forSubjects(Set.of("custom-any")));

            assertThat(report.subjects())
                    .allSatisfy(outcome -> assertThat(outcome.conflicts()).isEmpty());
            assertThat(destination.subjects())
                    .containsExactlyInAnyOrder("leaf.proto", "custom-any");
        }
    }

    @Test
    void aSubjectMapperThatMergesTwoSubjectsIsRefusedBeforeAnyWrite() {
        FakePeer source = new FakePeer("source");
        source.addVersion("orders", ORDERS_V1);
        source.addVersion("orders-copy", ORDERS_V1);
        FakePeer destination = new FakePeer("destination");

        assertThatThrownBy(() -> SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("orders", "orders-copy"))
                        .withSubjectMapper(name -> "merged")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'merged'");
        assertThat(destination.subjects()).isEmpty();
    }

    @Test
    void aLongTargetSubjectGetsAHashedOperationIdInsteadOfAbortingTheMirror() {
        String prefix = "p".repeat(
                SelectiveRegistryFederation.Options.MAX_OPERATION_ID_PREFIX_LENGTH);
        try (SchemaRegistryStore source = new InMemorySchemaRegistryStore();
             SchemaRegistryStore destination = new InMemorySchemaRegistryStore()) {
            source.registerDescriptorSet(new DescriptorRegistrationRequest(
                    "entry-subject", closureWithStraySet(), "entry.proto", "op-long"));

            SyncReport report = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"),
                    StoreFederationPeer.of(destination, "destination"),
                    SelectiveRegistryFederation.Options.forSubjects(Set.of("entry-subject"))
                            .withSubjectMapper(name -> "t".repeat(80))
                            .withOperationIdPrefix(prefix));

            assertThat(report.hasConflicts()).isFalse();
            assertThat(destination.versions("t".repeat(80))).hasSize(1);
        }

        assertThatThrownBy(() -> SelectiveRegistryFederation.Options
                .forSubjects(Set.of("entry-subject"))
                .withOperationIdPrefix(prefix + "p"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("operationIdPrefix");
    }

    @Test
    void aBinaryVersionThatNoLongerValidatesFailsOnlyItsOwnSubject() {
        FakePeer source = new FakePeer("source");
        ByteString garbage = ByteString.copyFromUtf8("not a descriptor set");
        source.addBinaryVersion("broken", new DescriptorRegistrationResult.Artifact(
                "broken.proto",
                DescriptorSetArtifacts.sha256(garbage),
                DescriptorSetArtifacts.sha256(garbage),
                garbage));
        source.addVersion("orders", ORDERS_V1);
        FakePeer destination = new FakePeer("destination");

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("broken", "orders")));

        assertThat(report.hasConflicts()).isTrue();
        assertThat(report.subjects())
                .anySatisfy(subject -> {
                    assertThat(subject.sourceSubject()).isEqualTo("broken");
                    assertThat(subject.conflicts())
                            .anySatisfy(conflict -> assertThat(conflict).contains("decompose"));
                });
        assertThat(destination.subjects()).containsExactly("orders");
    }

    @Test
    void aLeafOnlyChangeReachesTheTextPeerThroughUnchangedMiddleAndRoot() {
        try (SchemaRegistryStore source = new InMemorySchemaRegistryStore()) {
            FakePeer destination = new FakePeer("destination");
            var options = SelectiveRegistryFederation.Options.forSubjects(Set.of("root-subject"));

            source.registerDescriptorSet(new DescriptorRegistrationRequest(
                    "root-subject", transitiveSet(false), "root.proto", "op-v1"));
            SyncReport first = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"), destination, options);
            assertThat(first.hasConflicts()).isFalse();
            assertThat(destination.history("leaf.proto")).hasSize(1);
            assertThat(destination.history("middle.proto")).hasSize(1);

            source.registerDescriptorSet(new DescriptorRegistrationRequest(
                    "root-subject", transitiveSet(true), "root.proto", "op-v2"));
            SyncReport second = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"), destination, options);
            assertThat(second.hasConflicts()).isFalse();
            assertThat(destination.history("leaf.proto")).hasSize(2);
            assertThat(destination.history("middle.proto")).hasSize(2);
            assertThat(destination.history("root-subject")).hasSize(2);

            FederatedVersion rootV2 = destination.history("root-subject").get(1);
            FederatedVersion middle = resolve(destination, rootV2.references().get(0));
            FederatedVersion leaf = resolve(destination, middle.references().get(0));
            assertThat(leaf.schemaText()).contains("extra");

            FederatedVersion rootV1 = destination.history("root-subject").get(0);
            FederatedVersion middleV1 = resolve(destination, rootV1.references().get(0));
            FederatedVersion leafV1 = resolve(destination, middleV1.references().get(0));
            assertThat(leafV1.schemaText()).doesNotContain("extra");

            SyncReport repeat = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source, "source"), destination, options);
            assertThat(repeat.hasConflicts()).isFalse();
            assertThat(repeat.totalVersionsMirrored()).isZero();
            assertThat(destination.history("leaf.proto")).hasSize(2);
            assertThat(destination.history("middle.proto")).hasSize(2);
            assertThat(destination.history("root-subject")).hasSize(2);
        }
    }

    @Test
    void conflictingDuplicateSourceCoordinatesAreRefused() {
        FakePeer source = new FakePeer("source");
        source.addLabelledVersion("orders", "1", ORDERS_V1);
        source.addLabelledVersion("orders", "1", ORDERS_V2);
        FakePeer destination = new FakePeer("destination");

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("orders")));

        assertThat(report.hasConflicts()).isTrue();
        assertThat(report.subjects())
                .anySatisfy(subject -> assertThat(subject.conflicts())
                        .anySatisfy(conflict -> assertThat(conflict).contains("conflicting")));
        assertThat(destination.subjects()).isEmpty();
    }

    @Test
    void aConflictingBinaryCoordinateWritesNoneOfItsDependencies() {
        FakePeer source = new FakePeer("source");
        source.addBinaryVersion("root-subject", artifact("root.proto", transitiveSet(false)));
        source.repeatLabelOfFirstVersion("root-subject", artifact("root.proto", transitiveSet(true)));
        FakePeer destination = new FakePeer("destination");

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("root-subject")));

        assertThat(report.subjects()).singleElement().satisfies(subject -> {
            assertThat(subject.sourceSubject()).isEqualTo("root-subject");
            assertThat(subject.conflicts()).singleElement().asString().contains("conflicting");
        });
        assertThat(destination.subjects()).isEmpty();
    }

    @Test
    void anInvalidLaterBinaryVersionWritesNoneOfTheEarlierDependencies() {
        FakePeer source = new FakePeer("source");
        source.addBinaryVersion("root-subject", artifact("root.proto", transitiveSet(false)));
        source.addBinaryVersion("root-subject",
                artifact("root.proto", ByteString.copyFromUtf8("not a descriptor set")));
        FakePeer destination = new FakePeer("destination");

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("root-subject")));

        assertThat(report.subjects()).singleElement().satisfies(subject -> {
            assertThat(subject.sourceSubject()).isEqualTo("root-subject");
            assertThat(subject.conflicts()).singleElement().asString().contains("decompose");
        });
        assertThat(destination.subjects()).isEmpty();
    }

    @Test
    void aDependencySubjectWithAConflictingHistoryIsReportedOnceAndNotWritten() {
        FakePeer source = new FakePeer("source");
        source.addBinaryVersion("root-subject", artifact("root.proto", transitiveSet(false)));
        source.addLabelledVersion("leaf.proto", "1", ORDERS_V1);
        source.addLabelledVersion("leaf.proto", "1", ORDERS_V2);
        FakePeer destination = new FakePeer("destination");

        SyncReport report = SelectiveRegistryFederation.mirror(
                source, destination,
                SelectiveRegistryFederation.Options.forSubjects(Set.of("root-subject")));

        assertThat(report.subjects())
                .filteredOn(subject -> subject.sourceSubject().equals("leaf.proto"))
                .singleElement()
                .satisfies(subject -> assertThat(subject.conflicts())
                        .singleElement().asString().contains("conflicting"));
        assertThat(report.subjects())
                .filteredOn(subject -> subject.sourceSubject().equals("middle.proto"))
                .singleElement()
                .satisfies(subject -> assertThat(subject.conflicts())
                        .singleElement().asString().contains("leaf.proto' is unavailable"));
        assertThat(destination.subjects()).isEmpty();
    }

    @Test
    void aSubjectThatCannotBeWrittenLeavesTheOthersAlone() {
        for (boolean ruleFails : List.of(true, false)) {
            FakePeer source = new FakePeer("source");
            FakePeer destination = new FakePeer("destination");
            for (String subject : List.of("before", "broken", "after")) {
                source.addVersion(subject, ORDERS_V1);
                source.addVersion(subject, ORDERS_V2);
                destination.addVersion(subject, ORDERS_V1);
            }
            destination.unreadableRule = ruleFails ? "broken" : null;
            destination.unwritableSubject = ruleFails ? null : "broken";

            SyncReport report = SelectiveRegistryFederation.mirrorSelected(
                    source, destination, List.of("before", "broken", "after"));

            assertThat(report.hasConflicts()).as("the run has failed").isTrue();
            assertThat(report.subjects()).satisfiesExactlyInAnyOrder(
                    before -> assertThat(before.conflicts()).isEmpty(),
                    broken -> assertThat(broken.conflicts()).singleElement().asString()
                            .isEqualTo("v2: failed to write to target 'broken' in destination: "
                                    + (ruleFails ? "no rule for broken: HTTP 503"
                                    : "transport down for broken: connection lost: ClosedChannelException")),
                    after -> assertThat(after.conflicts()).isEmpty());
            assertThat(destination.history("before")).hasSize(2);
            assertThat(destination.history("broken")).hasSize(1);
            assertThat(destination.history("after")).hasSize(2);
        }
    }

    private static DescriptorRegistrationResult.Artifact artifact(String entryFile, ByteString bytes) {
        String digest = DescriptorSetArtifacts.sha256(bytes);
        return new DescriptorRegistrationResult.Artifact(entryFile, digest, digest, bytes);
    }

    private static FederatedVersion resolve(FakePeer peer, FederatedReference ref) {
        return peer.history(ref.subject()).stream()
                .filter(version -> version.versionLabel().equals(ref.versionLabel()))
                .findFirst()
                .orElseThrow();
    }

    /** {@code root.proto -> middle.proto -> leaf.proto}; the leaf optionally gains a field. */
    private static ByteString transitiveSet(boolean leafHasExtraField) {
        DescriptorProto.Builder leaf = DescriptorProto.newBuilder()
                .setName("Leaf")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("a").setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING));
        if (leafHasExtraField) {
            leaf.addField(FieldDescriptorProto.newBuilder()
                    .setName("extra").setNumber(2)
                    .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                    .setType(FieldDescriptorProto.Type.TYPE_STRING));
        }
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("leaf.proto").setPackage("chain").setSyntax("proto3")
                        .addMessageType(leaf))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("middle.proto").setPackage("chain").setSyntax("proto3")
                        .addDependency("leaf.proto")
                        .addMessageType(DescriptorProto.newBuilder()
                                .setName("Middle")
                                .addField(FieldDescriptorProto.newBuilder()
                                        .setName("leaf").setNumber(1)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                        .setTypeName(".chain.Leaf"))))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("root.proto").setPackage("chain").setSyntax("proto3")
                        .addDependency("middle.proto")
                        .addMessageType(DescriptorProto.newBuilder()
                                .setName("Root")
                                .addField(FieldDescriptorProto.newBuilder()
                                        .setName("middle").setNumber(1)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                        .setTypeName(".chain.Middle"))))
                .build()
                .toByteString();
    }

    /** {@code entry.proto} imports {@code dep.proto}; {@code stray.proto} is never imported. */
    private static ByteString closureWithStraySet() {
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("stray.proto")
                        .setPackage("stray")
                        .setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("Stray")))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("dep.proto")
                        .setPackage("dep")
                        .setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("Dep")))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("entry.proto")
                        .setPackage("entry")
                        .setSyntax("proto3")
                        .addDependency("dep.proto")
                        .addMessageType(DescriptorProto.newBuilder()
                                .setName("Entry")
                                .addField(FieldDescriptorProto.newBuilder()
                                        .setName("dep")
                                        .setNumber(1)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                        .setTypeName(".dep.Dep"))))
                .build()
                .toByteString();
    }

    private static final class FakePeer implements FederationPeer {

        private final String target;
        private final Map<String, List<FederatedVersion>> histories = new LinkedHashMap<>();
        private boolean failHistory;
        private String conflictSubject;
        private String unreadableRule;
        private String unwritableSubject;

        private FakePeer(String target) {
            this.target = target;
        }

        private void addSubject(String subject) {
            histories.putIfAbsent(subject, new ArrayList<>());
        }

        private void addBinaryVersion(
                String subject, DescriptorRegistrationResult.Artifact artifact) {
            List<FederatedVersion> versions =
                    histories.computeIfAbsent(subject, key -> new ArrayList<>());
            versions.add(new FederatedVersion(
                    subject, Integer.toString(versions.size() + 1), "", List.of(), artifact));
        }

        private void repeatLabelOfFirstVersion(
                String subject, DescriptorRegistrationResult.Artifact artifact) {
            List<FederatedVersion> versions = histories.get(subject);
            versions.add(new FederatedVersion(
                    subject, versions.getFirst().versionLabel(), "", List.of(), artifact));
        }

        private void addLabelledVersion(String subject, String label, String schemaText) {
            histories.computeIfAbsent(subject, key -> new ArrayList<>())
                    .add(new FederatedVersion(subject, label, schemaText, List.of(), null));
        }

        private void addVersion(String subject, String schemaText) {
            List<FederatedVersion> versions =
                    histories.computeIfAbsent(subject, key -> new ArrayList<>());
            versions.add(new FederatedVersion(
                    subject,
                    Integer.toString(versions.size() + 1),
                    schemaText,
                    List.of(),
                    null));
        }

        @Override
        public String target() {
            return target;
        }

        @Override
        public List<String> subjects() {
            return List.copyOf(histories.keySet());
        }

        @Override
        public List<FederatedVersion> history(String subject) {
            if (failHistory) {
                throw new RegistryStoreException("transport down for " + subject);
            }
            return List.copyOf(histories.getOrDefault(subject, List.of()));
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            if (subject.equals(unreadableRule)) {
                throw new RegistryStoreException(
                        "no rule for " + subject + ": HTTP 503", new IOException("HTTP 503"));
            }
            return Optional.empty();
        }

        @Override
        public RegisteredVersion registerTextVersion(
                String subject, String schemaText, List<FederatedReference> references) {
            if (subject.equals(unwritableSubject)) {
                throw new RegistryStoreException("transport down for " + subject,
                        new IOException("connection lost", new ClosedChannelException()));
            }
            if (subject.equals(conflictSubject)) {
                throw new ConcurrentRegistrationConflictException(
                        "compare-and-swap lost for " + subject, new IllegalStateException("head moved"));
            }
            List<FederatedVersion> versions =
                    histories.computeIfAbsent(subject, key -> new ArrayList<>());
            versions.add(new FederatedVersion(
                    subject,
                    Integer.toString(versions.size() + 1),
                    schemaText,
                    references,
                    null));
            return new RegisteredVersion(Integer.toString(versions.size()), true);
        }
    }
}
