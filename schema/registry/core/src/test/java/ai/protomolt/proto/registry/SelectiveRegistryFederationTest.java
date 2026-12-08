package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.FederationPeer.RegisteredVersion;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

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
    private static final class FakePeer implements FederationPeer {

        private final String target;
        private final Map<String, List<FederatedVersion>> histories = new LinkedHashMap<>();
        private boolean failHistory;
        private String conflictSubject;

        private FakePeer(String target) {
            this.target = target;
        }

        private void addSubject(String subject) {
            histories.putIfAbsent(subject, new ArrayList<>());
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
        public RegisteredVersion registerTextVersion(
                String subject, String schemaText, List<FederatedReference> references) {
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
