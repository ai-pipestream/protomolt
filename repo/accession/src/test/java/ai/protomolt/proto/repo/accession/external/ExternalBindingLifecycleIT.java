package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SECRET_TOKEN_V1;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SECRET_TOKEN_V2;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.sourceAddress;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.serviceProfile;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertGrpcCode;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Binding saves, revision replay, rotation, and retirement.
 *
 * <p>Shares {@link ExternalPublicationFixture} with the other external publication suites.
 */
class ExternalBindingLifecycleIT {

    @Test
    void aBindingSaveReplaysItsCommittedEndpointAfterTheServiceProfileMoves(@TempDir Path tempDir) throws Exception {
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, new ExternalPublicationFixture.SimulatedManagedSearchProvider())) {
            ExternalSystemBinding original = h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest", "corpus-main", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY, "save-original");
            h.profileRepo.save(serviceProfile(
                    "search-profile-v1", "ingest", "decommissioned-host.internal", 9999,
                    Transport.TRANSPORT_TLS, "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"));
            ExternalSystemBinding recovered = h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest", "corpus-main", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY, "save-original");
            assertThat(recovered).isEqualTo(original);
            assertThat(h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search")).contains(original);
        }
    }

    @Test
    void aBindingSaveReplaysItsCommittedRevisionAfterRetirement(@TempDir Path tempDir) throws Exception {
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, new ExternalPublicationFixture.SimulatedManagedSearchProvider())) {
            ExternalSystemBinding original = h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest", "corpus-main", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY, "save-original");
            ExternalSystemBinding retired = h.bindingStore.retireBinding(
                    "tenant-alpha", "rust-search", "retired by writer", "retire-original");
            ExternalSystemBinding recovered = h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest", "corpus-main", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY, "save-original");
            assertGrpcCode(() -> h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest", "corpus-main", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY, "retire-original"),
                    Status.Code.ALREADY_EXISTS);
            assertThat(recovered).isEqualTo(original);
            assertThat(h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search")).contains(retired);
        }
    }

    @Test
    void aSaveBindingRetriedUnderTheSameOperationIdReplaysTheFirstRevision(
            @TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            ExternalSystemBinding saved = h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-main",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-replay");
            assertThat(saved.getBindingRevision()).isEqualTo(1L);

            // The same call again, as after a lost reply: the same operation ID and the
            // same spec must return revision 1 (and re-write its mirror), not compute a
            // revision 2 whose different document the repository refuses for that operation.
            ExternalSystemBinding replayed = h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-main",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-replay");
            assertThat(replayed).isEqualTo(saved);
            assertThat(h.bindingStore.mirrorRevision("tenant-alpha", "rust-search", 1L))
                    .isEqualTo(saved);

            // The same operation ID carrying a different spec is a different request.
            assertThatThrownBy(() -> h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-other",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-replay"))
                    .isInstanceOf(StatusRuntimeException.class);
        }
    }

    @Test
    void aReplayedOperationIdIsCheckedAgainstWhatThatOperationCommitted(
            @TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            String mirrorA = ExternalPublicationCoordinates.configRevisionDocumentName(
                    "tenant-alpha", "rust-search", 1L);
            String mirrorB = ExternalPublicationCoordinates.configRevisionDocumentName(
                    "tenant-alpha", "rust-search", 2L);
            // Hold the registry branch lock so the first save commits its binding but cannot mirror it.
            Path gitDir = tempDir.resolve("git-config-lane/.git");
            String head = Files.readString(gitDir.resolve("HEAD")).strip();
            assertThat(head).startsWith("ref: refs/heads/");
            Path lock = Files.createFile(gitDir.resolve(head.substring("ref: ".length()) + ".lock"));
            try {
                assertGrpcCode(() -> h.saveActiveBinding(
                        "tenant-alpha", "rust-search", "search-profile-v1", "ingest",
                        "corpus-main", "ns-alpha",
                        ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                        "op-bind-x"), Status.Code.UNAVAILABLE);
            } finally {
                Files.delete(lock);
            }
            ExternalSystemBinding revA = h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search")
                    .orElseThrow();
            assertThat(revA.getBindingRevision()).isEqualTo(1L);
            assertThat(h.gitRegistry.config(mirrorA)).isEmpty();

            ExternalSystemBinding revB = h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest",
                    "corpus-other", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-y");
            assertThat(revB.getBindingRevision()).isEqualTo(2L);
            String secondEnvelope = h.gitRegistry.config(mirrorB).orElseThrow();

            // B under X: X belongs to A, so this is a different intent for that operation.
            assertThatThrownBy(() -> h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest",
                    "corpus-other", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-x"))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, ex ->
                            assertThat(ex.getStatus().getCode())
                                    .isEqualTo(Status.Code.ALREADY_EXISTS));

            assertThat(h.gitRegistry.config(mirrorA)).isEmpty();
            ExternalSystemBinding replayedA = h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest",
                    "corpus-main", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-x");
            assertThat(replayedA).isEqualTo(revA);

            assertThat(h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search")).contains(revB);
            assertThat(h.gitRegistry.config(mirrorA))
                    .contains(ExternalBindingConfigLane.toConfigEnvelopeJson(revA));
            assertThat(h.gitRegistry.config(mirrorB)).contains(secondEnvelope);
        }
    }

    @Test
    void anOlderBindingRevisionIsNotSentForAnObjectANewerRevisionHoldsAtTheSamePlace(
            @TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-main",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-1");
            // Revision 2 of the binding changes nothing about where objects go.
            h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-main",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-2");
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-newer-binding");
            h.saveSourceDocument("save-nb-1", sourceAddr, 0L, "One", "alice");
            assertThat(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-nb-v2", sourceAddr, 1L, "rust-search", 2L, "ext-nb", null, null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            int callsBefore = provider.executeCalls.get();

            ExternalPublicationOperationRecord older = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "pub-nb-v1", sourceAddr, 1L, "rust-search", 1L, "ext-nb", null, null))
                    .operation();
            assertThat(provider.executeCalls.get()).as("nothing sent through the older revision")
                    .isEqualTo(callsBefore);
            assertThat(older.getOutcome()).isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(older.getFailureCode()).isEqualTo("FENCED_BY_NEWER_BINDING");
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search").orElseThrow().currentLink()
                    .orElseThrow().getBindingRevision()).isEqualTo(2L);
        }
    }

    @Test
    void bindingRotationAndRetirementPreserveHistoricalSnapshotAndExcludeAllSecrets(
            @TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            ExternalSystemBinding v1 = h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-2025",
                    "ns-v1",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-v1");
            assertThat(v1.getBindingRevision()).isEqualTo(1L);
            assertThat(v1.getEndpointSummary().getHost()).isEqualTo("search-v1.internal");
            assertThat(v1.getEndpointSummary().getPort()).isEqualTo(9443);

            NodeAddress docAddr = sourceAddress("tenant-alpha", "doc-rotated");
            h.saveSourceDocument("save-rot-r1", docAddr, 0L, "Rotation v1", "alice");
            h.saveSourceDocument("save-rot-r2", docAddr, 1L, "Rotation v2", "alice");

            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-rot-1", docAddr, 1L, "rust-search", 1L, "ext-rot", null, null));

            // Mirroring proves the caller is a writer with an unchanged save, which must not add a
            // repository revision: binding revision N is read back from repository revision N.
            assertThat(h.bindingStore.mirrorRevision("tenant-alpha", "rust-search", 1L)).isEqualTo(v1);

            // Rotate binding to revision 2 pointing at a new profile, host, port, dataset, and namespace.
            ExternalSystemBinding v2 = h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v2",
                    "ingest-tls",
                    "corpus-2026",
                    "ns-v2",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-v2");
            assertThat(v2.getBindingRevision()).isEqualTo(2L);
            assertThat(v2.getEndpointSummary().getHost()).isEqualTo("search-v2.internal");
            assertThat(v2.getEndpointSummary().getPort()).isEqualTo(9444);

            // Even if search-profile-v1's host is later changed in the profile repo, historical link keeps v1 snapshot!
            h.profileRepo.save(serviceProfile(
                    "search-profile-v1",
                    "ingest",
                    "decommissioned-host.internal",
                    9999,
                    Transport.TRANSPORT_TLS,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"));

            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-rot-2", docAddr, 2L, "rust-search", 2L, "ext-rot", null, null));

            // Retire the binding (creates revision 3 with RETIRED lifecycle).
            ExternalSystemBinding v3Retired = h.bindingStore.retireBinding(
                    "tenant-alpha",
                    "rust-search",
                    "Migrated search traffic to dedicated shard binding",
                    "op-bind-retire");
            assertThat(v3Retired.getBindingRevision()).isEqualTo(3L);
            assertThat(v3Retired.getLifecycle())
                    .isEqualTo(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_RETIRED);

            // Retiring it again is a repeat only with the same reason, and only for a writer.
            assertThat(h.bindingStore.retireBinding("tenant-alpha", "rust-search",
                            "Migrated search traffic to dedicated shard binding", "op-bind-retire-again"))
                    .isEqualTo(v3Retired);
            assertGrpcCode(() -> h.bindingStore.retireBinding("tenant-alpha", "rust-search",
                            "Another reason", "op-bind-retire-other"),
                    Status.Code.ALREADY_EXISTS);
            // A retry under the operation ID of the retirement itself, as after a lost mirror.
            assertThat(h.bindingStore.retireBinding("tenant-alpha", "rust-search",
                            "Migrated search traffic to dedicated shard binding", "op-bind-retire"))
                    .isEqualTo(v3Retired);
            h.useCaller(h.alphaBob);
            assertGrpcCode(() -> h.bindingStore.retireBinding("tenant-alpha", "rust-search",
                            "Migrated search traffic to dedicated shard binding", "op-bind-retire-bob"),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search"))
                    .contains(v3Retired);

            // Retired binding refuses new publications targeting either v2 or v3!
            h.saveSourceDocument("save-rot-r3", docAddr, 2L, "Rotation v3", "alice");
            assertGrpcCode(
                    () -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "op-rot-refused", docAddr, 3L, "rust-search", 2L, "ext-rot", null, null)),
                    Status.Code.FAILED_PRECONDITION);

            // Historical binding revisions and ledger snapshots remain interpretable and secret-free.
            assertThat(h.bindingStore.getBindingRevision("tenant-alpha", "rust-search", 1L))
                    .contains(v1);
            assertThat(h.bindingStore.getBindingRevision("tenant-alpha", "rust-search", 2L))
                    .contains(v2);

            ExternalPublicationCoordinator.ExternalLedgerView view =
                    h.coordinator.getLedgerView(docAddr, "rust-search").orElseThrow();
            assertThat(view.currentLink().orElseThrow().getBindingSnapshot().getDataset())
                    .isEqualTo("corpus-2026");
            assertThat(view.historicalLinks()).hasSize(1);
            ExternalSystemBinding historicalSnapshot =
                    view.historicalLinks().getFirst().getBindingSnapshot();
            assertThat(historicalSnapshot.getBindingRevision()).isEqualTo(1L);
            assertThat(historicalSnapshot.getEndpointSummary().getHost())
                    .isEqualTo("search-v1.internal");
            assertThat(historicalSnapshot.getDataset()).isEqualTo("corpus-2025");
            assertThat(historicalSnapshot.getNamespace()).isEqualTo("ns-v1");

            // Verify config-lane JSON and persisted protobuf payloads contain ZERO secret material!
            // Each committed revision has its own immutable mirror; none is overwritten.
            assertThat(h.gitRegistry.config(ExternalPublicationCoordinates.configDocumentName(
                    "tenant-alpha", "rust-search"))).isEmpty();
            for (long revision = 1L; revision <= 3L; revision++) {
                String configJson = h.gitRegistry.config(
                        ExternalPublicationCoordinates.configRevisionDocumentName(
                                "tenant-alpha", "rust-search", revision)).orElseThrow();
                assertThat(configJson)
                        .contains("\"bindingRevision\":\"" + revision + "\"")
                        .doesNotContain(SECRET_TOKEN_V1)
                        .doesNotContain(SECRET_TOKEN_V2);
            }
            assertThat(h.bindingStore.mirrorRevision("tenant-alpha", "rust-search", 2L)).isEqualTo(v2);
            String v1BytesUtf8 = new String(v1.toByteArray(), StandardCharsets.ISO_8859_1);
            String v2BytesUtf8 = new String(v2.toByteArray(), StandardCharsets.ISO_8859_1);
            assertThat(v1BytesUtf8).doesNotContain(SECRET_TOKEN_V1);
            assertThat(v2BytesUtf8).doesNotContain(SECRET_TOKEN_V2);
            assertThat(provider.lastAuthorizationHeader.get())
                    .isEqualTo("Bearer " + SECRET_TOKEN_V2);
        }
    }
}
