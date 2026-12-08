package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_MANIFEST;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.sourceAddress;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertGrpcCode;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertRefusedAsUnprepared;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparation;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import io.grpc.Status;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Access revocation across publication, purge preparation, and deletion.
 *
 * <p>Shares {@link ExternalPublicationFixture} with the other external publication suites.
 */
class ExternalAccessRevocationIT {

    @Test
    void publishingAnOlderRevisionDoesNotRestoreAccessTheCurrentRevisionRevoked(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-revoked");
            // Revision 1 lets Bob in; revision 2 revokes him.
            h.saveSourceDocument("save-r1", sourceAddr, 0L, "Shared", "alice", "bob");
            h.saveSourceDocument("save-r2", sourceAddr, 1L, "Alice only", "alice");

            ExternalPublicationCoordinator.OperationResult historical = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "pub-historical",
                            sourceAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-revoked",
                            null,
                            null));
            assertThat(historical.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);

            // The ledger follows the source's access as it is now, not as it was at revision 1.
            h.useCaller(h.alphaBob);
            assertGrpcCode(
                    () -> h.coordinator.getLedgerView(sourceAddr, "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search")).isPresent();

            // After the source is purged the retained ledger answers for itself. It must
            // still refuse Bob: the access it kept is the revoked one, not revision 1's.
            h.coordinator.preparePurge(new ExternalPublicationCoordinator.PreparePurgeRequest(
                    sourceAddr, "purge-revoked-001", "rust-search"));
            h.stub.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setPurgeId("purge-revoked-001")
                    .setAddress(sourceAddr)
                    .setReason("Purge after revocation")
                    .build());
            h.coordinator.handlePurge(new ExternalPublicationCoordinator.PurgeRequest(
                    "op-purge-revoked", sourceAddr, "purge-revoked-001", "rust-search", null));
            h.useCaller(h.alphaBob);
            assertGrpcCode(
                    () -> h.coordinator.getLedgerView(sourceAddr, "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search")).isPresent();
        }
    }

    @Test
    void aRevocationBeforeTheSourceWasDeletedStillHoldsForItsPublications(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-revoked-then-deleted");
            // Revision 1 lets Bob in and is published; revision 2 revokes him; revision 3 deletes.
            h.saveSourceDocument("save-rd-1", sourceAddr, 0L, "Shared", "alice", "bob");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "pub-rd-1", sourceAddr, 1L, "rust-search", 1L, "ext-rd", null, null));
            h.saveSourceDocument("save-rd-2", sourceAddr, 1L, "Alice only", "alice");
            h.stub.deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setOperationId("del-rd-3")
                    .setAddress(sourceAddr)
                    .setExpected(ExpectedRevision.newBuilder().setRevision(2L))
                    .build());

            // Before any tombstone deletion updates the ledger, Bob is judged by revision 2.
            h.useCaller(h.alphaBob);
            assertGrpcCode(() -> h.coordinator.getLedgerView(sourceAddr, "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(() -> h.coordinator.reconcileOperation(sourceAddr, "rust-search", "pub-rd-1", true),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search")).isPresent();
        }
    }

    @Test
    void aPurgeKeepsTheAccessTheSourceHadWhenItWasPreparedNotWhenItWasLastPublished(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-revoked-later");
            // Revision 1 lets Bob in and is published; revision 2 revokes him and is not.
            h.saveSourceDocument("save-rl-1", sourceAddr, 0L, "Shared", "alice", "bob");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "pub-rl-1", sourceAddr, 1L, "rust-search", 1L, "ext-rl", null, null));
            h.saveSourceDocument("save-rl-2", sourceAddr, 1L, "Alice only", "alice");

            // Keys the caller supplies are stored on the ledger, so they cannot read as credentials.
            assertGrpcCode(() -> h.coordinator.preparePurge(
                            new ExternalPublicationCoordinator.PreparePurgeRequest(
                                    sourceAddr, "Bearer abcdefghijklmnopqrstuvwxyz0123456789", "rust-search")),
                    Status.Code.INVALID_ARGUMENT);
            assertGrpcCode(() -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "Bearer abcdefghijklmnopqrstuvwxyz0123456789", sourceAddr, 2L, "rust-search", 1L,
                            "ext-rl", null, null)),
                    Status.Code.INVALID_ARGUMENT);

            // Prepared while the source exists, so the ledger takes revision 2's rules.
            ExternalPurgePreparation prepared = h.coordinator.preparePurge(
                    new ExternalPublicationCoordinator.PreparePurgeRequest(
                            sourceAddr, "purge-rl-001", "rust-search"));
            assertThat(prepared.getRulesFromSourceRevision()).isEqualTo(2L);
            // While it is prepared, another purge ID cannot take its place; the same ID can prepare again.
            assertGrpcCode(() -> h.coordinator.preparePurge(
                            new ExternalPublicationCoordinator.PreparePurgeRequest(
                                    sourceAddr, "purge-rl-002", "rust-search")),
                    Status.Code.FAILED_PRECONDITION);
            assertThat(h.coordinator.preparePurge(new ExternalPublicationCoordinator.PreparePurgeRequest(
                            sourceAddr, "purge-rl-001", "rust-search")).getPurgeId())
                    .isEqualTo("purge-rl-001");
            h.stub.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setPurgeId("purge-rl-001")
                    .setAddress(sourceAddr)
                    .setReason("Purge after a revocation that was never published")
                    .build());
            // A purge ID nobody prepared is not handled, whatever PurgeDocument did.
            int callsBefore = provider.executeCalls.get();
            assertRefusedAsUnprepared(() -> h.coordinator.handlePurge(
                    new ExternalPublicationCoordinator.PurgeRequest(
                            "op-purge-other", sourceAddr, "purge-rl-other", "rust-search", null)));
            assertThat(provider.executeCalls.get()).isEqualTo(callsBefore);

            // Once the source is gone there is nothing left to copy the rules from.
            assertGrpcCode(() -> h.coordinator.preparePurge(
                    new ExternalPublicationCoordinator.PreparePurgeRequest(
                            sourceAddr, "purge-rl-late", "rust-search")),
                    Status.Code.FAILED_PRECONDITION);

            assertThat(h.coordinator.handlePurge(new ExternalPublicationCoordinator.PurgeRequest(
                            "op-purge-rl", sourceAddr, "purge-rl-001", "rust-search", null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);

            // The kept ledger answers to revision 2's rules: Bob was revoked there.
            h.useCaller(h.alphaBob);
            assertGrpcCode(
                    () -> h.coordinator.getLedgerView(sourceAddr, "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search").orElseThrow().sourcePurged())
                    .isTrue();
        }
    }

    @Test
    void aPublicationThatSettlesAfterThePurgeWasPreparedKeepsThePreparedAccess(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-prepared-mid-flight");
            h.saveSourceDocument("save-pm-1", sourceAddr, 0L, "Shared", "alice", "bob");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "pub-pm-0", sourceAddr, 1L, "rust-search", 1L, "ext-pm", null, null));

            // A second publication of revision 1 captures its rules (Alice and Bob). While it is
            // with the provider, revision 2 revokes Bob and the purge is prepared with those rules.
            provider.nextExecuteBehavior = ctx -> {
                h.saveSourceDocument("save-pm-2", sourceAddr, 1L, "Alice only", "alice");
                h.coordinator.preparePurge(new ExternalPublicationCoordinator.PreparePurgeRequest(
                        sourceAddr, "purge-pm-001", "rust-search"));
                provider.recordPublishedSilently(ctx, 1L, 102L, 16L, SHA_MANIFEST);
                return new ExternalProviderGateway.ProviderCallResult.Receipt(
                        provider.recordedByOperation.get(ctx.operationId()));
            };
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "pub-pm-1", sourceAddr, 1L, "rust-search", 1L, "ext-pm-1", null, null));

            h.stub.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setPurgeId("purge-pm-001")
                    .setAddress(sourceAddr)
                    .setReason("Purge with a publication that settled after preparation")
                    .build());
            h.coordinator.handlePurge(new ExternalPublicationCoordinator.PurgeRequest(
                    "op-purge-pm", sourceAddr, "purge-pm-001", "rust-search", null));

            // The publication's settlement did not put Bob's grant back on the ledger.
            h.useCaller(h.alphaBob);
            assertGrpcCode(
                    () -> h.coordinator.getLedgerView(sourceAddr, "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search")).isPresent();
        }
    }

    @Test
    void aWriterDemotedToReaderCannotDeleteThePublicationsOfTheDeletedSource(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-demoted-writer");
            // Bob writes revision 1, which is published; revision 2 leaves him only READ;
            // revision 3 deletes the source.
            h.saveSourceDocument("save-dw-1", sourceAddr, 0L, "Bob writes", "alice", "bob");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "pub-dw-1", sourceAddr, 1L, "rust-search", 1L, "ext-dw", null, null));
            h.saveSourceDocument("save-dw-2", sourceAddr, 1L, "Bob reads", List.of("alice"), List.of("bob"));
            h.stub.deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setOperationId("del-dw-3")
                    .setAddress(sourceAddr)
                    .setExpected(ExpectedRevision.newBuilder().setRevision(2L))
                    .build());
            int callsBefore = provider.executeCalls.get();

            h.useCaller(h.alphaBob);
            assertGrpcCode(() -> h.coordinator.deleteForTombstone(new ExternalPublicationCoordinator.DeleteRequest(
                            "del-ext-bob", sourceAddr, 3L, "rust-search", 0L, null)),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(provider.executeCalls.get()).as("nothing sent for Bob").isEqualTo(callsBefore);

            assertThat(h.coordinator.deleteForTombstone(new ExternalPublicationCoordinator.DeleteRequest(
                            "del-ext-alice", sourceAddr, 3L, "rust-search", 0L, null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
        }
    }
}
