package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.sourceAddress;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertGrpcCode;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Purge preparation, tombstones, retention policy, and deletion targets.
 *
 * <p>Shares {@link ExternalPublicationFixture} with the other external publication suites.
 */
class ExternalPurgeRetentionIT {

    @Test
    void aPurgeIsRefusedWhileTheSourceDocumentStillExists(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-live");
            h.saveSourceDocument("save-live", sourceAddr, 0L, "Live", "alice");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "pub-live", sourceAddr, 1L, "rust-search", 1L, "ext-live", null, null));
            int callsBefore = provider.executeCalls.get();

            // Nobody purged the document: an invented purge ID must not delete its projection.
            assertGrpcCode(
                    () -> h.coordinator.handlePurge(new ExternalPublicationCoordinator.PurgeRequest(
                            "op-fake-purge", sourceAddr, "purge-never-happened", "rust-search", null)),
                    Status.Code.FAILED_PRECONDITION);

            assertThat(provider.executeCalls.get()).as("no delete reached the provider")
                    .isEqualTo(callsBefore);
            ExternalPublicationCoordinator.ExternalLedgerView view =
                    h.coordinator.getLedgerView(sourceAddr, "rust-search").orElseThrow();
            assertThat(view.sourcePurged()).isFalse();
            assertThat(h.coordinator.listActiveExternalLinks("tenant-alpha", "rust-search"))
                    .extracting(ExternalLink::getExternalObjectId)
                    .containsExactly("ext-live");
        }
    }

    @Test
    void anOlderRevisionIsNotPublishedOnceTheSourceIsTombstoned(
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
            NodeAddress doc = sourceAddress("tenant-alpha", "doc-tombstoned-first");
            h.saveSourceDocument("save-tf-1", doc, 0L, "Soon deleted", "alice");
            h.stub.deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setOperationId("del-tf-1")
                    .setAddress(doc)
                    .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                    .build());
            int callsBefore = provider.executeCalls.get();

            // Nothing was ever published, so the ledger holds no fence yet. The source itself
            // says it is deleted, and revision 1 must not be projected now.
            ExternalPublicationCoordinator.OperationResult refused = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "pub-after-tombstone", doc, 1L, "rust-search", 1L, "ext-tf",
                            null, null));
            assertThat(provider.executeCalls.get()).isEqualTo(callsBefore);
            assertThat(refused.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(refused.operation().getFailureCode()).isEqualTo("FENCED_BY_NEWER_STATE");
            assertThat(refused.currentLink()).isEmpty();

            // The refusal created the ledger. It carries the last live revision's rules, so the
            // writer who asked can still read it and a reader of that revision can too.
            ExternalPublicationCoordinator.ExternalLedgerView view =
                    h.coordinator.getLedgerView(doc, "rust-search").orElseThrow();
            assertThat(view.operations()).singleElement().satisfies(op ->
                    assertThat(op.getOperationId()).isEqualTo("pub-after-tombstone"));
        }
    }

    @Test
    void tombstoneDeletionAndRevisionZeroPurgeFenceStaleRetriesAndHonorRetentionPolicies(
            @TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            // Binding 1: RETAIN_HISTORY
            h.saveActiveBinding(
                    "tenant-alpha",
                    "search-retain",
                    "search-profile-v1",
                    "ingest",
                    "corpus-retain",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-retain");

            NodeAddress docRetain = sourceAddress("tenant-alpha", "doc-tombstone-retain");
            h.saveSourceDocument("save-tr-1", docRetain, 0L, "To Delete And Retain", "alice");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-tr-pub-1", docRetain, 1L, "search-retain", 1L, "ext-tr-1", null, null));

            // Tombstone source document at revision 2.
            h.stub.deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setAddress(docRetain)
                    .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                    .setOperationId("del-doc-retain-r2")
                    .setReason("Operator deleted document")
                    .build());

            ExternalPublicationCoordinator.OperationResult deleted = h.coordinator.deleteForTombstone(
                    new ExternalPublicationCoordinator.DeleteRequest(
                            "op-tr-del-2", docRetain, 2L, "search-retain", 0L, null));
            assertThat(deleted.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
            assertThat(deleted.currentLink()).isEmpty();

            // Delayed retry of pre-delete r1 publication MUST be fenced and MUST NOT restore ACTIVE!
            int execBeforeDelayed = provider.executeCalls.get();
            ExternalPublicationCoordinator.OperationResult delayedPreDelete = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-tr-delayed-r1", docRetain, 1L, "search-retain", 1L, "ext-tr-1", null, null));
            assertThat(provider.executeCalls.get()).isEqualTo(execBeforeDelayed);
            assertThat(delayedPreDelete.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(delayedPreDelete.operation().getFailureCode()).isEqualTo("FENCED_BY_NEWER_STATE");
            assertThat(delayedPreDelete.currentLink()).isEmpty();

            // Now execute revision-zero PurgeDocument as administrator, then handlePurge under RETAIN_HISTORY.
            h.coordinator.preparePurge(new ExternalPublicationCoordinator.PreparePurgeRequest(
                    docRetain, "purge-retain-001", "search-retain"));
            h.stub.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setPurgeId("purge-retain-001")
                    .setAddress(docRetain)
                    .setReason("Compliance retention purge of source")
                    .build());
            assertThat(h.catalog.current(docRetain)).isEmpty();

            ExternalPublicationCoordinator.OperationResult purgeRetained = h.coordinator.handlePurge(
                    new ExternalPublicationCoordinator.PurgeRequest(
                            "op-tr-purge", docRetain, "purge-retain-001", "search-retain", null));
            assertThat(purgeRetained.ledgerPurged()).isFalse();
            assertThat(purgeRetained.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
            assertThat(purgeRetained.operation().getIntent().getSourceRevision()).isZero();
            assertThat(purgeRetained.operation().getIntent().getPurgeId()).isEqualTo("purge-retain-001");

            ExternalPublicationCoordinator.ExternalLedgerView retainedView =
                    h.coordinator.getLedgerView(docRetain, "search-retain").orElseThrow();
            assertThat(retainedView.sourcePurged()).isTrue();
            assertThat(retainedView.lastPurgeId()).contains("purge-retain-001");
            assertThat(retainedView.historicalLinks()).hasSize(1);
            assertThat(retainedView.historicalLinks().getFirst().getProjectionLifecycle())
                    .isEqualTo(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED);

            // Even after source purge, retained ledger enforces Alice's DocumentSecurity ACL (Bob is denied!).
            h.useCaller(h.alphaBob);
            assertGrpcCode(
                    () -> h.coordinator.getLedgerView(docRetain, "search-retain"),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);

            // Binding 2: PURGE_WITH_SOURCE purges the ledger document itself after external deletion settles!
            h.saveActiveBinding(
                    "tenant-alpha",
                    "search-ephemeral",
                    "search-profile-v1",
                    "ingest",
                    "corpus-ephemeral",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_PURGE_WITH_SOURCE,
                    "op-bind-ephemeral");

            NodeAddress docPurgeAll = sourceAddress("tenant-alpha", "doc-purge-all");
            h.saveSourceDocument("save-pa-1", docPurgeAll, 0L, "Purge Everything", "alice");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-pa-pub-1", docPurgeAll, 1L, "search-ephemeral", 1L, "ext-pa-1", null, null));

            h.coordinator.preparePurge(new ExternalPublicationCoordinator.PreparePurgeRequest(
                    docPurgeAll, "purge-all-002", "search-ephemeral"));
            h.stub.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setPurgeId("purge-all-002")
                    .setAddress(docPurgeAll)
                    .setReason("Full erasure")
                    .build());

            ExternalPublicationCoordinator.OperationResult purgedWithSource = h.coordinator.handlePurge(
                    new ExternalPublicationCoordinator.PurgeRequest(
                            "op-pa-purge", docPurgeAll, "purge-all-002", "search-ephemeral", null));
            assertThat(purgedWithSource.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
            assertThat(purgedWithSource.ledgerPurged()).isTrue();

            NodeAddress ephemeralLedgerAddr = ExternalPublicationCoordinates.ledgerAddress(
                    "tenant-alpha", "search-ephemeral", docPurgeAll);
            assertThat(h.catalog.current(ephemeralLedgerAddr)).isEmpty();
            assertThat(h.coordinator.getLedgerView(docPurgeAll, "search-ephemeral")).isEmpty();
        }
    }

    @Test
    void aBindingRevisionCannotChangeTheRetentionPolicyItsLedgersWereWrittenUnder(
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
                    "op-bind-keep");

            assertThatThrownBy(() -> h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-main",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_PURGE_WITH_SOURCE,
                    "op-bind-purge"))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, refused -> {
                        assertThat(refused.getStatus().getCode())
                                .isEqualTo(Status.Code.FAILED_PRECONDITION);
                        assertThat(refused.getStatus().getDescription())
                                .contains("cannot change retention policy");
                    });
            assertThat(h.bindingStore.mirrorRevision("tenant-alpha", "rust-search", 1L)
                    .getRetentionPolicy())
                    .isEqualTo(ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY);
        }
    }

    @Test
    void aRejectedRetryAfterALostReplyKeepsTheObjectADeletionTarget(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-rejected-retry");
            h.saveSourceDocument("save-rr-1", sourceAddr, 0L, "Lost then rejected", "alice");
            ExternalPublicationCoordinator.PublishRequest request = new ExternalPublicationCoordinator.PublishRequest(
                    "pub-rr-1", sourceAddr, 1L, "rust-search", 1L, "ext-rr", null, null);

            // The first send commits at a provider that does not deduplicate, and its reply is lost.
            provider.nextExecuteBehavior = ctx -> new ExternalProviderGateway.ProviderCallResult.Unresolved(
                    "DEADLINE_EXCEEDED", "Transport deadline expired");
            assertThat(h.coordinator.publish(request).operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            // The retry is rejected, with verified evidence.
            provider.nextExecuteBehavior = ctx -> {
                provider.recordRejectedSilently(ctx, "QUOTA_EXCEEDED");
                return new ExternalProviderGateway.ProviderCallResult.Receipt(
                        provider.recordedByOperation.get(ctx.operationId()));
            };
            ExternalPublicationOperationRecord rejected = h.coordinator.publish(request).operation();
            assertThat(rejected.getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(rejected.getProviderMayHoldObject())
                    .as("the first send may have committed").isTrue();

            // A rejection with nothing unresolved before it leaves nothing behind.
            NodeAddress cleanAddr = sourceAddress("tenant-alpha", "doc-rejected-once");
            h.saveSourceDocument("save-ro-1", cleanAddr, 0L, "Rejected once", "alice");
            provider.nextExecuteBehavior = ctx -> {
                provider.recordRejectedSilently(ctx, "QUOTA_EXCEEDED");
                return new ExternalProviderGateway.ProviderCallResult.Receipt(
                        provider.recordedByOperation.get(ctx.operationId()));
            };
            assertThat(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-ro-1", cleanAddr, 1L, "rust-search", 1L, "ext-ro-1", null, null))
                    .operation().getProviderMayHoldObject()).isFalse();
        }
    }
}
