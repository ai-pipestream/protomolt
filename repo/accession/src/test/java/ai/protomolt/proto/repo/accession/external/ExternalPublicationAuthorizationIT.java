package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_MANIFEST;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.sourceAddress;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertGrpcCode;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Caller authorization, cross-account isolation, and receipt authenticity.
 *
 * <p>Shares {@link ExternalPublicationFixture} with the other external publication suites.
 */
class ExternalPublicationAuthorizationIT {

    @Test
    void readingASourceIsNotEnoughToPublishItOrPrepareItsPurge(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-read-only-bob");
            h.saveSourceDocument("save-ro-1", sourceAddr, 0L, "Bob reads",
                    List.of("alice"), List.of("bob"));

            h.useCaller(h.alphaBob);
            assertThat(h.coordinator.inspectSourceRevision(sourceAddr, 1L).sourceRevision())
                    .as("Bob can read the source").isEqualTo(1L);
            assertGrpcCode(() -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-ro-bob", sourceAddr, 1L, "rust-search", 1L, "ext-ro", null, null)),
                    Status.Code.PERMISSION_DENIED);
            assertThat(provider.executeCalls.get()).as("nothing sent for Bob").isZero();
            h.useCaller(h.alphaAlice);
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search"))
                    .as("Bob's refused call left no ledger").isEmpty();

            assertThat(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-ro-alice", sourceAddr, 1L, "rust-search", 1L, "ext-ro", null, null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            // A reader may replay a settled operation, but cannot refresh serving observation or
            // reconcile a pending operation against outbound provider credentials.
            provider.nextExecuteBehavior = ctx ->
                    new ExternalProviderGateway.ProviderCallResult.Unresolved(
                            "DEADLINE_EXCEEDED", "lost reply");
            assertThat(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-ro-pending", sourceAddr, 1L, "rust-search", 1L, "ext-ro-pending",
                            null, null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            int statusCallsBeforeBob = provider.statusCalls.get();
            h.useCaller(h.alphaBob);
            assertThat(h.coordinator.reconcileOperation(
                            sourceAddr, "rust-search", "pub-ro-alice", false).replayed())
                    .isTrue();
            assertGrpcCode(() -> h.coordinator.reconcileOperation(
                            sourceAddr, "rust-search", "pub-ro-alice", true),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(() -> h.coordinator.reconcileOperation(
                            sourceAddr, "rust-search", "pub-ro-pending", false),
                    Status.Code.PERMISSION_DENIED);
            assertThat(provider.statusCalls.get())
                    .as("reader refused before any outbound status query")
                    .isEqualTo(statusCallsBeforeBob);
            assertGrpcCode(() -> h.coordinator.preparePurge(
                            new ExternalPublicationCoordinator.PreparePurgeRequest(
                                    sourceAddr, "purge-ro-bob", "rust-search")),
                    Status.Code.PERMISSION_DENIED);

            // A tombstone has no rules of its own; Bob is still judged by the last live revision.
            // This source was never published, so no ledger exists to refuse him on its own.
            h.useCaller(h.alphaAlice);
            NodeAddress deletedAddr = sourceAddress("tenant-alpha", "doc-read-only-deleted");
            h.saveSourceDocument("save-rod-1", deletedAddr, 0L, "Bob reads, then deleted",
                    List.of("alice"), List.of("bob"));
            h.stub.deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setOperationId("del-rod-1")
                    .setAddress(deletedAddr)
                    .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                    .build());
            h.useCaller(h.alphaBob);
            int callsBefore = provider.executeCalls.get();
            assertGrpcCode(() -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-rod-bob", deletedAddr, 1L, "rust-search", 1L, "ext-rod", null, null)),
                    Status.Code.PERMISSION_DENIED);
            h.useCaller(h.alphaAlice);
            assertThat(provider.executeCalls.get()).isEqualTo(callsBefore);
            assertThat(h.coordinator.getLedgerView(deletedAddr, "rust-search"))
                    .as("no ledger, so no fenced operation, for Bob's refused call").isEmpty();

            // A non-admin writer settles PURGE_WITH_SOURCE external deletion without failing on
            // PurgeDocument; a purge administrator replay completes the repository ledger purge.
            h.saveActiveBinding(
                    "tenant-alpha",
                    "purge-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-purge",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_PURGE_WITH_SOURCE,
                    "op-bind-purge-writer");
            NodeAddress purgeDoc = sourceAddress("tenant-alpha", "doc-writer-purge-handoff");
            h.saveSourceDocument("save-wph-1", purgeDoc, 0L, "Writer publishes, admin purges",
                    "alice", "bob");
            h.useCaller(h.alphaBob);
            assertThat(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-wph-1", purgeDoc, 1L, "purge-search", 1L, "ext-wph", null, null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            h.coordinator.preparePurge(new ExternalPublicationCoordinator.PreparePurgeRequest(
                    purgeDoc, "purge-wph-001", "purge-search"));
            h.useCaller(h.alphaAlice);
            h.stub.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setPurgeId("purge-wph-001")
                    .setAddress(purgeDoc)
                    .setReason("Purge source before non-admin writer settles external deletion")
                    .build());
            h.useCaller(h.alphaBob);
            ExternalPublicationCoordinator.OperationResult bobPurge = h.coordinator.handlePurge(
                    new ExternalPublicationCoordinator.PurgeRequest(
                            null, purgeDoc, "purge-wph-001", "purge-search", null));
            assertThat(bobPurge.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
            assertThat(bobPurge.ledgerPurged()).isFalse();
            h.useCaller(h.alphaAlice);
            ExternalPublicationCoordinator.OperationResult aliceFinish = h.coordinator.handlePurge(
                    new ExternalPublicationCoordinator.PurgeRequest(
                            null, purgeDoc, "purge-wph-001", "purge-search", null));
            assertThat(aliceFinish.replayed()).isTrue();
            assertThat(aliceFinish.ledgerPurged()).isTrue();
            assertThat(h.coordinator.getLedgerView(purgeDoc, "purge-search")).isEmpty();
        }
    }

    @Test
    void crossAccountAndUnauthorizedDocumentAclCallersAreRefused(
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

            NodeAddress aliceOnlyDoc = sourceAddress("tenant-alpha", "doc-alice-secret");
            NodeAddress sharedDoc = sourceAddress("tenant-alpha", "doc-shared");
            h.saveSourceDocument("save-alice-only", aliceOnlyDoc, 0L, "Alice Confidential", "alice");
            h.saveSourceDocument("save-shared", sharedDoc, 0L, "Shared Team Doc", "alice", "bob");

            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-alice-pub", aliceOnlyDoc, 1L, "rust-search", 1L, "ext-alice", null, null));
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-shared-pub", sharedDoc, 1L, "rust-search", 1L, "ext-shared", null, null));

            // Cross-account caller (beta-mallory in tenant-beta) is refused everywhere on tenant-alpha!
            h.useCaller(h.betaMallory);
            assertGrpcCode(
                    () -> h.coordinator.getLedgerView(aliceOnlyDoc, "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.coordinator.getOperationRecord(aliceOnlyDoc, "rust-search", "op-alice-pub"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.coordinator.reconcileOperation(aliceOnlyDoc, "rust-search", "op-alice-pub", false),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "op-mallory", aliceOnlyDoc, 1L, "rust-search", 1L, "ext-mallory", null, null)),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.coordinator.listActiveExternalLinks("tenant-alpha", "rust-search"),
                    Status.Code.PERMISSION_DENIED);

            // Same-account caller (bob in tenant-alpha) WITHOUT ACL access to aliceOnlyDoc is refused on aliceOnlyDoc
            // and only sees sharedDoc in listActiveExternalLinks!
            h.useCaller(h.alphaBob);
            assertGrpcCode(
                    () -> h.coordinator.getLedgerView(aliceOnlyDoc, "rust-search"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.coordinator.getOperationRecord(aliceOnlyDoc, "rust-search", "op-alice-pub"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.coordinator.reconcileOperation(aliceOnlyDoc, "rust-search", "op-alice-pub", false),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "op-bob-unauth", aliceOnlyDoc, 1L, "rust-search", 1L, "ext-bob", null, null)),
                    Status.Code.PERMISSION_DENIED);

            List<ExternalLink> bobVisibleLinks =
                    h.coordinator.listActiveExternalLinks("tenant-alpha", "rust-search");
            assertThat(bobVisibleLinks)
                    .extracting(ExternalLink::getSourceAddress)
                    .containsExactly(sharedDoc);

            // Bob is an account member with a writer grant for the bindings datasource, but not a
            // binding writer: he reads the binding and cannot rotate or retire it, and a refused
            // rotation leaves no config-lane mirror behind.
            ExternalSystemBinding beforeBob =
                    h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search").orElseThrow();
            assertGrpcCode(() -> h.saveActiveBinding(
                    "tenant-alpha", "rust-search", "search-profile-v1", "ingest", "corpus-main", "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY, "op-bind-1"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.saveActiveBinding(
                            "tenant-alpha",
                            "rust-search",
                            "search-profile-v2",
                            "ingest-tls",
                            "corpus-bob",
                            "ns-bob",
                            ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                            "op-bind-bob"),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(
                    () -> h.bindingStore.retireBinding(
                            "tenant-alpha", "rust-search", "bob retires", "op-retire-bob"),
                    Status.Code.PERMISSION_DENIED);
            assertThat(h.bindingStore.getCurrentBinding("tenant-alpha", "rust-search"))
                    .contains(beforeBob);
            assertThat(h.gitRegistry.config(ExternalPublicationCoordinates.configRevisionDocumentName(
                    "tenant-alpha", "rust-search", beforeBob.getBindingRevision() + 1L)))
                    .isEmpty();
        }
    }

    @Test
    void transplantedOrUnboundSignedWorkRecordIsRefusedWithoutConfirmingExternalLink(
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
                    "op-bind-signed-check");

            NodeAddress legitAddr = sourceAddress("tenant-alpha", "doc-legit");
            h.saveSourceDocument("save-doc-legit", legitAddr, 0L, "Legit Source", "alice");
            ExternalPublicationCoordinator.OperationResult legitPublished = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-legit-publish",
                            legitAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-legit",
                            null,
                            "https://search.example.com/items/ext-legit"));
            assertThat(legitPublished.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            ByteString legitSignedBytes = legitPublished
                    .currentLink()
                    .orElseThrow()
                    .getConfirmationEvidence()
                    .getSignedWorkRecordBytes();

            // 1. Transplant legitSignedBytes onto a new unsigned PUBLISHED envelope for a different
            // externalObjectId/source document with its own freshly computed request_intent_sha256.
            NodeAddress victimAddr = sourceAddress("tenant-alpha", "doc-victim");
            h.saveSourceDocument("save-doc-victim", victimAddr, 0L, "Victim Source", "alice");
            provider.nextExecuteBehavior = ctx -> {
                ExternalProviderEvidence forged = provider.unsignedPublishedEvidence(
                                ctx, 1L, 501L, 88L, SHA_MANIFEST)
                        .toBuilder()
                        .setSignedWorkRecordBytes(legitSignedBytes)
                        .setReceiptSha256(ExternalOperationKeys.sha256Hex(legitSignedBytes.toByteArray()))
                        .build();
                return new ExternalProviderGateway.ProviderCallResult.Receipt(forged);
            };

            ExternalPublicationCoordinator.OperationResult forgedObjectResult = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-forged-object",
                            victimAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-victim",
                            null,
                            "https://search.example.com/items/ext-victim"));
            assertThat(forgedObjectResult.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(forgedObjectResult.operation().getFailureCode())
                    .isEqualTo("SIGNED_WORK_RECORD_INTENT_MISMATCH");
            assertThat(forgedObjectResult.currentLink()).isEmpty();

            // 2. Same intentSha256, forged settlement promotion: provider legitimately signs ACCEPTED_ONLY,
            // then mutates the outer envelope to PUBLISHED without signing the PUBLISHED settlement claim.
            provider.nextExecuteBehavior = ctx -> provider.acceptOnly(ctx, 2L, 502L);
            ExternalPublicationCoordinator.OperationResult acceptedPending = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-forged-settlement",
                            victimAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-victim",
                            null,
                            "https://search.example.com/items/ext-victim"));
            assertThat(acceptedPending.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);

            ExternalProviderEvidence acceptedEvidence =
                    provider.recordedByOperation.get("op-forged-settlement");
            ExternalProviderEvidence unsignedPromotion = acceptedEvidence.toBuilder()
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setExternalVersion("epoch-99")
                    .setManagedSearch(acceptedEvidence.getManagedSearch().toBuilder()
                            .setPublishedCatalogEpoch(99L)
                            .setAfterManifestSha256(SHA_MANIFEST))
                    .build();
            provider.recordedByOperation.put("op-forged-settlement", unsignedPromotion);

            ExternalPublicationCoordinator.OperationResult forgedSettlementResult = h.coordinator
                    .reconcileOperation(victimAddr, "rust-search", "op-forged-settlement", false);
            assertThat(forgedSettlementResult.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(forgedSettlementResult.operation().getFailureCode())
                    .isEqualTo("SIGNED_WORK_RECORD_CLAIM_MISMATCH");
            assertThat(forgedSettlementResult.currentLink()).isEmpty();

            List<ExternalLink> activeLinks =
                    h.coordinator.listActiveExternalLinks("tenant-alpha", "rust-search");
            assertThat(activeLinks)
                    .extracting(ExternalLink::getExternalObjectId)
                    .containsExactly("ext-legit");
        }
    }
}
