package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SECRET_TOKEN_V2;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_MANIFEST;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.sourceAddress;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.serviceProfile;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertGrpcCode;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertRefusedAsMoved;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProcessingIdentity;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import io.grpc.Status;
import java.nio.file.Path;
import java.time.Clock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Lost replies, fencing, idempotent retries, endpoint moves, and restarts.
 *
 * <p>Shares {@link ExternalPublicationFixture} with the other external publication suites.
 */
class ExternalOperationReconciliationIT {

    @Test
    void credentialRotationPreservesLostReplyReconciliationAndServingRefresh(@TempDir Path tempDir)
            throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            h.saveActiveBinding("tenant-alpha", "rust-search", "search-profile-v1", "ingest",
                    "corpus-main", "ns-alpha", ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "bind-rotation");
            NodeAddress source = sourceAddress("tenant-alpha", "rotation-lost-reply");
            h.saveSourceDocument("save-rotation", source, 0L, "Rotation", "alice");
            provider.nextExecuteBehavior = ctx -> {
                provider.recordPublishedSilently(ctx, 1L, 101L, 15L, SHA_MANIFEST);
                return new ExternalProviderGateway.ProviderCallResult.Unresolved("LOST_REPLY", "lost after commit");
            };
            var pending = h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "publish-rotation", source, 1L, "rust-search", 1L, "rotation-object", null, null));
            assertThat(pending.operation().getDispatchCredentialBindingSha256SCount()).isEqualTo(1);
            String originalFingerprint = pending.operation().getDispatchCredentialBindingSha256S(0);
            h.profileRepo.save(serviceProfile("search-profile-v1", "ingest", "search-v1.internal", 9443,
                    Transport.TRANSPORT_TLS, "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2"));
            // A fresh coordinator has to load the identity from the canonical ledger.
            var restarted = new ExternalPublicationCoordinator(h.channel, h.bindingStore, provider,
                    new ExternalProviderVerifier(provider.trustSnapshot, true), "default",
                    () -> h.activeCaller.get().repoCaller(), Clock.systemUTC());
            provider.nextStatusBehavior = query -> {
                assertThat(query.auth().resolvedHeaders().get(ExternalPublicationFixture.SimulatedManagedSearchProvider.AUTHORIZATION_KEY))
                        .isEqualTo("Bearer " + SECRET_TOKEN_V2);
                assertThat(query.auth().credentialBindingSha256()).isNotEqualTo(originalFingerprint);
                return new ExternalProviderGateway.ProviderStatusResult.Receipt(
                        provider.recordedByOperation.get(query.operationId()));
            };
            var reconciled = restarted.reconcileOperation(source, "rust-search", "publish-rotation", false);
            assertThat(reconciled.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(reconciled.operation().getTerminalEvidence().getCredentialBindingSha256())
                    .isEqualTo(originalFingerprint);
            assertThat(restarted.reconcileOperation(source, "rust-search", "publish-rotation", true)
                    .currentLink()).isPresent();
            assertThat(provider.executeCalls.get()).isEqualTo(1);
            h.stub.deleteDocument(DeleteDocumentRequest.newBuilder().setAddress(source)
                    .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                    .setOperationId("tombstone-rotation").setReason("rotation cleanup").build());
            provider.nextExecuteBehavior = ctx -> {
                provider.recordedByOperation.put(ctx.operationId(), provider.buildDeletedEvidence(ctx));
                return new ExternalProviderGateway.ProviderCallResult.Unresolved("LOST_REPLY", "lost deletion reply");
            };
            var deletion = restarted.deleteForTombstone(new ExternalPublicationCoordinator.DeleteRequest(
                    "delete-rotation", source, 2L, "rust-search", 0L, null));
            assertThat(deletion.operation().getDispatchCredentialBindingSha256SList())
                    .hasSize(1).doesNotContain(originalFingerprint);
            h.profileRepo.save(serviceProfile("search-profile-v1", "ingest", "search-v1.internal", 9443,
                    Transport.TRANSPORT_TLS, "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"));
            var deleted = restarted.reconcileOperation(source, "rust-search", "delete-rotation", false);
            assertThat(deleted.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
            assertThat(deleted.currentLink()).isEmpty();
            assertThat(provider.executeCalls.get()).isEqualTo(2);
        }
    }

    @Test
    void lostReplyReconcilesToConfirmedOrFailedWithoutDuplicateProviderExecution(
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

            // Case A: Provider published the write, but network reply was lost.
            NodeAddress docA = sourceAddress("tenant-alpha", "doc-lost-ok");
            h.saveSourceDocument("save-lost-a", docA, 0L, "Lost Reply Doc A", "alice");
            provider.nextExecuteBehavior = ctx -> {
                provider.recordPublishedSilently(ctx, 1L, 101L, 15L, SHA_MANIFEST);
                return new ExternalProviderGateway.ProviderCallResult.Unresolved(
                        "DEADLINE_EXCEEDED", "Transport deadline expired after commit");
            };

            ExternalPublicationCoordinator.OperationResult lostOk = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-lost-ok", docA, 1L, "rust-search", 1L, "ext-lost-a", null, null));
            assertThat(lostOk.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            assertThat(lostOk.operation().getPendingPhase())
                    .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY);
            assertThat(lostOk.currentLink()).isEmpty();
            assertThat(provider.executeCalls.get()).isEqualTo(1);

            ExternalPublicationCoordinator.OperationResult reconciledOk =
                    h.coordinator.reconcileOperation(docA, "rust-search", "op-lost-ok", false);
            assertThat(provider.executeCalls.get()).isEqualTo(1);
            assertThat(reconciledOk.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(reconciledOk.currentLink()).isPresent();
            assertThat(reconciledOk.currentLink().orElseThrow().getExternalVersion())
                    .isEqualTo("epoch-15");

            // Case B: Reply lost and provider status confirms deterministic rejection.
            NodeAddress docB = sourceAddress("tenant-alpha", "doc-lost-fail");
            h.saveSourceDocument("save-lost-b", docB, 0L, "Lost Reply Doc B", "alice");
            provider.nextExecuteBehavior = ctx -> {
                provider.recordRejectedSilently(ctx, "QUOTA_EXCEEDED");
                return new ExternalProviderGateway.ProviderCallResult.Unresolved(
                        "LOST_REPLY", "Stream closed before status trailers");
            };

            ExternalPublicationCoordinator.OperationResult lostFail = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-lost-fail", docB, 1L, "rust-search", 1L, "ext-lost-b", null, null));
            assertThat(lostFail.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);

            ExternalPublicationCoordinator.OperationResult reconciledFail =
                    h.coordinator.reconcileOperation(docB, "rust-search", "op-lost-fail", false);
            assertThat(provider.executeCalls.get()).isEqualTo(2);
            assertThat(reconciledFail.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(reconciledFail.operation().getFailureCode()).isEqualTo("QUOTA_EXCEEDED");
            assertThat(reconciledFail.currentLink()).isEmpty();
        }
    }

    @Test
    void retryingAFencedOperationWithAnUnknownOutcomeKeepsItReconcilable(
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
            NodeAddress doc = sourceAddress("tenant-alpha", "doc-fenced-retry");
            h.saveSourceDocument("save-fr-1", doc, 0L, "Revision one", "alice");
            h.saveSourceDocument("save-fr-2", doc, 1L, "Revision two", "alice");

            // Revision 1 commits at the provider, and the reply is lost.
            provider.nextExecuteBehavior = ctx -> {
                provider.recordPublishedSilently(ctx, 1L, 101L, 15L, SHA_MANIFEST);
                return new ExternalProviderGateway.ProviderCallResult.Unresolved(
                        "DEADLINE_EXCEEDED", "Transport deadline expired after commit");
            };
            ExternalPublicationCoordinator.PublishRequest r1 =
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-fr-r1", doc, 1L, "rust-search", 1L, "ext-fr", null, null);
            assertThat(h.coordinator.publish(r1).operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);

            // Revision 2 is published, which fences revision 1.
            assertThat(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "op-fr-r2", doc, 2L, "rust-search", 1L, "ext-fr", null, null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            int callsBeforeRetry = provider.executeCalls.get();

            // Retrying revision 1 must not send it again, and must not declare it failed:
            // nobody knows yet what the provider did with it.
            ExternalPublicationCoordinator.OperationResult retried = h.coordinator.publish(r1);
            assertThat(provider.executeCalls.get()).isEqualTo(callsBeforeRetry);
            assertThat(retried.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);

            // So reconciliation can still fetch the receipt and record what happened.
            ExternalPublicationCoordinator.OperationResult reconciled =
                    h.coordinator.reconcileOperation(doc, "rust-search", "op-fr-r1", false);
            assertThat(reconciled.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(reconciled.currentLink().orElseThrow().getSourceRevision()).isEqualTo(2L);
        }
    }

    @Test
    void sameIntentRetryIsIdempotentWhileAlteredIntentUnderSameOperationKeyRefusesConflict(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-idempotent");
            h.saveSourceDocument("save-idem-r1", sourceAddr, 0L, "Idempotent v1", "alice");
            h.saveSourceDocument("save-idem-r2", sourceAddr, 1L, "Idempotent v2", "alice");

            ExternalPublicationCoordinator.PublishRequest original =
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-fixed-key",
                            sourceAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-idem-1",
                            ExternalProcessingIdentity.newBuilder()
                                    .setMappingId("map-v1")
                                    .build(),
                            "https://search.example.com/items/ext-idem-1");

            ExternalPublicationCoordinator.OperationResult first = h.coordinator.publish(original);
            assertThat(first.replayed()).isFalse();
            assertThat(first.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(provider.executeCalls.get()).isEqualTo(1);

            ExternalPublicationCoordinator.OperationResult replay = h.coordinator.publish(original);
            assertThat(replay.replayed()).isTrue();
            assertThat(replay.operation().getOperationId()).isEqualTo("op-fixed-key");
            assertThat(provider.executeCalls.get()).isEqualTo(1);

            // Altered source revision under same operation_id must fail with ALREADY_EXISTS.
            ExternalPublicationCoordinator.PublishRequest alteredRevision =
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-fixed-key",
                            sourceAddr,
                            2L,
                            "rust-search",
                            1L,
                            "ext-idem-1",
                            ExternalProcessingIdentity.newBuilder()
                                    .setMappingId("map-v1")
                                    .build(),
                            "https://search.example.com/items/ext-idem-1");
            assertGrpcCode(() -> h.coordinator.publish(alteredRevision), Status.Code.ALREADY_EXISTS);

            // Altered external object ID under same operation_id must fail with ALREADY_EXISTS.
            ExternalPublicationCoordinator.PublishRequest alteredObject =
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-fixed-key",
                            sourceAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-idem-DIFFERENT",
                            ExternalProcessingIdentity.newBuilder()
                                    .setMappingId("map-v1")
                                    .build(),
                            "https://search.example.com/items/ext-idem-1");
            assertGrpcCode(() -> h.coordinator.publish(alteredObject), Status.Code.ALREADY_EXISTS);
            assertThat(provider.executeCalls.get()).isEqualTo(1);
        }
    }

    @Test
    void concurrentSourceRevisionChangeFencesStaleRevisionWhilePreservingHistoricalLink(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-race");
            h.saveSourceDocument("save-race-r1", sourceAddr, 0L, "Race v1", "alice");
            h.saveSourceDocument("save-race-r2", sourceAddr, 1L, "Race v2", "alice");
            h.saveSourceDocument("save-race-r3", sourceAddr, 2L, "Race v3", "alice");

            // Publish r2 first and confirm it.
            ExternalPublicationCoordinator.OperationResult pubR2 = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-race-r2", sourceAddr, 2L, "rust-search", 1L, "ext-race", null, null));
            assertThat(pubR2.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(pubR2.currentLink().orElseThrow().getSourceRevision()).isEqualTo(2L);

            // Now publish r3, superseding r2 into historical_links.
            ExternalPublicationCoordinator.OperationResult pubR3 = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-race-r3", sourceAddr, 3L, "rust-search", 1L, "ext-race", null, null));
            assertThat(pubR3.currentLink().orElseThrow().getSourceRevision()).isEqualTo(3L);

            int execCallsBeforeStaleR1 = provider.executeCalls.get();
            // Delayed out-of-order initial publish for older r1 MUST be fenced without calling provider!
            ExternalPublicationCoordinator.OperationResult staleR1 = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-race-r1-late", sourceAddr, 1L, "rust-search", 1L, "ext-race", null, null));
            assertThat(provider.executeCalls.get()).isEqualTo(execCallsBeforeStaleR1);
            assertThat(staleR1.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(staleR1.operation().getFailureCode()).isEqualTo("FENCED_BY_NEWER_STATE");

            ExternalPublicationCoordinator.ExternalLedgerView view =
                    h.coordinator.getLedgerView(sourceAddr, "rust-search").orElseThrow();
            assertThat(view.currentLink().orElseThrow().getSourceRevision()).isEqualTo(3L);
            assertThat(view.historicalLinks()).hasSize(1);
            assertThat(view.historicalLinks().getFirst().getSourceRevision()).isEqualTo(2L);
            assertThat(view.historicalLinks().getFirst().getProjectionLifecycle())
                    .isEqualTo(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_SUPERSEDED);

            // Also verify an in-flight r1 lost-reply operation fenced by r2 on another document:
            NodeAddress docInFlight = sourceAddress("tenant-alpha", "doc-inflight-race");
            h.saveSourceDocument("save-if-r1", docInFlight, 0L, "InFlight r1", "alice");
            h.saveSourceDocument("save-if-r2", docInFlight, 1L, "InFlight r2", "alice");

            provider.nextExecuteBehavior = ctx -> {
                provider.recordPublishedSilently(ctx, 1L, 500L, 88L, SHA_MANIFEST);
                return new ExternalProviderGateway.ProviderCallResult.Unresolved(
                        "LOST_REPLY", "Delayed r1 network path");
            };
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-if-r1", docInFlight, 1L, "rust-search", 1L, "ext-if", null, null));

            // r2 publishes and confirms while r1 is still unresolved.
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-if-r2", docInFlight, 2L, "rust-search", 1L, "ext-if", null, null));

            // Late reconciliation of r1 records the verified historical receipt as SUPERSEDED
            // and MUST NOT overwrite r2's active currentLink!
            ExternalPublicationCoordinator.OperationResult lateR1Reconcile =
                    h.coordinator.reconcileOperation(docInFlight, "rust-search", "op-if-r1", false);
            assertThat(lateR1Reconcile.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(lateR1Reconcile.currentLink().orElseThrow().getSourceRevision()).isEqualTo(2L);
            assertThat(lateR1Reconcile.currentLink().orElseThrow().getProjectionLifecycle())
                    .isEqualTo(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE);
            ExternalPublicationCoordinator.ExternalLedgerView ifView =
                    h.coordinator.getLedgerView(docInFlight, "rust-search").orElseThrow();
            assertThat(ifView.historicalLinks()).hasSize(1);
            assertThat(ifView.historicalLinks().getFirst().getSourceRevision()).isEqualTo(1L);
            assertThat(ifView.historicalLinks().getFirst().getProjectionLifecycle())
                    .isEqualTo(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_SUPERSEDED);
        }
    }

    @Test
    void coordinatorRestartReloadsDurablePendingOperationsAndReconcilesCleanly(
            @TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-restart");

        String savedJdbcUrl;
        String savedStackId;
        String savedPrefix;
        ExternalPublicationFixture.CallerIdentity savedAlice;
        ExternalPublicationFixture.CallerIdentity savedBob;
        ExternalPublicationFixture.CallerIdentity savedMallory;

        try (ExternalPublicationFixture.Harness firstHost = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            savedJdbcUrl = firstHost.jdbcUrl;
            savedStackId = firstHost.stackId;
            savedPrefix = firstHost.s3Prefix;
            savedAlice = firstHost.alphaAlice;
            savedBob = firstHost.alphaBob;
            savedMallory = firstHost.betaMallory;

            firstHost.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-main",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-restart");
            firstHost.saveSourceDocument("save-restart-doc", sourceAddr, 0L, "Across Restart", "alice");

            provider.nextExecuteBehavior = ctx -> {
                provider.recordPublishedSilently(ctx, 1L, 700L, 42L, SHA_MANIFEST);
                return new ExternalProviderGateway.ProviderCallResult.Unresolved(
                        "COORDINATOR_CRASH_WINDOW", "Process restarted before reply arrived");
            };

            ExternalPublicationCoordinator.OperationResult inFlight = firstHost.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-survive-restart",
                            sourceAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-restart-1",
                            null,
                            "https://search.example.com/items/ext-restart-1"));
            assertThat(inFlight.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
        }

        // Boot a brand-new host over the exact same Postgres DB, S3 prefix, Git registry, and profile dir.
        try (ExternalPublicationFixture.Harness restartedHost = ExternalPublicationFixture.Harness.restart(
                tempDir, savedJdbcUrl, savedStackId, savedPrefix,
                savedAlice, savedBob, savedMallory, provider)) {
            ExternalPublicationOperationRecord reloadedOp = restartedHost.coordinator
                    .getOperationRecord(sourceAddr, "rust-search", "op-survive-restart")
                    .orElseThrow();
            assertThat(reloadedOp.getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            assertThat(reloadedOp.getPendingPhase())
                    .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY);

            int execBeforeReconcile = provider.executeCalls.get();
            ExternalPublicationCoordinator.OperationResult settled = restartedHost.coordinator
                    .reconcileOperation(sourceAddr, "rust-search", "op-survive-restart", false);
            assertThat(provider.executeCalls.get()).isEqualTo(execBeforeReconcile);
            assertThat(settled.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(settled.currentLink()).isPresent();
            assertThat(settled.currentLink().orElseThrow().getExternalVersion())
                    .isEqualTo("epoch-42");
        }
    }

    @Test
    void nothingIsSentOrQueriedOnceTheBindingsProfileResolvesToADifferentEndpoint(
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

            // One publication is confirmed; another commits at the provider and loses its reply.
            NodeAddress confirmedDoc = sourceAddress("tenant-alpha", "doc-moved-confirmed");
            h.saveSourceDocument("save-moved-c", confirmedDoc, 0L, "Confirmed", "alice");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-moved-confirmed", confirmedDoc, 1L, "rust-search", 1L, "ext-moved-c", null, null));
            NodeAddress pendingDoc = sourceAddress("tenant-alpha", "doc-moved-pending");
            h.saveSourceDocument("save-moved-p", pendingDoc, 0L, "Pending", "alice");
            provider.nextExecuteBehavior = ctx -> {
                provider.recordPublishedSilently(ctx, 1L, 101L, 15L, SHA_MANIFEST);
                return new ExternalProviderGateway.ProviderCallResult.Unresolved(
                        "DEADLINE_EXCEEDED", "Transport deadline expired after commit");
            };
            assertThat(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "op-moved-pending", pendingDoc, 1L, "rust-search", 1L, "ext-moved-p", null, null))
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            NodeAddress newDoc = sourceAddress("tenant-alpha", "doc-moved-new");
            h.saveSourceDocument("save-moved-n", newDoc, 0L, "New", "alice");

            // The profile now points somewhere else, a host approved for this credential, so
            // the only thing standing in the way is that the binding revision recorded the old one.
            h.profileRepo.save(serviceProfile(
                    "search-profile-v1",
                    "ingest",
                    "decommissioned-host.internal",
                    9999,
                    Transport.TRANSPORT_TLS,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"));
            int executeBefore = provider.executeCalls.get();
            int statusBefore = provider.statusCalls.get();

            assertRefusedAsMoved(() -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "op-moved-new", newDoc, 1L, "rust-search", 1L, "ext-moved-n", null, null)));
            assertRefusedAsMoved(() -> h.coordinator.reconcileOperation(
                    pendingDoc, "rust-search", "op-moved-pending", false));
            assertRefusedAsMoved(() -> h.coordinator.reconcileOperation(
                    confirmedDoc, "rust-search", "op-moved-confirmed", true));
            assertThat(provider.executeCalls.get()).as("no publication sent").isEqualTo(executeBefore);
            assertThat(provider.statusCalls.get()).as("no status query sent").isEqualTo(statusBefore);

            // Put back, the pending operation is still there to reconcile.
            h.profileRepo.save(serviceProfile(
                    "search-profile-v1",
                    "ingest",
                    "search-v1.internal",
                    9443,
                    Transport.TRANSPORT_TLS,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"));
            assertThat(h.coordinator.reconcileOperation(
                            pendingDoc, "rust-search", "op-moved-pending", false)
                    .operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
        }
    }
}
