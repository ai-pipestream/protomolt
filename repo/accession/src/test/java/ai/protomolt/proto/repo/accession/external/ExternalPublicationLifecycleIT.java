package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_GEN;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_MANIFEST;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_NLP_IN;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_NLP_OUT;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.SHA_NLP_RCPT;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.sourceAddress;
import static ai.protomolt.proto.repo.accession.external.ExternalPublicationFixture.assertGrpcCode;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProcessingIdentity;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalServingVisibility;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end publication lifecycle: acceptance, serving visibility, capacity,
 * provider refusal, pre-dispatch checks, and endpoint outages.
 *
 * <p>Shares {@link ExternalPublicationFixture} with the other external publication suites.
 */
class ExternalPublicationLifecycleIT {

    @Test
    void successfulPublicationSeparatesNlpReceiptAcceptancePublicationAndServingVisibilityWithoutMutatingSource(
            @TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            ExternalSystemBinding binding = h.saveActiveBinding(
                    "tenant-alpha",
                    "rust-search",
                    "search-profile-v1",
                    "ingest",
                    "corpus-main",
                    "ns-alpha",
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind-1");
            assertThat(binding.getBindingRevision()).isEqualTo(1L);

            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-1");
            h.saveSourceDocument("save-doc-1-r1", sourceAddr, 0L, "Quarterly Report", "alice");

            long sourceEventsBefore = h.catalog.pendingEvents(100).stream()
                    .filter(ev -> !ExternalPublicationCoordinates.isInternalExternalAddress(ev.event().getAddress()))
                    .count();
            assertThat(sourceEventsBefore).isEqualTo(1L);

            ExternalPublicationCoordinator.VerifiedSourceSnapshot verifiedSource =
                    h.coordinator.inspectSourceRevision(sourceAddr, 1L);
            assertThat(verifiedSource.partDigests()).isNotEmpty();
            assertThat(verifiedSource.retainedSchemaSha256s()).isNotEmpty();

            // Stateless Turboembed / NLP processing receipt digests exist prior to publication,
            // and provider initially returns ACCEPTED_ONLY (accepted, NOT yet published!).
            ExternalProcessingIdentity processing = ExternalProcessingIdentity.newBuilder()
                    .addAllSourcePartDigests(verifiedSource.partDigests())
                    .addAllRetainedSchemaSha256S(verifiedSource.retainedSchemaSha256s())
                    .setMappingId("managed-search-projection-v1")
                    .setGenerationDigest(SHA_GEN)
                    .setNlpInputSha256(SHA_NLP_IN)
                    .setNlpResultSha256(SHA_NLP_OUT)
                    .setNlpReceiptSha256(SHA_NLP_RCPT)
                    .build();

            provider.nextExecuteBehavior = ctx -> provider.acceptOnly(ctx, 10L, 200L);

            ExternalPublicationCoordinator.OperationResult acceptedOnly = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "pub-doc-1-r1",
                            sourceAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-doc-1",
                            processing,
                            "https://search.example.com/collections/corpus-main/items/ext-doc-1"));

            assertThat(acceptedOnly.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            assertThat(acceptedOnly.operation().getPendingPhase())
                    .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_ACCEPTED_AWAITING_PUBLICATION);
            assertThat(acceptedOnly.currentLink()).isEmpty();
            assertThat(h.coordinator.listActiveExternalLinks("tenant-alpha", "rust-search"))
                    .isEmpty();

            // Provider commits index publication at catalog epoch 77; serving visibility still UNKNOWN.
            provider.commitCatalogPublication("pub-doc-1-r1", 77L, SHA_MANIFEST);
            int execCallsBeforeReconcile = provider.executeCalls.get();

            ExternalPublicationCoordinator.OperationResult confirmed =
                    h.coordinator.reconcileOperation(sourceAddr, "rust-search", "pub-doc-1-r1", false);
            assertThat(provider.executeCalls.get()).isEqualTo(execCallsBeforeReconcile);
            assertThat(confirmed.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(confirmed.currentLink()).isPresent();

            ExternalLink activeLink = confirmed.currentLink().orElseThrow();
            assertThat(activeLink.getProjectionLifecycle())
                    .isEqualTo(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE);
            assertThat(activeLink.getSourceAddress()).isEqualTo(sourceAddr);
            assertThat(activeLink.getSourceRevision()).isEqualTo(1L);
            assertThat(activeLink.getBindingId()).isEqualTo("rust-search");
            assertThat(activeLink.getBindingRevision()).isEqualTo(1L);
            assertThat(activeLink.getExternalObjectId()).isEqualTo("ext-doc-1");
            assertThat(activeLink.getExternalVersion()).isEqualTo("epoch-77");
            assertThat(activeLink.getManagedSearch().getAcceptedVersion()).isEqualTo(10L);
            assertThat(activeLink.getManagedSearch().getAcceptedSequence()).isEqualTo(200L);
            assertThat(activeLink.getManagedSearch().getPublishedCatalogEpoch()).isEqualTo(77L);
            assertThat(activeLink.getManagedSearch().getServingVisibility())
                    .isEqualTo(ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN);
            assertThat(activeLink.getConfirmationEvidence().hasSignedWorkRecordBytes()).isTrue();
            assertThat(activeLink.getProcessing().getNlpReceiptSha256()).isEqualTo(SHA_NLP_RCPT);

            // Separate serving visibility observation updates serving_visibility to CURRENT_ROWS.
            provider.markServingVisible("pub-doc-1-r1",
                    ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_CURRENT_ROWS);
            ExternalPublicationCoordinator.OperationResult withServing =
                    h.coordinator.reconcileOperation(sourceAddr, "rust-search", "pub-doc-1-r1", true);
            assertThat(withServing.currentLink().orElseThrow().getManagedSearch().getServingVisibility())
                    .isEqualTo(ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_CURRENT_ROWS);
            assertThat(provider.executeCalls.get()).isEqualTo(execCallsBeforeReconcile);

            // A failed serving refresh is reported, never answered as a replay of stale state:
            // a provider refusal keeps its status code, and an unreachable status endpoint or an
            // UNAVAILABLE answer is UNAVAILABLE. The ledger keeps the last observed visibility.
            provider.nextStatusBehavior = query -> {
                throw Status.PERMISSION_DENIED.withDescription("token revoked").asRuntimeException();
            };
            assertGrpcCode(
                    () -> h.coordinator.reconcileOperation(sourceAddr, "rust-search", "pub-doc-1-r1", true),
                    Status.Code.PERMISSION_DENIED);
            provider.nextStatusBehavior = query -> {
                throw Status.UNAVAILABLE.withDescription("status endpoint down").asRuntimeException();
            };
            assertGrpcCode(
                    () -> h.coordinator.reconcileOperation(sourceAddr, "rust-search", "pub-doc-1-r1", true),
                    Status.Code.UNAVAILABLE);
            provider.nextStatusBehavior = query -> new ExternalProviderGateway.ProviderStatusResult.Unavailable(
                    "SERVING_LAYER_DOWN", "serving catalog unreachable");
            assertGrpcCode(
                    () -> h.coordinator.reconcileOperation(sourceAddr, "rust-search", "pub-doc-1-r1", true),
                    Status.Code.UNAVAILABLE);
            provider.nextStatusBehavior = query -> new ExternalProviderGateway.ProviderStatusResult.Receipt(
                    provider.recordedByOperation.get("pub-doc-1-r1").toBuilder()
                            .setExternalObjectId("tampered-object-id")
                            .build());
            assertGrpcCode(
                    () -> h.coordinator.reconcileOperation(sourceAddr, "rust-search", "pub-doc-1-r1", true),
                    Status.Code.FAILED_PRECONDITION);
            assertThat(h.coordinator.getLedgerView(sourceAddr, "rust-search").orElseThrow()
                    .currentLink().orElseThrow().getManagedSearch().getServingVisibility())
                    .isEqualTo(ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_CURRENT_ROWS);

            // Circular-update prevention proof: source document was NEVER modified or re-accessioned,
            // and every new outbox event belongs exclusively to internal graphs filtered by consumers.
            assertThat(h.catalog.current(sourceAddr).orElseThrow().revision()).isEqualTo(1L);
            var nonInternalEvents = h.catalog.pendingEvents(100).stream()
                    .filter(ev -> !ExternalPublicationCoordinates.isInternalExternalAddress(ev.event().getAddress()))
                    .toList();
            assertThat(nonInternalEvents).hasSize(1);
            assertThat(nonInternalEvents.getFirst().event().getAddress()).isEqualTo(sourceAddr);
            assertThat(nonInternalEvents.getFirst().event().getRevision()).isEqualTo(1L);
        }
    }

    @Test
    void servingRefreshRefusesAnObservationForASupersededLink(@TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            h.saveActiveBinding("tenant-alpha", "rust-search", "search-profile-v1", "ingest",
                    "corpus-main", "ns-alpha", ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                    "op-bind");
            NodeAddress source = sourceAddress("tenant-alpha", "refresh-race");
            h.saveSourceDocument("save-r1", source, 0L, "First", "alice");
            h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "publish-r1", source, 1L, "rust-search", 1L, "ext-doc", null, null));
            h.saveSourceDocument("save-r2", source, 1L, "Second", "alice");
            AtomicReference<ExternalLink> replacement = new AtomicReference<>();
            provider.nextStatusBehavior = query -> {
                // Commit the replacement while the refresh is waiting for its provider receipt.
                replacement.set(h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                        "publish-r2", source, 2L, "rust-search", 1L, "ext-doc", null, null))
                        .currentLink().orElseThrow());
                return new ExternalProviderGateway.ProviderStatusResult.Receipt(
                        provider.recordedByOperation.get(query.operationId()));
            };

            assertThatThrownBy(() -> h.coordinator.reconcileOperation(source, "rust-search", "publish-r1", true))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                        assertThat(failure.getStatus().getDescription())
                                .contains("Serving observation not recorded", "publish-r1");
                    });
            assertThat(replacement.get().getConfirmedByOperationId()).isEqualTo("publish-r2");
            assertThat(h.coordinator.getLedgerView(source, "rust-search").orElseThrow().currentLink())
                    .contains(replacement.get());
        }
    }

    @Test
    void publicationCapacityReservesRoomForPurgeCleanup(@TempDir Path tempDir) throws Exception {
        ExternalPublicationFixture.SimulatedManagedSearchProvider provider = new ExternalPublicationFixture.SimulatedManagedSearchProvider();
        try (ExternalPublicationFixture.Harness h = ExternalPublicationFixture.Harness.boot(tempDir, provider)) {
            h.saveActiveBinding("tenant-alpha", "rust-search", "search-profile-v1", "ingest",
                    "corpus-main", "ns-alpha", ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_PURGE_WITH_SOURCE,
                    "bind-capacity");
            NodeAddress source = sourceAddress("tenant-alpha", "capacity-source");
            h.saveSourceDocument("save-capacity", source, 0L, "Capacity", "alice");
            var published = h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "publish-capacity", source, 1L, "rust-search", 1L, "capacity-object", null, null));
            NodeAddress ledgerAddress = ExternalPublicationCoordinates.ledgerAddress("tenant-alpha", "rust-search", source);
            // Seed the bounded history through the same typed DocumentService CAS path. The
            // provider holds this one object; all prior projections name that same target.
            var store = new ExternalLedgerStore(h.stub, "default", SaveOwner.newBuilder()
                    .setIntake(IntakeOrigin.newBuilder().setDatasourceId(
                            ExternalPublicationCoordinates.DEFAULT_PUBLICATIONS_DATASOURCE_ID)).build(), Clock.systemUTC());
            store.updateLedgerWithCas(ledgerAddress, source, "rust-search", LedgerAccess.keep(), "seed-capacity",
                    current -> {
                        var next = current.toBuilder();
                        for (int i = 0; i < 511; i++) {
                            String id = "prior-capacity-" + i;
                            next.addOperations(published.operation().toBuilder().setOperationId(id));
                            next.addHistoricalLinks(published.currentLink().orElseThrow().toBuilder()
                                    .setConfirmedByOperationId(id).setRetiredByOperationId("publish-capacity")
                                    .setProjectionLifecycle(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_SUPERSEDED));
                        }
                        return next.build();
                    });
            int before = provider.executeCalls.get();
            assertGrpcCode(() -> h.coordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                    "one-too-many", source, 1L, "rust-search", 1L, "capacity-object", null, null)),
                    Status.Code.RESOURCE_EXHAUSTED);
            assertThat(provider.executeCalls.get()).isEqualTo(before);
            h.coordinator.preparePurge(new ExternalPublicationCoordinator.PreparePurgeRequest(source, "purge-capacity", "rust-search"));
            h.stub.purgeDocument(PurgeDocumentRequest.newBuilder().setAddress(source)
                    .setPurgeId("purge-capacity").setReason("capacity cleanup").build());
            var result = h.coordinator.handlePurge(new ExternalPublicationCoordinator.PurgeRequest(
                    "delete-capacity", source, "purge-capacity", "rust-search", null));
            assertThat(result.operation().getOutcome()).isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
            assertThat(result.ledgerPurged()).isTrue();
            assertThat(h.catalog.current(ledgerAddress)).isEmpty();
        }
    }

    @Test
    void rejectedPublicationRecordsFailedOutcomeWithoutActiveExternalLink(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-rejected");
            h.saveSourceDocument("save-rejected", sourceAddr, 0L, "Malformed Doc", "alice");

            provider.nextExecuteBehavior = ctx -> provider.rejected(
                    ctx, "MAPPING_PROJECTION_REJECTED", "Missing mandatory facet field");

            ExternalPublicationCoordinator.OperationResult rejected = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "pub-rejected",
                            sourceAddr,
                            1L,
                            "rust-search",
                            1L,
                            "ext-rejected",
                            null,
                            null));

            assertThat(rejected.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(rejected.operation().getFailureCode()).isEqualTo("MAPPING_PROJECTION_REJECTED");
            assertThat(rejected.currentLink()).isEmpty();
            assertThat(h.coordinator.listActiveExternalLinks("tenant-alpha", "rust-search"))
                    .isEmpty();
        }
    }

    @Test
    void aProviderRefusalFailsThePublicationInsteadOfLeavingItPendingForever(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-refused");
            h.saveSourceDocument("save-refused", sourceAddr, 0L, "Refused", "alice");

            // The provider answered, and its answer is no: nothing was published.
            provider.nextExecuteBehavior = ctx -> {
                throw Status.PERMISSION_DENIED.withDescription("token revoked").asRuntimeException();
            };
            ExternalPublicationCoordinator.OperationResult refused = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "pub-refused", sourceAddr, 1L, "rust-search", 1L, "ext-refused",
                            null, null));
            assertThat(refused.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(refused.operation().getFailureCode())
                    .isEqualTo("ENDPOINT_PERMISSION_DENIED");
            assertThat(refused.operation().getPendingPhase())
                    .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED);
            assertThat(refused.currentLink()).isEmpty();

            // An outage says nothing about whether the provider acted: that stays pending.
            provider.nextExecuteBehavior = ctx -> {
                throw Status.UNAVAILABLE.withDescription("connection reset").asRuntimeException();
            };
            ExternalPublicationCoordinator.OperationResult lost = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "pub-lost", sourceAddr, 1L, "rust-search", 1L, "ext-refused",
                            null, null));
            assertThat(lost.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            assertThat(lost.operation().getPendingPhase())
                    .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY);
        }
    }

    @Test
    void preDispatchSourceRecheckFailsCleanlyWithoutSendingToProvider(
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
                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_PURGE_WITH_SOURCE,
                    "op-bind-recheck");

            AtomicReference<Runnable> afterPreRegister = new AtomicReference<>();
            java.util.concurrent.atomic.AtomicBoolean failNotSentWrite =
                    new java.util.concurrent.atomic.AtomicBoolean();
            io.grpc.Channel intercepted = io.grpc.ClientInterceptors.intercept(
                    h.channel,
                    new io.grpc.ClientInterceptor() {
                        @Override
                        public <ReqT, RespT> io.grpc.ClientCall<ReqT, RespT> interceptCall(
                                io.grpc.MethodDescriptor<ReqT, RespT> method,
                                io.grpc.CallOptions callOptions,
                                io.grpc.Channel next) {
                            return new io.grpc.ForwardingClientCall.SimpleForwardingClientCall<>(
                                    next.newCall(method, callOptions)) {
                                private boolean isPreRegisterSave;
                                private boolean cancelledByTest;

                                @Override
                                public void sendMessage(ReqT message) {
                                    if (message instanceof SaveDocumentRequest saveReq
                                            && saveReq.getOperationId().startsWith("ext-pre:")) {
                                        isPreRegisterSave = true;
                                    }
                                    if (message instanceof SaveDocumentRequest saveReq
                                            && saveReq.getOperationId().startsWith("ext-not-sent:")
                                            && failNotSentWrite.getAndSet(false)) {
                                        cancelledByTest = true;
                                        delegate().cancel("injected not-sent ledger write failure", null);
                                        return;
                                    }
                                    super.sendMessage(message);
                                }

                                @Override
                                public void halfClose() {
                                    // A cancelled call refuses halfClose with IllegalStateException;
                                    // skip it so the stub reports CANCELLED like a transport failure.
                                    if (!cancelledByTest) {
                                        super.halfClose();
                                    }
                                }

                                @Override
                                public void start(Listener<RespT> responseListener, Metadata headers) {
                                    super.start(
                                            new io.grpc.ForwardingClientCallListener
                                                    .SimpleForwardingClientCallListener<>(
                                                    responseListener) {
                                                @Override
                                                public void onClose(Status status, Metadata trailers) {
                                                    super.onClose(status, trailers);
                                                    if (isPreRegisterSave && status.isOk()) {
                                                        Runnable hook = afterPreRegister.getAndSet(null);
                                                        if (hook != null) {
                                                            hook.run();
                                                        }
                                                    }
                                                }
                                            },
                                            headers);
                                }
                            };
                        }
                    });
            ExternalPublicationCoordinator interceptedCoordinator =
                    new ExternalPublicationCoordinator(
                            intercepted,
                            h.bindingStore,
                            provider,
                            new ExternalProviderVerifier(provider.trustSnapshot, true),
                            "default",
                            () -> h.activeCaller.get().repoCaller(),
                            Clock.fixed(Instant.parse("2026-04-14T12:00:00Z"), ZoneOffset.UTC));

            // 1. Source tombstoned while reading/registering -> FAILED (FENCED_BY_NEWER_STATE), zero provider calls.
            NodeAddress tombstonedMidFlight = sourceAddress("tenant-alpha", "doc-tombstoned-pre-send");
            h.saveSourceDocument("save-tps-1", tombstonedMidFlight, 0L, "Tombstoned mid-flight", "alice");
            afterPreRegister.set(() -> h.stub.deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setOperationId("del-tps-2")
                    .setAddress(tombstonedMidFlight)
                    .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                    .build()));
            int execBefore = provider.executeCalls.get();
            ExternalPublicationCoordinator.OperationResult fencedMidFlight =
                    interceptedCoordinator.publish(new ExternalPublicationCoordinator.PublishRequest(
                            "pub-tps-1", tombstonedMidFlight, 1L, "rust-search", 1L, "ext-tps",
                            null, null));
            assertThat(provider.executeCalls.get()).isEqualTo(execBefore);
            assertThat(fencedMidFlight.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(fencedMidFlight.operation().getFailureCode())
                    .isEqualTo("FENCED_BY_NEWER_STATE");
            assertThat(fencedMidFlight.operation().getProviderMayHoldObject()).isFalse();

            // 2. Caller write access revoked mid-flight -> PERMISSION_DENIED, zero provider calls,
            // and the pre-registered operation is marked FAILED rather than stranded in PENDING.
            NodeAddress revokedMidFlight = sourceAddress("tenant-alpha", "doc-revoked-pre-send");
            h.saveSourceDocument("save-rps-1", revokedMidFlight, 0L, "Shared initially",
                    "alice", "bob");
            afterPreRegister.set(() -> {
                h.useCaller(h.alphaAlice);
                h.saveSourceDocument("save-rps-2", revokedMidFlight, 1L, "Bob demoted",
                        List.of("alice"), List.of("bob"));
                h.useCaller(h.alphaBob);
            });
            h.useCaller(h.alphaBob);
            assertGrpcCode(() -> interceptedCoordinator.publish(
                            new ExternalPublicationCoordinator.PublishRequest(
                                    "pub-rps-bob", revokedMidFlight, 1L, "rust-search", 1L,
                                    "ext-rps", null, null)),
                    Status.Code.PERMISSION_DENIED);
            assertThat(provider.executeCalls.get()).isEqualTo(execBefore);
            h.useCaller(h.alphaAlice);
            ExternalPublicationOperationRecord cleanedUp = h.coordinator
                    .getOperationRecord(revokedMidFlight, "rust-search", "pub-rps-bob")
                    .orElseThrow();
            assertThat(cleanedUp.getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(cleanedUp.getFailureCode()).isEqualTo("ACCESS_REVOKED_BEFORE_DISPATCH");
            assertThat(cleanedUp.getProviderMayHoldObject()).isFalse();

            // 3. Same revocation, but recording the never-sent failure also fails: the caller
            // still gets PERMISSION_DENIED, and the write failure travels with it as suppressed.
            NodeAddress revokedCleanupFails = sourceAddress("tenant-alpha", "doc-revoked-cleanup-fails");
            h.saveSourceDocument("save-rcf-1", revokedCleanupFails, 0L, "Shared initially",
                    "alice", "bob");
            afterPreRegister.set(() -> {
                h.useCaller(h.alphaAlice);
                h.saveSourceDocument("save-rcf-2", revokedCleanupFails, 1L, "Bob demoted",
                        List.of("alice"), List.of("bob"));
                h.useCaller(h.alphaBob);
                failNotSentWrite.set(true);
            });
            h.useCaller(h.alphaBob);
            assertThatThrownBy(() -> interceptedCoordinator.publish(
                            new ExternalPublicationCoordinator.PublishRequest(
                                    "pub-rcf-bob", revokedCleanupFails, 1L, "rust-search", 1L,
                                    "ext-rcf", null, null)))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, refusal -> {
                        assertThat(refusal.getStatus().getCode())
                                .isEqualTo(Status.Code.PERMISSION_DENIED);
                        assertThat(refusal.getSuppressed())
                                .singleElement()
                                .isInstanceOfSatisfying(StatusRuntimeException.class, cleanup ->
                                        assertThat(cleanup.getStatus().getCode())
                                                .isEqualTo(Status.Code.CANCELLED));
                    });
            assertThat(failNotSentWrite.get()).isFalse();
            assertThat(provider.executeCalls.get()).isEqualTo(execBefore);
        }
    }

    @Test
    void endpointUnavailabilityRecordsPendingUnresolvedWithoutFalseConfirmation(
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
            NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-unavail");
            h.saveSourceDocument("save-unavail", sourceAddr, 0L, "Outage Doc", "alice");

            provider.nextExecuteBehavior = ctx -> {
                throw Status.UNAVAILABLE
                        .withDescription("Connection refused: search-v1.internal:9443")
                        .asRuntimeException();
            };

            ExternalPublicationCoordinator.OperationResult outageResult = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-outage", sourceAddr, 1L, "rust-search", 1L, "ext-outage", null, null));

            assertThat(outageResult.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
            assertThat(outageResult.operation().getPendingPhase())
                    .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY);
            assertThat(outageResult.currentLink()).isEmpty();
            assertThat(h.coordinator.listActiveExternalLinks("tenant-alpha", "rust-search"))
                    .isEmpty();

            // Retry with exact same operation key after endpoint recovers succeeds cleanly!
            ExternalPublicationCoordinator.OperationResult recovered = h.coordinator.publish(
                    new ExternalPublicationCoordinator.PublishRequest(
                            "op-outage", sourceAddr, 1L, "rust-search", 1L, "ext-outage", null, null));
            assertThat(recovered.operation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
            assertThat(recovered.operation().getAttemptsCount()).isEqualTo(2);
            assertThat(recovered.currentLink()).isPresent();
        }
    }
}
