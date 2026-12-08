package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.CredentialBinding;
import ai.protomolt.proto.authz.grpc.CallerContexts;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.HealthProbe;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.EnvProfileCredentialResolver;
import ai.protomolt.proto.receipt.Completeness;
import ai.protomolt.proto.receipt.CompletenessStatus;
import ai.protomolt.proto.receipt.KeyState;
import ai.protomolt.proto.receipt.RecordKeys;
import ai.protomolt.proto.receipt.RecordSigner;
import ai.protomolt.proto.receipt.SignatureAlgorithm;
import ai.protomolt.proto.receipt.SignedWorkRecord;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustedIssuer;
import ai.protomolt.proto.receipt.TrustedKey;
import ai.protomolt.proto.receipt.WorkRecord;
import ai.protomolt.proto.repo.accession.AccessionGrpcService;
import ai.protomolt.proto.repo.accession.DocumentDeletes;
import ai.protomolt.proto.repo.accession.DocumentLists;
import ai.protomolt.proto.repo.accession.DocumentPurges;
import ai.protomolt.proto.repo.accession.DocumentReads;
import ai.protomolt.proto.repo.accession.DocumentSaves;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.blob.s3.S3BlobStore;
import ai.protomolt.proto.repo.catalog.CatalogConfig;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProcessingIdentity;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparation;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalServingVisibility;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.ManagedSearchIdentity;
import ai.protomolt.proto.repo.spi.PurgeAuthorization;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryCredentialBinding;
import ai.protomolt.proto.repo.stack.BlobStoreStack;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.ParseStatus;
import ai.protomolt.proto.repo.v1.ParserResult;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.repo.v1.PublicationSchemaCondition;
import ai.protomolt.proto.repo.v1.RepositorySchemaAsset;
import ai.protomolt.proto.repo.v1.SchemaCompilationOrigin;
import ai.protomolt.proto.repo.v1.SchemaCompilationProvenance;
import ai.protomolt.proto.repo.v1.SchemaCompilerEvidence;
import ai.protomolt.proto.repo.v1.SchemaToolIdentity;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.StackRecord;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.repo.v2.WriterCredential;
import ai.protomolt.proto.repo.v2.WriterGrant;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Int64Value;
import com.google.protobuf.Timestamp;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;

/**
 * End-to-end public-path integration tests for versioned
 * {@link ExternalSystemBinding} configurations, {@link ExternalLink} publication receipts,
 * provider receipt verification, reconciliation, monotonic fencing, authorization,
 * tombstone/purge retention, and coordinator restart recovery over real PostgreSQL,
 * LocalStack S3, {@link GitSchemaRegistryStore}, and {@link FileSystemServiceProfileRepository}.
 */
class ExternalPublicationIT {

    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:19-alpine");
    private static final LocalStackContainer S3 =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");
    private static final String BUCKET = "repo-external-publication-it";
    private static final String ISSUER = "test-issuer";
    private static final String SECRET_TOKEN_V1 = "SUPER_SECRET_BEARER_TOKEN_V1_NEVER_PERSIST";
    private static final String SECRET_TOKEN_V2 = "SUPER_SECRET_BEARER_TOKEN_V2_NEVER_PERSIST";
    private static final String SHA_NLP_IN = "11".repeat(32);
    private static final String SHA_NLP_OUT = "22".repeat(32);
    private static final String SHA_NLP_RCPT = "33".repeat(32);
    private static final String SHA_GEN = "44".repeat(32);
    private static final String SHA_MANIFEST = "55".repeat(32);

    private static final AtomicInteger DB_COUNTER = new AtomicInteger();
    private static S3Client s3Client;

    private static synchronized void ensureContainersStarted() {
        if (s3Client != null) {
            return;
        }
        POSTGRES.start();
        S3.start();
        s3Client = S3Client.builder()
                .endpointOverride(URI.create(S3.getEndpoint().toString()))
                .region(Region.of(S3.getRegion()))
                .forcePathStyle(true)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(S3.getAccessKey(), S3.getSecretKey())))
                .httpClient(UrlConnectionHttpClient.create())
                .build();
        s3Client.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
    }

    @Test
    void credentialRotationPreservesLostReplyReconciliationAndServingRefresh(@TempDir Path tempDir)
            throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
                assertThat(query.auth().resolvedHeaders().get(SimulatedManagedSearchProvider.AUTHORIZATION_KEY))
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
    void publicationCapacityReservesRoomForPurgeCleanup(@TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
            store.updateLedgerWithCas(
                    new ExternalLedgerStore.LedgerTarget(ledgerAddress, source, "rust-search"),
                    LedgerAccess.keep(), "seed-capacity",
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
    void successfulPublicationSeparatesNlpReceiptAcceptancePublicationAndServingVisibilityWithoutMutatingSource(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void rejectedPublicationRecordsFailedOutcomeWithoutActiveExternalLink(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void publishingAnOlderRevisionDoesNotRestoreAccessTheCurrentRevisionRevoked(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void aPurgeKeepsTheAccessTheSourceHadWhenItWasPreparedNotWhenItWasLastPublished(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void readingASourceIsNotEnoughToPublishItOrPrepareItsPurge(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void aPublicationThatSettlesAfterThePurgeWasPreparedKeepsThePreparedAccess(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void preDispatchSourceRecheckFailsCleanlyWithoutSendingToProvider(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void aRejectedRetryAfterALostReplyKeepsTheObjectADeletionTarget(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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

    @Test
    void aRevocationBeforeTheSourceWasDeletedStillHoldsForItsPublications(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void anOlderBindingRevisionIsNotSentForAnObjectANewerRevisionHoldsAtTheSamePlace(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void aWriterDemotedToReaderCannotDeleteThePublicationsOfTheDeletedSource(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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

    @Test
    void aPurgeIsRefusedWhileTheSourceDocumentStillExists(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void aProviderRefusalFailsThePublicationInsteadOfLeavingItPendingForever(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void anOlderRevisionIsNotPublishedOnceTheSourceIsTombstoned(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void aBindingSaveReplaysItsCommittedEndpointAfterTheServiceProfileMoves(@TempDir Path tempDir) throws Exception {
        try (Harness h = Harness.boot(tempDir, new SimulatedManagedSearchProvider())) {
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
        try (Harness h = Harness.boot(tempDir, new SimulatedManagedSearchProvider())) {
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
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void aBindingRevisionCannotChangeTheRetentionPolicyItsLedgersWereWrittenUnder(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void lostReplyReconcilesToConfirmedOrFailedWithoutDuplicateProviderExecution(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void nothingIsSentOrQueriedOnceTheBindingsProfileResolvesToADifferentEndpoint(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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

    @Test
    void retryingAFencedOperationWithAnUnknownOutcomeKeepsItReconcilable(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void bindingRotationAndRetirementPreserveHistoricalSnapshotAndExcludeAllSecrets(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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

    @Test
    void endpointUnavailabilityRecordsPendingUnresolvedWithoutFalseConfirmation(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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

    @Test
    void crossAccountAndUnauthorizedDocumentAclCallersAreRefused(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void tombstoneDeletionAndRevisionZeroPurgeFenceStaleRetriesAndHonorRetentionPolicies(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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
    void coordinatorRestartReloadsDurablePendingOperationsAndReconcilesCleanly(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        NodeAddress sourceAddr = sourceAddress("tenant-alpha", "doc-restart");

        String savedJdbcUrl;
        String savedStackId;
        String savedPrefix;
        CallerIdentity savedAlice;
        CallerIdentity savedBob;
        CallerIdentity savedMallory;

        try (Harness firstHost = Harness.boot(tempDir, provider)) {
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
        try (Harness restartedHost = Harness.restart(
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
    void transplantedOrUnboundSignedWorkRecordIsRefusedWithoutConfirmingExternalLink(
            @TempDir Path tempDir) throws Exception {
        SimulatedManagedSearchProvider provider = new SimulatedManagedSearchProvider();
        try (Harness h = Harness.boot(tempDir, provider)) {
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

    private static NodeAddress sourceAddress(String accountId, String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId("intake:" + accountId)
                .setGraphAddressId("ds-1")
                .setDocId(docId)
                .build();
    }

    /** Refused because the purge ID was never prepared, not by some other precondition. */
    private static void assertRefusedAsUnprepared(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class, ex -> {
                    assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                    assertThat(ex.getStatus().getDescription()).contains("was not prepared");
                });
    }

    /** Refused by the moved-endpoint check itself, not by some other precondition. */
    private static void assertRefusedAsMoved(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class, ex -> {
                    assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                    assertThat(ex.getStatus().getDescription())
                            .contains("nothing is sent to a different endpoint");
                });
    }

    private static void assertGrpcCode( Runnable action, Status.Code expectedCode) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(
                        StatusRuntimeException.class,
                        ex -> assertThat(ex.getStatus().getCode()).isEqualTo(expectedCode));
    }

    private static ServiceProfile serviceProfile(
            String profileName,
            String endpointName,
            String host,
            int port,
            Transport transport,
            String credentialRef) {
        String fp = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        return ServiceProfile.newBuilder()
                .setName(profileName)
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName(endpointName)
                        .setHost(host)
                        .setPort(port)
                        .setTransport(transport)
                        .setCredentialRef(credentialRef)
                        .build())
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef("registry://descriptors/" + profileName)
                        .setDescriptorFingerprint(fp)
                        .setDescriptorArtifactRef(fp)
                        .build())
                .setHealthProbe(HealthProbe.newBuilder()
                        .setMethod("grpc.health.v1.Health/Check")
                        .setService("protomolt.search.v1.ManagedSearchService")
                        .setTimeout(Duration.newBuilder().setSeconds(2).build())
                        .setEnabled(true)
                        .build())
                .addMethodPolicies(MethodPolicy.newBuilder()
                        .setMethod("protomolt.search.v1.ManagedSearchService/Publish")
                        .addOperation(Operation.OPERATION_MUTATING)
                        .addOperation(Operation.OPERATION_IDEMPOTENT)
                        .setDeadline(Duration.newBuilder().setSeconds(5).build())
                        .setMaxAttempts(2)
                        .build())
                .setDescription("External system profile " + profileName)
                .build();
    }

    private record CallerIdentity(
            Caller caller,
            AuthenticatedCaller authenticated,
            RepositoryCaller repoCaller,
            boolean purgeAdmin) {
    }

    /**
     * Full repository + config-lane + service-profile + signed-receipt integration harness.
     */
    private static final class Harness implements AutoCloseable {
        final String jdbcUrl;
        final String stackId;
        final String s3Prefix;
        final PostgresCatalog catalog;
        final GitSchemaRegistryStore gitRegistry;
        final FileSystemServiceProfileRepository profileRepo;
        final Server server;
        final ManagedChannel channel;
        final DocumentServiceGrpc.DocumentServiceBlockingStub stub;
        final ExternalBindingStore bindingStore;
        final ExternalPublicationCoordinator coordinator;

        final CallerIdentity alphaAlice;
        final CallerIdentity alphaBob;
        final CallerIdentity betaMallory;
        private final AtomicReference<CallerIdentity> activeCaller;

        private Harness(
                String jdbcUrl,
                String stackId,
                String s3Prefix,
                PostgresCatalog catalog,
                GitSchemaRegistryStore gitRegistry,
                FileSystemServiceProfileRepository profileRepo,
                Server server,
                ManagedChannel channel,
                ExternalBindingStore bindingStore,
                ExternalPublicationCoordinator coordinator,
                CallerIdentity alphaAlice,
                CallerIdentity alphaBob,
                CallerIdentity betaMallory,
                AtomicReference<CallerIdentity> activeCaller) {
            this.jdbcUrl = jdbcUrl;
            this.stackId = stackId;
            this.s3Prefix = s3Prefix;
            this.catalog = catalog;
            this.gitRegistry = gitRegistry;
            this.profileRepo = profileRepo;
            this.server = server;
            this.channel = channel;
            this.stub = DocumentServiceGrpc.newBlockingStub(channel);
            this.bindingStore = bindingStore;
            this.coordinator = coordinator;
            this.alphaAlice = alphaAlice;
            this.alphaBob = alphaBob;
            this.betaMallory = betaMallory;
            this.activeCaller = activeCaller;
        }

        static Harness boot(Path tempDir, SimulatedManagedSearchProvider provider) throws Exception {
            ensureContainersStarted();
            String dbName = "ext_pub_" + DB_COUNTER.incrementAndGet() + "_" + System.nanoTime();
            try (var conn = DriverManager.getConnection(
                    POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
                conn.createStatement().execute("CREATE DATABASE " + dbName);
            }
            String jdbcUrl = replaceDatabaseInJdbcUrl(POSTGRES.getJdbcUrl(), dbName);
            PostgresCatalog catalog = new PostgresCatalog(
                    new CatalogConfig(jdbcUrl, POSTGRES.getUsername(), POSTGRES.getPassword(), 8));
            String s3Prefix = "ext-it/" + UUID.randomUUID();
            String stackId = catalog.registerStack(StackRecord.newBuilder()
                    .setStackId("stack-" + UUID.randomUUID())
                    .setProvider("s3")
                    .setEndpoint(S3.getEndpoint().toString())
                    .setNamespace(BUCKET + "/" + s3Prefix)
                    .build());

            CallerIdentity alice = provisionCaller(catalog, "tenant-alpha", "alice", true);
            CallerIdentity bob = provisionCaller(catalog, "tenant-alpha", "bob", false);
            CallerIdentity mallory = provisionCaller(catalog, "tenant-beta", "mallory", false);

            Path gitDir = tempDir.resolve("git-config-lane");
            GitSchemaRegistryStore gitRegistry = GitSchemaRegistryStore.builder()
                    .repositoryDir(gitDir)
                    .build();
            ExternalPublicationProtoSources.registerInConfigStore(gitRegistry);

            Path profilesDir = tempDir.resolve("service-profiles");
            FileSystemServiceProfileRepository profileRepo =
                    new FileSystemServiceProfileRepository(profilesDir);
            profileRepo.save(serviceProfile(
                    "search-profile-v1",
                    "ingest",
                    "search-v1.internal",
                    9443,
                    Transport.TRANSPORT_TLS,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"));
            profileRepo.save(serviceProfile(
                    "search-profile-v2",
                    "ingest-tls",
                    "search-v2.internal",
                    9444,
                    Transport.TRANSPORT_TLS,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2"));

            return wireRuntime(
                    jdbcUrl,
                    stackId,
                    s3Prefix,
                    catalog,
                    gitRegistry,
                    profileRepo,
                    alice,
                    bob,
                    mallory,
                    provider);
        }

        static Harness restart(
                Path tempDir,
                String jdbcUrl,
                String stackId,
                String s3Prefix,
                CallerIdentity alice,
                CallerIdentity bob,
                CallerIdentity mallory,
                SimulatedManagedSearchProvider provider) throws IOException {
            PostgresCatalog catalog = new PostgresCatalog(
                    new CatalogConfig(jdbcUrl, POSTGRES.getUsername(), POSTGRES.getPassword(), 8));
            GitSchemaRegistryStore gitRegistry = GitSchemaRegistryStore.builder()
                    .repositoryDir(tempDir.resolve("git-config-lane"))
                    .build();
            FileSystemServiceProfileRepository profileRepo =
                    new FileSystemServiceProfileRepository(tempDir.resolve("service-profiles"));
            return wireRuntime(
                    jdbcUrl,
                    stackId,
                    s3Prefix,
                    catalog,
                    gitRegistry,
                    profileRepo,
                    alice,
                    bob,
                    mallory,
                    provider);
        }

        private static Harness wireRuntime(
                String jdbcUrl,
                String stackId,
                String s3Prefix,
                PostgresCatalog catalog,
                GitSchemaRegistryStore gitRegistry,
                FileSystemServiceProfileRepository profileRepo,
                CallerIdentity alice,
                CallerIdentity bob,
                CallerIdentity mallory,
                SimulatedManagedSearchProvider provider) throws IOException {
            Clock clock = Clock.fixed(Instant.parse("2026-11-14T04:00:00Z"), ZoneOffset.UTC);
            BlobStoreStack stack = new BlobStoreStack(
                    stackId, new S3BlobStore(s3Client), BUCKET, s3Prefix);
            DocumentSaves.Drives drives = new DocumentSaves.Drives("default", Map.of("default", stack));
            DocumentSchemaAdmission.Resolver schemaResolver =
                    ExternalPublicationSchemas.compose(int64PayloadResolver());
            DocumentSaves saves = new DocumentSaves(
                    catalog,
                    drives,
                    schemaResolver,
                    DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS,
                    bytes -> () -> {},
                    clock);
            DocumentReads reads = new DocumentReads(
                    catalog,
                    drives,
                    DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS,
                    bytes -> () -> {});
            DocumentDeletes deletes = new DocumentDeletes(catalog, clock);
            DocumentLists lists = new DocumentLists(catalog);

            AtomicReference<CallerIdentity> activeCaller = new AtomicReference<>(alice);
            Map<String, CallerIdentity> byName = Map.of(
                    alice.caller().name(), alice,
                    bob.caller().name(), bob,
                    mallory.caller().name(), mallory);

            DocumentPurges purges = new DocumentPurges(
                    catalog,
                    drives,
                    (boundCaller, accountId) -> {
                        CallerIdentity id = byName.get(boundCaller.principalName());
                        boolean allowed = id != null
                                && id.purgeAdmin()
                                && boundCaller.accountIds().contains(accountId);
                        return new PurgeAuthorization.Decision(allowed, allowed);
                    },
                    clock);

            AccessionGrpcService grpcService = new AccessionGrpcService(
                    saves,
                    reads,
                    deletes,
                    lists,
                    purges,
                    authenticated -> byName.get(authenticated.caller().name()).repoCaller());

            String serverName = "ext-pub-it-" + UUID.randomUUID();
            Server server = InProcessServerBuilder.forName(serverName)
                    .directExecutor()
                    .addService(ServerInterceptors.intercept(grpcService,
                            new ai.protomolt.proto.repo.accession.ExternalRecordAuthority(), new ServerInterceptor() {
                        @Override
                        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                                ServerCall<ReqT, RespT> call,
                                Metadata headers,
                                ServerCallHandler<ReqT, RespT> next) {
                            CallerIdentity current = activeCaller.get();
                            return Contexts.interceptCall(
                                    io.grpc.Context.current()
                                            .withValue(CallerContexts.CALLER, current.caller())
                                            .withValue(
                                                    CallerContexts.AUTHENTICATED_CALLER,
                                                    current.authenticated()),
                                    call,
                                    headers,
                                    next);
                        }
                    }))
                    .build()
                    .start();
            ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
                    .directExecutor()
                    .build();

            Map<String, String> secretEnv = Map.of(
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1", SECRET_TOKEN_V1,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2", SECRET_TOKEN_V2);
            EnvProfileCredentialResolver credentialResolver = new EnvProfileCredentialResolver(
                    Set.of(
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v1",
                                    "ingest",
                                    "search-v1.internal",
                                    9443,
                                    Transport.TRANSPORT_TLS,
                                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"),
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v1", "ingest", "search-v1.internal", 9443,
                                    Transport.TRANSPORT_TLS, "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2"),
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v1",
                                    "ingest",
                                    "decommissioned-host.internal",
                                    9999,
                                    Transport.TRANSPORT_TLS,
                                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"),
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v2",
                                    "ingest-tls",
                                    "search-v2.internal",
                                    9444,
                                    Transport.TRANSPORT_TLS,
                                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2")),
                    secretEnv::get);

            ExternalBindingStore bindingStore = new ExternalBindingStore(
                    channel, profileRepo, credentialResolver, gitRegistry, "default",
                    alice.repoCaller().identities(), clock);
            ExternalProviderVerifier verifier = new ExternalProviderVerifier(
                    provider.trustSnapshot, true);
            ExternalPublicationCoordinator coordinator = new ExternalPublicationCoordinator(
                    channel, bindingStore, provider, verifier, "default",
                    () -> activeCaller.get().repoCaller(), clock);

            return new Harness(
                    jdbcUrl,
                    stackId,
                    s3Prefix,
                    catalog,
                    gitRegistry,
                    profileRepo,
                    server,
                    channel,
                    bindingStore,
                    coordinator,
                    alice,
                    bob,
                    mallory,
                    activeCaller);
        }

        void useCaller(CallerIdentity identity) {
            activeCaller.set(identity);
        }

        ExternalSystemBinding saveActiveBinding(
                String accountId,
                String bindingId,
                String profileId,
                String endpointId,
                String dataset,
                String namespace,
                ExternalRetentionPolicy retentionPolicy,
                String operationId) {
            return bindingStore.saveBinding(new ExternalBindingStore.BindingSpec(
                    accountId,
                    bindingId,
                    "protomolt-managed-search",
                    profileId,
                    endpointId,
                    dataset,
                    namespace,
                    "managed-search/v1",
                    retentionPolicy,
                    ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_MANAGED_SEARCH,
                    Map.of("environment", "integration-test"),
                    operationId));
        }

        void saveSourceDocument(
                String operationId,
                NodeAddress address,
                long expectedRevision,
                String title,
                String... permittedPrincipals) {
            saveSourceDocument(operationId, address, expectedRevision, title,
                    List.of(permittedPrincipals), List.of());
        }

        /** Saves a source document that {@code writers} may read and write and {@code readers} may only read. */
        void saveSourceDocument(
                String operationId,
                NodeAddress address,
                long expectedRevision,
                String title,
                List<String> writers,
                List<String> readers) {
            DocumentSecurity.Builder sec = DocumentSecurity.newBuilder();
            for (String p : writers) {
                sec.addPermissions(AccessRule.newBuilder()
                        .setIdentityType("service")
                        .setIdentity(p)
                        .setAccess(Access.ACCESS_READ));
                sec.addPermissions(AccessRule.newBuilder()
                        .setIdentityType("service")
                        .setIdentity(p)
                        .setAccess(Access.ACCESS_WRITE));
            }
            for (String p : readers) {
                sec.addPermissions(AccessRule.newBuilder()
                        .setIdentityType("service")
                        .setIdentity(p)
                        .setAccess(Access.ACCESS_READ));
            }
            byte[] rawBytes = ("payload of " + title).getBytes(StandardCharsets.UTF_8);
            Document doc = Document.newBuilder()
                    .setDocId(address.getDocId())
                    .setOwnership(OwnershipContext.newBuilder()
                            .setAccountId(address.getAccountId())
                            .setDatasourceId("ds-1")
                            .setSecurity(sec.build()))
                    .setSearchMetadata(SearchMetadata.newBuilder()
                            .setTitle(title)
                            .setBody("searchable body of " + title))
                    .setStructuredData(Any.pack(Int64Value.of(42L)))
                    .setBlobBag(BlobBag.newBuilder()
                            .setBlob(Blob.newBuilder()
                                    .setBlobId("b1")
                                    .setSizeBytes(rawBytes.length)
                                    .setData(ByteString.copyFrom(rawBytes))))
                    .putParserResults("tika", ParserResult.newBuilder()
                            .setParserName("tika")
                            .setParserVersion("2.9")
                            .setStatus(ParseStatus.PARSE_STATUS_OK)
                            .build())
                    .build();

            ExpectedRevision expected = expectedRevision == 0L
                    ? ExpectedRevision.newBuilder().setNone(true).build()
                    : ExpectedRevision.newBuilder().setRevision(expectedRevision).build();

            stub.saveDocument(SaveDocumentRequest.newBuilder()
                    .setOperationId(operationId)
                    .setTarget(DocumentTarget.newBuilder().setAddress(address))
                    .setExpected(expected)
                    .setDocument(doc)
                    .addWrites(PartWrite.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_CORE))
                            .setAction(WriteAction.WRITE_ACTION_PUT))
                    .addWrites(PartWrite.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_BLOBS))
                            .setAction(WriteAction.WRITE_ACTION_PUT))
                    .addWrites(PartWrite.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_PARSED))
                            .setAction(WriteAction.WRITE_ACTION_PUT))
                    .setDrive("default")
                    .setOwner(SaveOwner.newBuilder()
                            .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-1")))
                    .build());
        }

        private static CallerIdentity provisionCaller(
                PostgresCatalog catalog,
                String accountId,
                String principalName,
                boolean purgeAdmin) {
            UUID credId = UUID.randomUUID();
            catalog.registerCredential(ISSUER, credId, principalName);
            installIntakeGrant(catalog, accountId, credId, "ds-1");
            installIntakeGrant(
                    catalog,
                    accountId,
                    credId,
                    ExternalPublicationCoordinates.DEFAULT_BINDINGS_DATASOURCE_ID);
            installIntakeGrant(
                    catalog,
                    accountId,
                    credId,
                    ExternalPublicationCoordinates.DEFAULT_PUBLICATIONS_DATASOURCE_ID);

            Caller caller = Caller.scoped(principalName, Set.of());
            AuthenticatedCaller authenticated = new AuthenticatedCaller(
                    caller, Optional.of(new CredentialBinding(ISSUER, credId, 1L)));
            RepositoryCaller repoCaller = new RepositoryCaller(
                    principalName,
                    false,
                    Set.of(accountId),
                    Set.of(Principal.newBuilder()
                            .setIdentityType("service")
                            .setIdentity(principalName)
                            .build()),
                    Optional.of(new RepositoryCredentialBinding(ISSUER, credId, 1L)));
            return new CallerIdentity(caller, authenticated, repoCaller, purgeAdmin);
        }

        private static void installIntakeGrant(
                PostgresCatalog catalog, String accountId, UUID credId, String datasourceId) {
            catalog.installGrant(WriterGrant.newBuilder()
                    .setGrantId("grant-" + datasourceId + "-" + UUID.randomUUID())
                    .setAccountId(accountId)
                    .setCredential(WriterCredential.newBuilder()
                            .setIssuer(ISSUER)
                            .setCredentialId(credId.toString()))
                    .setIntake(IntakeOrigin.newBuilder().setDatasourceId(datasourceId))
                    .setAllowCreate(true)
                    .build());
        }

        private static DocumentSchemaAdmission.Resolver int64PayloadResolver() {
            String int64Url = "type.googleapis.com/" + Int64Value.getDescriptor().getFullName();
            var closure = DescriptorFingerprints.closure(Int64Value.getDescriptor());
            ByteString bytes = closure.toByteString();
            RepositorySchemaAsset metadata = RepositorySchemaAsset.newBuilder()
                    .setTypeUrl(int64Url)
                    .setArtifactSha256(ExternalOperationKeys.sha256Hex(bytes.toByteArray()))
                    .setSchema(PublicationSchemaCondition.newBuilder()
                            .setTypeName(Int64Value.getDescriptor().getFullName())
                            .setDescriptorFingerprint(DescriptorFingerprints.fingerprint(closure)))
                    .setCompilation(SchemaCompilationProvenance.newBuilder()
                            .setOrigin(SchemaCompilationOrigin.SCHEMA_COMPILATION_ORIGIN_IMPORTED_DESCRIPTOR)
                            .setEvidence(SchemaCompilerEvidence.SCHEMA_COMPILER_EVIDENCE_UNKNOWN)
                            .setUnknownCompilerReason("well-known type compiled into protobuf-java")
                            .setAdmissionRuntime(SchemaToolIdentity.newBuilder()
                                    .setName("protobuf-java")
                                    .setVersion("test")))
                    .build();
            DocumentSchemaAdmission.Definition def =
                    new DocumentSchemaAdmission.Definition(metadata, bytes, Optional.empty());
            return selection -> int64Url.equals(selection.typeUrl()) ? def : null;
        }

        private static String replaceDatabaseInJdbcUrl(String baseJdbcUrl, String dbName) {
            int qIndex = baseJdbcUrl.indexOf('?');
            String withoutQuery = qIndex >= 0 ? baseJdbcUrl.substring(0, qIndex) : baseJdbcUrl;
            String query = qIndex >= 0 ? baseJdbcUrl.substring(qIndex) : "";
            int lastSlash = withoutQuery.lastIndexOf('/');
            return withoutQuery.substring(0, lastSlash + 1) + dbName + query;
        }

        @Override
        public void close() {
            channel.shutdownNow();
            server.shutdownNow();
            gitRegistry.close();
            catalog.close();
        }
    }

    /**
     * Stateful simulated managed-search provider issuing Ed25519-signed {@link SignedWorkRecord}
     * receipts and modeling distinct acceptance, catalog publication, serving visibility,
     * rejections, and lost replies.
     */
    private static final class SimulatedManagedSearchProvider implements ExternalProviderGateway {
        private static final Metadata.Key<String> AUTHORIZATION_KEY =
                Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
        private static final Timestamp VERIFIED_TIME =
                Timestamp.newBuilder().setSeconds(1_794_628_800L).build();

        final TrustSnapshot trustSnapshot;
        private final RecordSigner receiptSigner;
        private final AtomicLong seqCounter = new AtomicLong(100L);
        private final AtomicLong epochCounter = new AtomicLong(10L);
        final AtomicInteger executeCalls = new AtomicInteger();
        final AtomicInteger statusCalls = new AtomicInteger();
        final AtomicReference<String> lastAuthorizationHeader = new AtomicReference<>();
        final Map<String, ExternalProviderEvidence> recordedByOperation = new ConcurrentHashMap<>();
        final Map<String, ProviderCallRequest> requestByOperation = new ConcurrentHashMap<>();
        volatile Function<ProviderCallRequest, ProviderCallResult> nextExecuteBehavior;
        volatile Function<ProviderStatusQuery, ProviderStatusResult> nextStatusBehavior;

        SimulatedManagedSearchProvider() {
            KeyPair pair = RecordKeys.generate();
            this.receiptSigner = new RecordSigner("provider-key-1", pair.getPrivate());
            this.trustSnapshot = TrustSnapshot.newBuilder()
                    .addIssuers(TrustedIssuer.newBuilder()
                            .setIssuer("managed-search-provider")
                            .addSubjectKinds("workflow-run")
                            .addKeys(TrustedKey.newBuilder()
                                    .setKeyId("provider-key-1")
                                    .setAlgorithm(SignatureAlgorithm.SIGNATURE_ALGORITHM_ED25519)
                                    .setPublicKey(ByteString.copyFrom(
                                            RecordKeys.rawPublicKey(pair.getPublic())))
                                    .setState(KeyState.KEY_STATE_ACTIVE)))
                    .build();
        }

        @Override
        public ProviderCallResult execute(ProviderCallRequest context) {
            executeCalls.incrementAndGet();
            requestByOperation.put(context.operationId(), context);
            String authHeader = context.auth().resolvedHeaders().get(AUTHORIZATION_KEY);
            if (authHeader == null || !authHeader.startsWith("Bearer ")) {
                throw Status.UNAUTHENTICATED
                        .withDescription("Missing outbound Bearer credential header")
                        .asRuntimeException();
            }
            lastAuthorizationHeader.set(authHeader);

            Function<ProviderCallRequest, ProviderCallResult> custom = nextExecuteBehavior;
            if (custom != null) {
                nextExecuteBehavior = null;
                return custom.apply(context);
            }

            return switch (context.intent().getAction()) {
                case EXTERNAL_PUBLICATION_ACTION_PUBLISH -> {
                    long seq = seqCounter.incrementAndGet();
                    long epoch = epochCounter.incrementAndGet();
                    ExternalProviderEvidence evidence = buildPublishedEvidence(
                            context, 1L, seq, epoch, SHA_MANIFEST,
                            ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN);
                    recordedByOperation.put(context.operationId(), evidence);
                    yield new ProviderCallResult.Receipt(evidence);
                }
                case EXTERNAL_PUBLICATION_ACTION_DELETE -> {
                    ExternalProviderEvidence delEvidence = buildDeletedEvidence(context);
                    recordedByOperation.put(context.operationId(), delEvidence);
                    yield new ProviderCallResult.Receipt(delEvidence);
                }
                default -> throw new IllegalStateException("Unexpected action");
            };
        }

        @Override
        public ProviderStatusResult queryStatus(ProviderStatusQuery query) {
            statusCalls.incrementAndGet();
            String authHeader = query.auth().resolvedHeaders().get(AUTHORIZATION_KEY);
            if (authHeader == null || !authHeader.startsWith("Bearer ")) {
                throw Status.UNAUTHENTICATED
                        .withDescription("Missing outbound Bearer credential header")
                        .asRuntimeException();
            }
            Function<ProviderStatusQuery, ProviderStatusResult> customStatus = nextStatusBehavior;
            if (customStatus != null) {
                nextStatusBehavior = null;
                return customStatus.apply(query);
            }
            ExternalProviderEvidence recorded = recordedByOperation.get(query.operationId());
            if (recorded == null) {
                return new ProviderStatusResult.NoRecordedOutcome(
                        "Operation not yet observed by provider");
            }
            return new ProviderStatusResult.Receipt(recorded);
        }

        ProviderCallResult acceptOnly(
                ProviderCallRequest ctx, long acceptedVer, long acceptedSeq) {
            requestByOperation.put(ctx.operationId(), ctx);
            ByteString docKey = ByteString.copyFrom(ExternalPublicationCoordinates.logicalSourceKey(
                    ctx.intent().getSourceAddress()));
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_ACCEPTED_ONLY)
                    .setManagedSearch(ManagedSearchIdentity.newBuilder()
                            .setHistoryId(ByteString.copyFrom(new byte[16]))
                            .setDocumentKey(docKey)
                            .setIndexKey(ByteString.copyFromUtf8(ctx.auth().binding().getDataset()))
                            .setAcceptedVersion(acceptedVer)
                            .setAcceptedSequence(acceptedSeq)
                            .setServingVisibility(
                                    ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN))
                    .build();
            ExternalProviderEvidence evidence = signEvidence(ctx, unsigned);
            recordedByOperation.put(ctx.operationId(), evidence);
            return new ProviderCallResult.Receipt(evidence);
        }

        void commitCatalogPublication(
                String operationId, long catalogEpoch, String afterManifestSha256) {
            ProviderCallRequest ctx = requestByOperation.get(operationId);
            ExternalProviderEvidence current = recordedByOperation.get(operationId);
            ExternalProviderEvidence promotedUnsigned = current.toBuilder()
                    .setProviderReceiptId("rcpt-" + UUID.randomUUID())
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setExternalVersion("epoch-" + catalogEpoch)
                    .setManagedSearch(current.getManagedSearch().toBuilder()
                            .setPublishedCatalogEpoch(catalogEpoch)
                            .setAfterManifestSha256(afterManifestSha256))
                    .build();
            recordedByOperation.put(operationId, signEvidence(ctx, promotedUnsigned));
        }

        void markServingVisible(String operationId, ExternalServingVisibility visibility) {
            ExternalProviderEvidence current = recordedByOperation.get(operationId);
            ExternalProviderEvidence updated = current.toBuilder()
                    .setManagedSearch(current.getManagedSearch().toBuilder()
                            .setServingVisibility(visibility))
                    .build();
            recordedByOperation.put(operationId, updated);
        }

        void recordPublishedSilently(
                ProviderCallRequest ctx,
                long acceptedVer,
                long acceptedSeq,
                long epoch,
                String manifestSha) {
            requestByOperation.put(ctx.operationId(), ctx);
            recordedByOperation.put(
                    ctx.operationId(),
                    buildPublishedEvidence(
                            ctx,
                            acceptedVer,
                            acceptedSeq,
                            epoch,
                            manifestSha,
                            ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN));
        }

        void recordRejectedSilently(ProviderCallRequest ctx, String code) {
            requestByOperation.put(ctx.operationId(), ctx);
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_REJECTED)
                    .setDiagnosticCode(code)
                    .build();
            recordedByOperation.put(ctx.operationId(), signEvidence(ctx, unsigned));
        }

        ProviderCallResult rejected(
                ProviderCallRequest ctx, String code, String reason) {
            requestByOperation.put(ctx.operationId(), ctx);
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_REJECTED)
                    .setDiagnosticCode(code)
                    .build();
            ExternalProviderEvidence rej = signEvidence(ctx, unsigned);
            recordedByOperation.put(ctx.operationId(), rej);
            return new ProviderCallResult.Receipt(rej);
        }

        ExternalProviderEvidence unsignedPublishedEvidence(
                ProviderCallRequest ctx,
                long acceptedVer,
                long acceptedSeq,
                long epoch,
                String manifestSha) {
            ByteString docKey = ByteString.copyFrom(ExternalPublicationCoordinates.logicalSourceKey(
                    ctx.intent().getSourceAddress()));
            return unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setExternalVersion("epoch-" + epoch)
                    .setManagedSearch(ManagedSearchIdentity.newBuilder()
                            .setHistoryId(ByteString.copyFrom(new byte[16]))
                            .setDocumentKey(docKey)
                            .setIndexKey(ByteString.copyFromUtf8(ctx.auth().binding().getDataset()))
                            .setAcceptedVersion(acceptedVer)
                            .setAcceptedSequence(acceptedSeq)
                            .setPublishedCatalogEpoch(epoch)
                            .setAfterManifestSha256(manifestSha)
                            .setServingVisibility(
                                    ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN))
                    .build();
        }

        private ExternalProviderEvidence buildPublishedEvidence(
                ProviderCallRequest ctx,
                long acceptedVer,
                long acceptedSeq,
                long epoch,
                String manifestSha,
                ExternalServingVisibility visibility) {
            ByteString docKey = ByteString.copyFrom(ExternalPublicationCoordinates.logicalSourceKey(
                    ctx.intent().getSourceAddress()));
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setExternalVersion("epoch-" + epoch)
                    .setManagedSearch(ManagedSearchIdentity.newBuilder()
                            .setHistoryId(ByteString.copyFrom(new byte[16]))
                            .setDocumentKey(docKey)
                            .setIndexKey(ByteString.copyFromUtf8(ctx.auth().binding().getDataset()))
                            .setAcceptedVersion(acceptedVer)
                            .setAcceptedSequence(acceptedSeq)
                            .setPublishedCatalogEpoch(epoch)
                            .setAfterManifestSha256(manifestSha)
                            .setServingVisibility(visibility))
                    .build();
            return signEvidence(ctx, unsigned);
        }

        private ExternalProviderEvidence buildDeletedEvidence(ProviderCallRequest ctx) {
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_DELETED)
                    .build();
            return signEvidence(ctx, unsigned);
        }

        private ExternalProviderEvidence.Builder unsignedBaseBuilder(ProviderCallRequest ctx) {
            String slugId = "rcpt-" + UUID.randomUUID();
            return ExternalProviderEvidence.newBuilder()
                    .setProvider(ctx.auth().binding().getProvider())
                    .setContractVersion(ctx.auth().binding().getContractVersion())
                    .setVerifiedServiceProfileId(ctx.auth().serviceProfile().getName())
                    .setVerifiedServiceEndpointId(ctx.auth().serviceEndpoint().getName())
                    .setCredentialBindingSha256(ctx.auth().credentialBindingSha256())
                    .setExternalObjectId(ctx.intent().getExternalObjectId())
                    .setRequestIntentSha256(ctx.intentSha256())
                    .setReceiptSha256("0".repeat(64))
                    .setProviderReceiptId(slugId)
                    .setVerifiedAt(VERIFIED_TIME);
        }

        private ExternalProviderEvidence signEvidence(
                ProviderCallRequest ctx, ExternalProviderEvidence unsigned) {
            String slugId = unsigned.getProviderReceiptId();
            Completeness completeness = Completeness.newBuilder()
                    .setStatus(CompletenessStatus.COMPLETENESS_STATUS_COMPLETE)
                    .setPolicyId("external-publication-receipt")
                    .setPolicyVersion("1.0")
                    .setPolicySha256("66".repeat(32))
                    .build();
            WorkRecord manifest = ExternalProviderVerifier.buildBoundWorkRecord(
                    new ExternalProviderVerifier.WorkRecordIssuance(
                            slugId,
                            "managed-search-provider",
                            "provider-key-1",
                            "managed-search-publication",
                            slugId,
                            VERIFIED_TIME,
                            completeness),
                    unsigned,
                    ctx.auth().binding(),
                    ctx.intentSha256());
            SignedWorkRecord signed = receiptSigner.sign(manifest);
            ByteString signedBytes = signed.toByteString();
            String receiptSha = ExternalOperationKeys.sha256Hex(signedBytes.toByteArray());
            return unsigned.toBuilder()
                    .setReceiptSha256(receiptSha)
                    .setSignedWorkRecordBytes(signedBytes)
                    .build();
        }
    }
}
