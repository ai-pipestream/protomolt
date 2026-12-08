package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.AccountBindings;
import ai.protomolt.proto.authz.grpc.ApiTokenServerInterceptor;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.HealthProbe;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinates;
import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.ListActiveExternalLinksRequest;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.ValidationMode;
import ai.protomolt.proto.repo.v2.WriteAction;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import ai.protomolt.proto.repo.v2.CatalogPageToken;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import static org.assertj.core.api.Assertions.assertThat;

/** Shared profiles, requests, and typed ledger fixtures for external publication host ITs. */
final class ExternalPublicationTestFixtures {

    private static final String SHA_INTENT = "11".repeat(32);
    private static final String SHA_CRED = "22".repeat(32);
    private static final String SHA_RECEIPT = "33".repeat(32);
    private static final Timestamp VERIFIED_AT =
            Timestamp.newBuilder().setSeconds(1_770_000_000L).build();

    private ExternalPublicationTestFixtures() {
    }

    static SaveExternalBindingRequest saveRequest(
            String accountId, String bindingId, String operationId, String namespace) {
        return SaveExternalBindingRequest.newBuilder()
                .setAccountId(accountId)
                .setOperationId(operationId)
                .setBindingId(bindingId)
                .setProvider("managed-search")
                .setServiceProfileId("search-profile-v1")
                .setServiceEndpointId("ingest")
                .setDataset("corpus-main")
                .setNamespace(namespace)
                .setContractVersion("2026-01")
                .setRetentionPolicy(ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                .setRequiredIdentityProof(ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                .build();
    }

    static void seedSourceDocument(
            DocumentServiceGrpc.DocumentServiceBlockingStub docs,
            String drive,
            String datasourceId,
            NodeAddress address,
            DocumentSecurity security) {
        docs.saveDocument(sourceSave(drive, datasourceId, address, security));
    }

    static SaveDocumentRequest sourceSave(
            String drive, String datasourceId, NodeAddress address, DocumentSecurity security) {
        Document doc = Document.newBuilder()
                .setDocId(address.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(address.getAccountId())
                        .setDatasourceId(datasourceId)
                        .setSecurity(security))
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle(address.getDocId())
                        .setBody("body of " + address.getDocId()))
                .build();
        return SaveDocumentRequest.newBuilder()
                .setOperationId("seed-src-" + address.getDocId())
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setDocument(doc)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .setDrive(drive)
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId(datasourceId)))
                .build();
    }

    static void seedConfirmedLedger(
            DocumentServiceGrpc.DocumentServiceBlockingStub docs,
            String drive,
            String publicationsDatasourceId,
            NodeAddress source,
            ExternalSystemBinding binding,
            String operationId,
            DocumentSecurity ledgerSecurity) {
        seedLedger(docs, drive, publicationsDatasourceId, source, binding, operationId,
                ledgerSecurity, true);
    }

    static void seedRetiredLedger(
            DocumentServiceGrpc.DocumentServiceBlockingStub docs,
            String drive,
            String publicationsDatasourceId,
            NodeAddress source,
            ExternalSystemBinding binding,
            String operationId,
            DocumentSecurity ledgerSecurity) {
        seedLedger(docs, drive, publicationsDatasourceId, source, binding, operationId,
                ledgerSecurity, false);
    }

    private static void seedLedger(
            DocumentServiceGrpc.DocumentServiceBlockingStub docs,
            String drive,
            String publicationsDatasourceId,
            NodeAddress source,
            ExternalSystemBinding binding,
            String operationId,
            DocumentSecurity ledgerSecurity,
            boolean activeCurrentLink) {
        String extObjectId = "ext:" + source.getDocId();
        ExternalProviderEvidence publishEvidence = ExternalProviderEvidence.newBuilder()
                .setProvider(binding.getProvider())
                .setContractVersion(binding.getContractVersion())
                .setVerifiedServiceProfileId(binding.getServiceProfileId())
                .setVerifiedServiceEndpointId(binding.getServiceEndpointId())
                .setCredentialBindingSha256(SHA_CRED)
                .setExternalObjectId(extObjectId)
                .setExternalVersion("v1")
                .setRequestIntentSha256(SHA_INTENT)
                .setReceiptSha256(SHA_RECEIPT)
                .setProviderReceiptId("rcpt-" + operationId)
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                .setVerifiedAt(VERIFIED_AT)
                .build();
        ExternalLink.Builder linkBuilder = ExternalLink.newBuilder()
                .setBindingId(binding.getBindingId())
                .setBindingRevision(binding.getBindingRevision())
                .setBindingSnapshot(binding)
                .setExternalObjectId(extObjectId)
                .setExternalVersion("v1")
                .setSourceAddress(source)
                .setSourceRevision(1L)
                .setConfirmedByOperationId(operationId)
                .setConfirmationEvidence(publishEvidence)
                .setProjectionLifecycle(activeCurrentLink
                        ? ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE
                        : ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED)
                .setConfirmedAt(VERIFIED_AT);
        ExternalPublicationAction action = activeCurrentLink
                ? ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH
                : ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_DELETE;
        ExternalPublicationOutcome outcome = activeCurrentLink
                ? ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED
                : ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED;
        ExternalProviderEvidence opEvidence = activeCurrentLink
                ? publishEvidence
                : publishEvidence.toBuilder()
                        .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_DELETED)
                        .build();
        if (!activeCurrentLink) {
            linkBuilder.setRetiredByOperationId(operationId).setDeletionEvidence(opEvidence);
        }
        ExternalPublicationIntent intent = ExternalPublicationIntent.newBuilder()
                .setEncodingVersion(1)
                .setAccountId(source.getAccountId())
                .setSourceAddress(source)
                .setSourceRevision(1L)
                .setBindingId(binding.getBindingId())
                .setBindingRevision(binding.getBindingRevision())
                .setAction(action)
                .setExternalObjectId(extObjectId)
                .build();
        ExternalPublicationOperationRecord op = ExternalPublicationOperationRecord.newBuilder()
                .setOperationId(operationId)
                .setIntentSha256(SHA_INTENT)
                .setIntent(intent)
                .setBindingSnapshot(binding)
                .setOutcome(outcome)
                .addAttempts(ExternalPublicationAttempt.newBuilder()
                        .setAttemptNumber(1)
                        .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL)
                        .setOutcome(outcome)
                        .setStartedAt(VERIFIED_AT)
                        .setFinishedAt(VERIFIED_AT)
                        .setEvidence(opEvidence))
                .setTerminalEvidence(opEvidence)
                .setCreatedAt(VERIFIED_AT)
                .setUpdatedAt(VERIFIED_AT)
                .build();
        ExternalPublicationLedger.Builder ledgerBuilder = ExternalPublicationLedger.newBuilder()
                .setAccountId(source.getAccountId())
                .setBindingId(binding.getBindingId())
                .setSourceAddress(source)
                .setLogicalSourceKey(ByteString.copyFrom(
                        ExternalPublicationCoordinates.logicalSourceKey(source)))
                .setHighestFencedSourceRevision(1L)
                .addOperations(op);
        if (activeCurrentLink) {
            ledgerBuilder.setCurrentLink(linkBuilder.build());
        } else {
            ledgerBuilder.addHistoricalLinks(linkBuilder.build());
        }
        NodeAddress ledgerAddr = ExternalPublicationCoordinates.ledgerAddress(
                source.getAccountId(), binding.getBindingId(), source);
        Document doc = Document.newBuilder()
                .setDocId(ledgerAddr.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(source.getAccountId())
                        .setDatasourceId(publicationsDatasourceId)
                        .setSecurity(ledgerSecurity))
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle(binding.getBindingId() + ":" + source.getDocId())
                        .setDocumentType("external-publication-ledger")
                        .setCreationDate(VERIFIED_AT))
                .setStructuredData(Any.pack(ledgerBuilder.build()))
                .build();
        docs.saveDocument(SaveDocumentRequest.newBuilder()
                .setOperationId("seed-ledger-" + operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(ledgerAddr))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setDocument(doc)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                .setDrive(drive)
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder()
                                .setDatasourceId(publicationsDatasourceId)))
                .build());
    }

    static final class CountingProfiles implements ServiceProfileRepository {
        private static final String FP =
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        final AtomicInteger lookups = new AtomicInteger();

        @Override
        public Optional<ServiceProfile> find(String name) {
            lookups.incrementAndGet();
            return "search-profile-v1".equals(name) ? Optional.of(profile()) : Optional.empty();
        }

        @Override
        public List<ServiceProfile> list() {
            return List.of(profile());
        }

        @Override
        public void save(ServiceProfile profile) {
            throw new UnsupportedOperationException("read-only test repository");
        }

        @Override
        public Optional<DescriptorArtifact> findDescriptorArtifact(String fingerprint) {
            return Optional.empty();
        }

        @Override
        public void saveDescriptorArtifact(DescriptorArtifact artifact) {
            throw new UnsupportedOperationException("read-only test repository");
        }

        static ServiceProfile profile() {
            return ServiceProfile.newBuilder()
                    .setName("search-profile-v1")
                    .addEndpoints(ServiceEndpoint.newBuilder()
                            .setName("ingest")
                            .setHost("search.example.com")
                            .setPort(443)
                            .setTransport(Transport.TRANSPORT_TLS)
                            .setCredentialRef("env:SEARCH_BEARER_TOKEN")
                            .build())
                    .setSchemaSource(SchemaSource.newBuilder()
                            .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                            .setSourceRef("registry://descriptors/search-profile-v1")
                            .setDescriptorFingerprint(FP)
                            .setDescriptorArtifactRef(FP)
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
                    .setDescription("External publication host IT profile")
                    .build();
        }
    }

    static final class BackendDocumentCallCounter implements ClientInterceptor {
        final AtomicInteger listDocuments = new AtomicInteger();
        final AtomicInteger getDocument = new AtomicInteger();
        final AtomicInteger listRevisions = new AtomicInteger();

        void reset() {
            listDocuments.set(0);
            getDocument.set(0);
            listRevisions.set(0);
        }

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
            String fullName = method.getFullMethodName();
            if (fullName.equals(DocumentServiceGrpc.getListDocumentsMethod().getFullMethodName())) {
                listDocuments.incrementAndGet();
            } else if (fullName.equals(
                    DocumentServiceGrpc.getGetDocumentMethod().getFullMethodName())) {
                getDocument.incrementAndGet();
            } else if (fullName.equals(
                    DocumentServiceGrpc.getListRevisionsMethod().getFullMethodName())) {
                listRevisions.incrementAndGet();
            }
            return next.newCall(method, callOptions);
        }
    }

    static final class InstrumentedExternalSurface implements AutoCloseable {
        final BackendDocumentCallCounter counter = new BackendDocumentCallCounter();
        final Server server;
        final ManagedChannel channel;

        InstrumentedExternalSurface(
                RepoServices services,
                RepoExternalPublications.Spec spec,
                AccountBindings accountBindings,
                String operatorToken,
                AccessPolicy accessPolicy) throws Exception {
            var docServiceDef = services.services().stream()
                    .map(io.grpc.BindableService::bindService)
                    .filter(svc -> svc.getServiceDescriptor().getName()
                            .equals(DocumentServiceGrpc.SERVICE_NAME))
                    .findFirst().orElseThrow();
            var privateDocs = services.privateDocumentChannel(
                    ServerInterceptors.intercept(docServiceDef,
                            new ai.protomolt.proto.repo.accession.ExternalRecordAuthority()));
            var instrumentedDocs = ClientInterceptors.intercept(
                    ArchiveCallerHandoff.interceptChannel(privateDocs), counter);
            var callerBindings = new RepoCallerBindings();
            callerBindings.use(AccountBindingResolver.of(accountBindings));
            server = NettyServerBuilder.forPort(0)
                    .addService(RepoExternalPublications.bindableService(
                            spec, instrumentedDocs, callerBindings))
                    .intercept(new ApiTokenServerInterceptor(
                            operatorToken, new AccessPolicyCallers(accessPolicy)))
                    .build()
                    .start();
            channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
                    .usePlaintext()
                    .build();
        }

        @Override
        public void close() {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    static void assertCursorHidesUnreadableIdentities(
            String cursor, List<NodeAddress> unreadableSources) {
        assertThat(cursor).isNotEmpty().doesNotContain("k1.");
        byte[] decoded = Base64.getUrlDecoder().decode(cursor);
        assertThat(containsBytes(decoded, "k1.".getBytes(StandardCharsets.UTF_8))).isFalse();
        for (NodeAddress secret : unreadableSources) {
            assertThat(cursor).doesNotContain(secret.getDocId());
            assertThat(containsBytes(
                    decoded, secret.getDocId().getBytes(StandardCharsets.UTF_8))).isFalse();
            assertThat(containsBytes(
                    decoded, ExternalPublicationCoordinates.logicalSourceKey(secret))).isFalse();
            assertThat(containsBytes(
                    decoded,
                    ExternalPublicationCoordinates.ledgerDocId(secret)
                            .getBytes(StandardCharsets.UTF_8))).isFalse();
        }
        try {
            CatalogPageToken parsed = CatalogPageToken.parseFrom(decoded);
            assertThat(parsed.getAfter().getDocId()).doesNotStartWith("k1.");
        } catch (InvalidProtocolBufferException expectedCiphertext) {
            // Expected: sealed AES-256-GCM envelope is not a plaintext CatalogPageToken.
        }
    }

    private static boolean containsBytes(byte[] haystack, byte[] needle) {
        if (needle.length == 0 || needle.length > haystack.length) {
            return false;
        }
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    static List<NodeAddress> collectPaginatedLinks(
            ExternalPublicationServiceGrpc.ExternalPublicationServiceBlockingStub stub,
            String accountId,
            String bindingId,
            int pageSize) {
        List<NodeAddress> collected = new java.util.ArrayList<>();
        String token = "";
        do {
            var page = stub.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                    .setAccountId(accountId)
                    .setBindingId(bindingId)
                    .setPageSize(pageSize)
                    .setPageToken(token)
                    .build());
            assertThat(page.getLinksCount()).isLessThanOrEqualTo(pageSize);
            page.getLinksList().forEach(link -> collected.add(link.getSourceAddress()));
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return collected;
    }

    static DocumentServiceGrpc.DocumentServiceBlockingStub privateLedgerDocuments(
            RepoServices services) {
        var docServiceDef = services.services().stream()
                .map(io.grpc.BindableService::bindService)
                .filter(svc -> svc.getServiceDescriptor().getName()
                        .equals(DocumentServiceGrpc.SERVICE_NAME))
                .findFirst().orElseThrow();
        return DocumentServiceGrpc.newBlockingStub(services.privateDocumentChannel(
                ServerInterceptors.intercept(docServiceDef,
                        new ai.protomolt.proto.repo.accession.ExternalRecordAuthority())));
    }

    static NodeAddress sourceAddress(String accountId, String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId("documents")
                .setGraphAddressId("entries")
                .setDocId(docId)
                .build();
    }

    static AccessRule userRule(String email, Access access) {
        return AccessRule.newBuilder()
                .setIdentityType("user")
                .setIdentity(email)
                .setAccess(access)
                .build();
    }

    static ai.protomolt.proto.authz.Principal policyPrincipal(String name, String token) {
        return ai.protomolt.proto.authz.Principal.newBuilder()
                .setName(name)
                .addCredentialSha256(AccessPolicyCallers.sha256Hex(token))
                .addScopes("search-query")
                .build();
    }

    static <S extends io.grpc.stub.AbstractStub<S>> S as(String credential, S stub) {
        io.grpc.Metadata headers = new io.grpc.Metadata();
        headers.put(io.grpc.Metadata.Key.of("api_token", io.grpc.Metadata.ASCII_STRING_MARSHALLER),
                credential);
        return stub.withInterceptors(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    static void assertCode(
            org.assertj.core.api.ThrowableAssert.ThrowingCallable call,
            io.grpc.Status.Code expected) {
        org.assertj.core.api.Assertions.assertThatThrownBy(call)
                .isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class,
                        failure -> assertThat(failure.getStatus().getCode()).isEqualTo(expected));
    }

    static void assertDenied(
            org.assertj.core.api.ThrowableAssert.ThrowingCallable call,
            String expectedDescription) {
        org.assertj.core.api.Assertions.assertThatThrownBy(call)
                .isInstanceOfSatisfying(io.grpc.StatusRuntimeException.class, failure -> {
                    assertThat(failure.getStatus().getCode())
                            .isEqualTo(io.grpc.Status.Code.PERMISSION_DENIED);
                    assertThat(failure.getStatus().getDescription()).isEqualTo(expectedDescription);
                });
    }
}
