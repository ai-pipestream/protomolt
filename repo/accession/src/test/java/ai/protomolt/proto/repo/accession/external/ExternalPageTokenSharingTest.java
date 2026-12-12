package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalEndpointSummary;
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
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.repo.v2.CatalogPageToken;
import ai.protomolt.proto.repo.v2.DocumentFilter;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentSort;
import ai.protomolt.proto.repo.v2.DocumentSummary;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import ai.protomolt.proto.repo.v2.ListRevisionsRequest;
import ai.protomolt.proto.repo.v2.ListRevisionsResponse;
import ai.protomolt.proto.repo.v2.RevisionSummary;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Clock;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

/**
 * Verifies that sealed pagination cursors from {@link ExternalBindingStore#listBindings} and
 * {@link ExternalPublicationCoordinator#listActiveExternalLinks} resume across distinct store and
 * coordinator instances sharing a configured 32-byte AES-256 key, and fail closed with a clear
 * expired/rotated status message when an instance holds a different key.
 */
class ExternalPageTokenSharingTest {

    private static final String ACCOUNT = "tenant-cluster";
    private static final String BINDING_A = "binding-alpha";
    private static final String BINDING_B = "binding-beta";
    private static final String SHA = "44".repeat(32);
    private static final Timestamp TS = Timestamp.newBuilder().setSeconds(1_770_000_000L).build();

    @Test
    void continuationTokensResumeAcrossSecondStoreAndCoordinatorWithSharedKeyAndRejectRotatedKey()
            throws Exception {
        byte[] sharedKeyBytes = new byte[32];
        for (int i = 0; i < sharedKeyBytes.length; i++) {
            sharedKeyBytes[i] = (byte) (0xA0 + i);
        }
        SecretKey sharedKeyOne = new SecretKeySpec(sharedKeyBytes, "AES");
        SecretKey sharedKeyTwo = new SecretKeySpec(sharedKeyBytes.clone(), "AES");

        String serverName = "ext-page-token-sharing-" + UUID.randomUUID();
        SharedDocumentFixture docsFixture = new SharedDocumentFixture();
        docsFixture.putBinding(BINDING_A);
        docsFixture.putBinding(BINDING_B);
        NodeAddress srcOne = sourceAddress("doc-001");
        NodeAddress srcTwo = sourceAddress("doc-002");
        docsFixture.putActiveLedger(BINDING_A, srcOne);
        docsFixture.putActiveLedger(BINDING_A, srcTwo);

        Server server = InProcessServerBuilder.forName(serverName)
                .directExecutor()
                .addService(docsFixture)
                .build()
                .start();
        ManagedChannel channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
        try {
            ExternalBindingStore storeInstance1 = newStore(channel).withCursorKey(sharedKeyOne);
            ExternalPublicationCoordinator coordInstance1 = newCoordinator(channel, storeInstance1);

            ExternalBindingStore storeInstance2 = newStore(channel).withCursorKey(sharedKeyTwo);
            ExternalPublicationCoordinator coordInstance2 = newCoordinator(channel, storeInstance2);

            ExternalBindingStore unconfiguredRestartStore = newStore(channel);
            ExternalPublicationCoordinator unconfiguredRestartCoord =
                    newCoordinator(channel, unconfiguredRestartStore);

            // 1. ListExternalBindings page 1 on instance 1 -> page 2 on instance 2.
            ExternalBindingStore.BindingPage bindingPage1 =
                    storeInstance1.listBindings(ACCOUNT, 1, "");
            assertThat(bindingPage1.bindings())
                    .extracting(ExternalSystemBinding::getBindingId)
                    .containsExactly(BINDING_A);
            assertThat(bindingPage1.nextPageToken()).isNotEmpty();

            ExternalBindingStore.BindingPage bindingPage2 =
                    storeInstance2.listBindings(ACCOUNT, 1, bindingPage1.nextPageToken());
            assertThat(bindingPage2.bindings())
                    .extracting(ExternalSystemBinding::getBindingId)
                    .containsExactly(BINDING_B);
            assertThat(bindingPage2.nextPageToken()).isEmpty();

            // Unconfigured instance (simulating single-process restart without shared key) fails
            // closed with the distinct expired/rotated status message.
            assertThatThrownBy(() -> unconfiguredRestartStore.listBindings(
                            ACCOUNT, 1, bindingPage1.nextPageToken()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, err -> {
                        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                        assertThat(err.getStatus().getDescription())
                                .isEqualTo(ExternalPageTokens.EXPIRED_OR_ROTATED_TOKEN_MESSAGE);
                    });

            // 2. ListActiveExternalLinks page 1 on coordinator 1 -> page 2 on coordinator 2.
            ExternalPublicationCoordinator.ActiveLinksPage linkPage1 =
                    coordInstance1.listActiveExternalLinks(ACCOUNT, BINDING_A, 1, "");
            assertThat(linkPage1.links()).hasSize(1);
            assertThat(linkPage1.nextPageToken()).isNotEmpty();

            ExternalPublicationCoordinator.ActiveLinksPage linkPage2 =
                    coordInstance2.listActiveExternalLinks(
                            ACCOUNT, BINDING_A, 1, linkPage1.nextPageToken());
            assertThat(linkPage2.links()).hasSize(1);
            assertThat(linkPage2.nextPageToken()).isEmpty();
            assertThat(List.of(
                            linkPage1.links().getFirst().getSourceAddress(),
                            linkPage2.links().getFirst().getSourceAddress()))
                    .containsExactlyInAnyOrder(srcOne, srcTwo);

            assertThatThrownBy(() -> unconfiguredRestartCoord.listActiveExternalLinks(
                            ACCOUNT, BINDING_A, 1, linkPage1.nextPageToken()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, err -> {
                        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                        assertThat(err.getStatus().getDescription())
                                .isEqualTo(ExternalPageTokens.EXPIRED_OR_ROTATED_TOKEN_MESSAGE);
                    });

            // Invalid key length is rejected at configuration time.
            assertThatThrownBy(() -> newStore(channel)
                            .withCursorKey(new SecretKeySpec(new byte[16], "AES")))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("32");
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    private static ExternalBindingStore newStore(ManagedChannel channel) {
        return new ExternalBindingStore(
                channel,
                emptyProfiles(),
                (profile, endpoint) -> new Metadata(),
                null,
                "drive-shared",
                Set.of(Principal.newBuilder()
                        .setIdentityType("user")
                        .setIdentity("alice@example.com")
                        .build()),
                Clock.systemUTC());
    }

    private static ExternalPublicationCoordinator newCoordinator(
            ManagedChannel channel, ExternalBindingStore store) {
        RepositoryCaller caller = new RepositoryCaller(
                "bob",
                false,
                Set.of(ACCOUNT),
                Set.of(Principal.newBuilder()
                        .setIdentityType("user")
                        .setIdentity("bob@example.com")
                        .build()));
        return new ExternalPublicationCoordinator(
                channel,
                store,
                new NoopGateway(),
                new ExternalProviderVerifier(null, false),
                "drive-shared",
                () -> caller,
                Clock.systemUTC());
    }

    private static NodeAddress sourceAddress(String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(ACCOUNT)
                .setGraphId("sources")
                .setGraphAddressId("docs")
                .setDocId(docId)
                .build();
    }

    private static final class SharedDocumentFixture
            extends DocumentServiceGrpc.DocumentServiceImplBase {
        private final NavigableMap<String, NavigableMap<String, Document>> graphs = new TreeMap<>();

        void putBinding(String bindingId) {
            ExternalSystemBinding binding = ExternalSystemBinding.newBuilder()
                    .setAccountId(ACCOUNT)
                    .setBindingId(bindingId)
                    .setBindingRevision(1L)
                    .setProvider("managed-search")
                    .setServiceProfileId("profile-1")
                    .setServiceEndpointId("ingest")
                    .setEndpointSummary(ExternalEndpointSummary.newBuilder()
                            .setHost("search.internal")
                            .setPort(443)
                            .setTlsEnabled(true))
                    .setDataset("corpus")
                    .setNamespace("ns")
                    .setContractVersion("v1")
                    .setLifecycle(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_ACTIVE)
                    .setRetentionPolicy(
                            ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                    .setRequiredIdentityProof(
                            ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                    .setCreatedAt(TS)
                    .build();
            Document doc = Document.newBuilder()
                    .setDocId(bindingId)
                    .setOwnership(OwnershipContext.newBuilder()
                            .setAccountId(ACCOUNT)
                            .setDatasourceId("ds-bindings"))
                    .setStructuredData(Any.pack(binding))
                    .build();
            graphs.computeIfAbsent(
                            ExternalPublicationCoordinates.BINDINGS_GRAPH_PREFIX + ACCOUNT,
                            k -> new TreeMap<>())
                    .put(bindingId, doc);
        }

        void putActiveLedger(String bindingId, NodeAddress source) {
            NodeAddress ledgerAddr =
                    ExternalPublicationCoordinates.ledgerAddress(ACCOUNT, bindingId, source);
            ExternalSystemBinding snapshot = ExternalSystemBinding.newBuilder()
                    .setAccountId(ACCOUNT)
                    .setBindingId(bindingId)
                    .setBindingRevision(1L)
                    .setProvider("managed-search")
                    .setServiceProfileId("profile-1")
                    .setServiceEndpointId("ingest")
                    .setEndpointSummary(ExternalEndpointSummary.newBuilder()
                            .setHost("search.internal")
                            .setPort(443)
                            .setTlsEnabled(true))
                    .setDataset("corpus")
                    .setNamespace("ns")
                    .setContractVersion("v1")
                    .setRetentionPolicy(
                            ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                    .setRequiredIdentityProof(
                            ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                    .setCreatedAt(TS)
                    .build();
            String objId = "obj:" + source.getDocId();
            ExternalProviderEvidence ev = ExternalProviderEvidence.newBuilder()
                    .setProvider("managed-search")
                    .setContractVersion("v1")
                    .setVerifiedServiceProfileId("profile-1")
                    .setVerifiedServiceEndpointId("ingest")
                    .setCredentialBindingSha256(SHA)
                    .setExternalObjectId(objId)
                    .setRequestIntentSha256(SHA)
                    .setReceiptSha256(SHA)
                    .setProviderReceiptId("rcpt-" + source.getDocId())
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setVerifiedAt(TS)
                    .build();
            ExternalLink link = ExternalLink.newBuilder()
                    .setBindingId(bindingId)
                    .setBindingRevision(1L)
                    .setBindingSnapshot(snapshot)
                    .setExternalObjectId(objId)
                    .setSourceAddress(source)
                    .setSourceRevision(1L)
                    .setConfirmedByOperationId("op-" + source.getDocId())
                    .setConfirmationEvidence(ev)
                    .setProjectionLifecycle(
                            ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE)
                    .setConfirmedAt(TS)
                    .build();
            ExternalPublicationOperationRecord op = ExternalPublicationOperationRecord.newBuilder()
                    .setOperationId("op-" + source.getDocId())
                    .setIntentSha256(SHA)
                    .setIntent(ExternalPublicationIntent.newBuilder()
                            .setEncodingVersion(1)
                            .setAccountId(ACCOUNT)
                            .setSourceAddress(source)
                            .setSourceRevision(1L)
                            .setBindingId(bindingId)
                            .setBindingRevision(1L)
                            .setAction(ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH)
                            .setExternalObjectId(objId))
                    .setBindingSnapshot(snapshot)
                    .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                    .addAttempts(ExternalPublicationAttempt.newBuilder()
                            .setAttemptNumber(1)
                            .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL)
                            .setOutcome(
                                    ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                            .setStartedAt(TS)
                            .setFinishedAt(TS)
                            .setEvidence(ev))
                    .setTerminalEvidence(ev)
                    .setCreatedAt(TS)
                    .setUpdatedAt(TS)
                    .build();
            ExternalPublicationLedger ledger = ExternalPublicationLedger.newBuilder()
                    .setAccountId(ACCOUNT)
                    .setBindingId(bindingId)
                    .setSourceAddress(source)
                    .setLogicalSourceKey(
                            ByteString.copyFrom(
                                    ExternalPublicationCoordinates.logicalSourceKey(source)))
                    .setHighestFencedSourceRevision(1L)
                    .setCurrentLink(link)
                    .addOperations(op)
                    .build();
            Document doc = Document.newBuilder()
                    .setDocId(ledgerAddr.getDocId())
                    .setOwnership(OwnershipContext.newBuilder()
                            .setAccountId(ACCOUNT)
                            .setDatasourceId("ds-pubs"))
                    .setStructuredData(Any.pack(ledger))
                    .build();
            graphs.computeIfAbsent(
                            ExternalPublicationCoordinates.PUBLICATIONS_GRAPH_PREFIX + ACCOUNT,
                            k -> new TreeMap<>())
                    .put(ledgerAddr.getDocId(), doc);
        }

        @Override
        public void listDocuments(
                ListDocumentsRequest request,
                StreamObserver<ListDocumentsResponse> responseObserver) {
            NavigableMap<String, Document> graph =
                    graphs.getOrDefault(request.getGraphId(), new TreeMap<>());
            String afterDocId = "";
            if (!request.getPageToken().isEmpty()) {
                try {
                    CatalogPageToken cursor = CatalogPageToken.parseFrom(
                            Base64.getUrlDecoder().decode(request.getPageToken()));
                    afterDocId = cursor.getAfter().getDocId();
                } catch (Exception badCursor) {
                    responseObserver.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                    return;
                }
            }
            NavigableMap<String, Document> tail =
                    afterDocId.isEmpty() ? graph : graph.tailMap(afterDocId, false);
            ListDocumentsResponse.Builder resp = ListDocumentsResponse.newBuilder();
            String lastAdded = null;
            int count = 0;
            for (Map.Entry<String, Document> entry : tail.entrySet()) {
                if (count == request.getPageSize()) {
                    NodeAddress lastAddr = NodeAddress.newBuilder()
                            .setAccountId(request.getAccountId())
                            .setGraphId(request.getGraphId())
                            .setGraphAddressId(request.getGraphAddressId())
                            .setDocId(lastAdded)
                            .build();
                    CatalogPageToken next = CatalogPageToken.newBuilder()
                            .setVersion(2)
                            .setAccountId(request.getAccountId())
                            .setGraphId(request.getGraphId())
                            .setGraphAddressId(request.getGraphAddressId())
                            .setAfter(lastAddr)
                            .setFilter(DocumentFilter.getDefaultInstance())
                            .setSort(DocumentSort.getDefaultInstance())
                            .build();
                    resp.setNextPageToken(
                            Base64.getUrlEncoder().withoutPadding().encodeToString(next.toByteArray()));
                    break;
                }
                NodeAddress addr = NodeAddress.newBuilder()
                        .setAccountId(request.getAccountId())
                        .setGraphId(request.getGraphId())
                        .setGraphAddressId(request.getGraphAddressId())
                        .setDocId(entry.getKey())
                        .build();
                resp.addDocuments(DocumentSummary.newBuilder()
                        .setAddress(addr)
                        .setRevision(1L)
                        .setCommittedAt(TS));
                lastAdded = entry.getKey();
                count++;
            }
            responseObserver.onNext(resp.build());
            responseObserver.onCompleted();
        }

        @Override
        public void getDocument(
                GetDocumentRequest request, StreamObserver<GetDocumentResponse> responseObserver) {
            NavigableMap<String, Document> graph =
                    graphs.getOrDefault(request.getAddress().getGraphId(), new TreeMap<>());
            Document doc = graph.get(request.getAddress().getDocId());
            if (doc == null) {
                responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                return;
            }
            responseObserver.onNext(GetDocumentResponse.newBuilder()
                    .setDocument(doc)
                    .setManifest(DocumentManifest.newBuilder().setRevision(1L))
                    .build());
            responseObserver.onCompleted();
        }

        @Override
        public void listRevisions(
                ListRevisionsRequest request,
                StreamObserver<ListRevisionsResponse> responseObserver) {
            responseObserver.onNext(ListRevisionsResponse.newBuilder()
                    .addRevisions(RevisionSummary.newBuilder().setRevision(1L).setCommittedAt(TS))
                    .build());
            responseObserver.onCompleted();
        }
    }

    private static ServiceProfileRepository emptyProfiles() {
        return new ServiceProfileRepository() {
            @Override public Optional<ServiceProfile> find(String name) { return Optional.empty(); }
            @Override public List<ServiceProfile> list() { return List.of(); }
            @Override public void save(ServiceProfile p) { throw new UnsupportedOperationException(); }
            @Override public Optional<DescriptorArtifact> findDescriptorArtifact(String f) { return Optional.empty(); }
            @Override public void saveDescriptorArtifact(DescriptorArtifact a) { throw new UnsupportedOperationException(); }
        };
    }

    private static final class NoopGateway implements ExternalProviderGateway {
        @Override public ProviderCallResult execute(ProviderCallRequest r) { throw Status.UNIMPLEMENTED.asRuntimeException(); }
        @Override public ProviderStatusResult queryStatus(ProviderStatusQuery q) { throw Status.UNIMPLEMENTED.asRuntimeException(); }
    }
}
