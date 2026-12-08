package ai.protomolt.proto.repo.accession.external;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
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
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.SecretKey;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

/**
 * Instrumented backend call-count, traversal-completeness, and cursor-privacy unit tests
 * for {@link ExternalPageTokens} and {@link ExternalPublicationCoordinator#listActiveExternalLinks}.
 */
class ExternalPageTokensTest {

    private static final String ACCOUNT = "tenant-sparse";
    private static final String BINDING_ID = "rust-search";
    private static final String SHA_INTENT = "11".repeat(32);
    private static final String SHA_CRED = "22".repeat(32);
    private static final String SHA_RECEIPT = "33".repeat(32);
    private static final Timestamp TIMESTAMP =
            Timestamp.newBuilder().setSeconds(1_770_000_000L).build();

    @Test
    void sparseInactiveLedgersBoundPerRequestBackendCallsAndPreserveCompleteTraversal()
            throws Exception {
        try (InstrumentedFixture fixture = new InstrumentedFixture()) {
            List<NodeAddress> expectedActive = new ArrayList<>();
            for (int i = 0; i < 320; i++) {
                NodeAddress source = sourceAddress(ACCOUNT, "sources", "docs",
                        String.format("sparse-doc-%04d", i));
                boolean active = (i == 149 || i == 319);
                fixture.putLedger(BINDING_ID, source, active, true);
                if (active) {
                    expectedActive.add(source);
                }
            }
            expectedActive.sort(Comparator.comparing(ExternalPublicationCoordinates::ledgerDocId));

            List<NodeAddress> collected = new ArrayList<>();
            String pageToken = "";
            int emptyContinuationPages = 0;
            int totalPages = 0;
            int totalGetDocuments = 0;
            do {
                fixture.resetCounts();
                ExternalPublicationCoordinator.ActiveLinksPage page =
                        fixture.coordinator.listActiveExternalLinks(ACCOUNT, BINDING_ID, 1, pageToken);
                totalPages++;
                int listCalls = fixture.listDocumentsCalls.get();
                int getCalls = fixture.getDocumentCalls.get();
                int revCalls = fixture.listRevisionsCalls.get();
                totalGetDocuments += getCalls;

                assertThat(listCalls).isEqualTo(1);
                assertThat(getCalls).isLessThanOrEqualTo(ExternalPageTokens.MIN_SCAN_BUDGET);
                assertThat(revCalls).isLessThanOrEqualTo(1);
                assertThat(page.links().size()).isLessThanOrEqualTo(1);
                if (page.links().isEmpty() && !page.nextPageToken().isEmpty()) {
                    emptyContinuationPages++;
                }
                page.links().forEach(link -> collected.add(link.getSourceAddress()));
                pageToken = page.nextPageToken();
            } while (!pageToken.isEmpty());

            assertThat(emptyContinuationPages).isGreaterThanOrEqualTo(3);
            assertThat(totalPages).isGreaterThanOrEqualTo(5);
            assertThat(totalGetDocuments).isEqualTo(320);
            assertThat(collected).containsExactlyElementsOf(expectedActive);

            // Default page_size=0 (50) returns a partial non-terminal page when 1 active link sits
            // within the first 64-row scan window followed by hundreds of inactive rows, and does
            // not re-examine already scanned inactive rows on the continuation call.
            try (InstrumentedFixture partialFixture = new InstrumentedFixture()) {
                List<NodeAddress> orderedSources = new ArrayList<>();
                for (int i = 0; i < 200; i++) {
                    orderedSources.add(sourceAddress(ACCOUNT, "sources", "docs",
                            String.format("partial-doc-%04d", i)));
                }
                orderedSources.sort(Comparator.comparing(ExternalPublicationCoordinates::ledgerDocId));
                for (int idx = 0; idx < orderedSources.size(); idx++) {
                    partialFixture.putLedger(BINDING_ID, orderedSources.get(idx), idx == 10, true);
                }

                partialFixture.resetCounts();
                var firstPartial = partialFixture.coordinator.listActiveExternalLinks(
                        ACCOUNT, BINDING_ID, 0, "");
                assertThat(firstPartial.links())
                        .extracting(ExternalLink::getSourceAddress)
                        .containsExactly(orderedSources.get(10));
                assertThat(firstPartial.nextPageToken()).isNotEmpty();
                assertThat(partialFixture.listDocumentsCalls.get()).isEqualTo(1);
                assertThat(partialFixture.getDocumentCalls.get())
                        .isEqualTo(ExternalPageTokens.MIN_SCAN_BUDGET);

                List<NodeAddress> allViaDefaultPages = new ArrayList<>();
                firstPartial.links().forEach(l -> allViaDefaultPages.add(l.getSourceAddress()));
                String cursor = firstPartial.nextPageToken();
                int subsequentGetCalls = 0;
                while (!cursor.isEmpty()) {
                    partialFixture.resetCounts();
                    var next = partialFixture.coordinator.listActiveExternalLinks(
                            ACCOUNT, BINDING_ID, 0, cursor);
                    assertThat(partialFixture.getDocumentCalls.get())
                            .isLessThanOrEqualTo(ExternalPageTokens.MIN_SCAN_BUDGET);
                    subsequentGetCalls += partialFixture.getDocumentCalls.get();
                    next.links().forEach(l -> allViaDefaultPages.add(l.getSourceAddress()));
                    cursor = next.nextPageToken();
                }
                assertThat(ExternalPageTokens.MIN_SCAN_BUDGET + subsequentGetCalls).isEqualTo(200);
                assertThat(allViaDefaultPages).containsExactly(orderedSources.get(10));
            }

            // Internal scanAll traverses all bounded windows seamlessly.
            assertThat(fixture.coordinator.listActiveExternalLinks(ACCOUNT, BINDING_ID))
                    .extracting(ExternalLink::getSourceAddress)
                    .containsExactlyElementsOf(expectedActive);
        }
    }

    @Test
    void allUnreadableActiveLedgersBoundPerRequestWorkAndNeverExposeSourceIdentityInCursors()
            throws Exception {
        try (InstrumentedFixture fixture = new InstrumentedFixture()) {
            List<NodeAddress> unreadableSources = new ArrayList<>();
            List<byte[]> forbiddenByteSequences = new ArrayList<>();
            forbiddenByteSequences.add("classified-omega".getBytes(StandardCharsets.UTF_8));
            forbiddenByteSequences.add("restricted-vault".getBytes(StandardCharsets.UTF_8));
            forbiddenByteSequences.add("secret-compartment".getBytes(StandardCharsets.UTF_8));
            forbiddenByteSequences.add("k1.".getBytes(StandardCharsets.UTF_8));

            for (int i = 0; i < 300; i++) {
                NodeAddress secretSource = sourceAddress(
                        ACCOUNT,
                        "restricted-vault",
                        "secret-compartment",
                        String.format("classified-omega-target-%04d", i));
                unreadableSources.add(secretSource);
                forbiddenByteSequences.add(
                        secretSource.getDocId().getBytes(StandardCharsets.UTF_8));
                forbiddenByteSequences.add(
                        ExternalPublicationCoordinates.logicalSourceKey(secretSource));
                forbiddenByteSequences.add(
                        ExternalPublicationCoordinates.ledgerDocId(secretSource)
                                .getBytes(StandardCharsets.UTF_8));
                fixture.putLedger(BINDING_ID, secretSource, true, false);
            }

            String token = "";
            int pages = 0;
            int totalGetDocuments = 0;
            int totalListRevisions = 0;
            Set<String> seenTokens = new HashSet<>();
            do {
                fixture.resetCounts();
                ExternalPublicationCoordinator.ActiveLinksPage page =
                        fixture.coordinator.listActiveExternalLinks(ACCOUNT, BINDING_ID, 1, token);
                pages++;
                assertThat(page.links()).isEmpty();
                assertThat(fixture.listDocumentsCalls.get()).isEqualTo(1);
                assertThat(fixture.getDocumentCalls.get())
                        .isLessThanOrEqualTo(ExternalPageTokens.MIN_SCAN_BUDGET);
                assertThat(fixture.listRevisionsCalls.get())
                        .isLessThanOrEqualTo(ExternalPageTokens.MIN_SCAN_BUDGET);
                totalGetDocuments += fixture.getDocumentCalls.get();
                totalListRevisions += fixture.listRevisionsCalls.get();

                token = page.nextPageToken();
                if (!token.isEmpty()) {
                    assertThat(seenTokens.add(token)).isTrue();
                    assertCursorHidesEveryForbiddenIdentity(
                            token, unreadableSources, forbiddenByteSequences);
                }
            } while (!token.isEmpty());

            assertThat(pages).isEqualTo(5);
            assertThat(totalGetDocuments).isEqualTo(300);
            assertThat(totalListRevisions).isEqualTo(300);
        }
    }

    @Test
    void cursorPaddingQuantizesLengthAndRejectsScopeReplayTamperingAndForgedCatalogTokens() {
        var scope = new ExternalPageTokens.Scope(
                ACCOUNT,
                ExternalPublicationCoordinates.PUBLICATIONS_GRAPH_PREFIX + ACCOUNT,
                BINDING_ID);
        NodeAddress shortSecret = sourceAddress(ACCOUNT, "g", "n", "x");
        NodeAddress mediumSecret = sourceAddress(ACCOUNT, "g", "n", "classified-target-alpha-1");
        NodeAddress longSecret = sourceAddress(
                ACCOUNT, "restricted-vault", "secret-node",
                "classified-merger-codename-project-hyperion-2027-confidential");
        NodeAddress longerSecret = sourceAddress(
                ACCOUNT, "restricted-vault", "secret-node",
                "classified-merger-codename-project-hyperion-2027-confidential-extended-appendix-v2");
        NodeAddress shortLedger =
                ExternalPublicationCoordinates.ledgerAddress(ACCOUNT, BINDING_ID, shortSecret);
        NodeAddress mediumLedger =
                ExternalPublicationCoordinates.ledgerAddress(ACCOUNT, BINDING_ID, mediumSecret);
        NodeAddress longLedger =
                ExternalPublicationCoordinates.ledgerAddress(ACCOUNT, BINDING_ID, longSecret);
        NodeAddress longerLedger =
                ExternalPublicationCoordinates.ledgerAddress(ACCOUNT, BINDING_ID, longerSecret);

        String shortCursor = ExternalPageTokens.encodeCursor(scope, shortLedger);
        String mediumCursor = ExternalPageTokens.encodeCursor(scope, mediumLedger);
        String longCursor = ExternalPageTokens.encodeCursor(scope, longLedger);
        String longerCursor = ExternalPageTokens.encodeCursor(scope, longerLedger);
        String shortCursorRepeat = ExternalPageTokens.encodeCursor(scope, shortLedger);

        assertThat(shortCursor).hasSameSizeAs(mediumCursor);
        assertThat(longCursor).hasSameSizeAs(longerCursor);
        assertThat(shortCursor).isNotEqualTo(shortCursorRepeat);

        // Valid round-trip yields the inner catalog cursor accepted by DocumentService.
        String innerCatalogCursor = ExternalPageTokens.decodeCatalogCursor(longCursor, scope);
        assertThat(innerCatalogCursor).isNotEmpty();

        // Cross-account, cross-binding, and cross-surface (bindings vs publications) replay fail.
        var otherAccountScope = new ExternalPageTokens.Scope(
                "tenant-other",
                ExternalPublicationCoordinates.PUBLICATIONS_GRAPH_PREFIX + "tenant-other",
                BINDING_ID);
        var otherBindingScope = new ExternalPageTokens.Scope(
                ACCOUNT,
                ExternalPublicationCoordinates.PUBLICATIONS_GRAPH_PREFIX + ACCOUNT,
                "other-binding");
        var bindingsSurfaceScope = new ExternalPageTokens.Scope(
                ACCOUNT,
                ExternalPublicationCoordinates.BINDINGS_GRAPH_PREFIX + ACCOUNT,
                ExternalPublicationCoordinates.BINDINGS_GRAPH_ADDRESS_ID);
        var publicationsNamedBindingsScope = new ExternalPageTokens.Scope(
                ACCOUNT,
                ExternalPublicationCoordinates.PUBLICATIONS_GRAPH_PREFIX + ACCOUNT,
                ExternalPublicationCoordinates.BINDINGS_GRAPH_ADDRESS_ID);
        NodeAddress ledgerInBindingsNamedBinding = ExternalPublicationCoordinates.ledgerAddress(
                ACCOUNT, ExternalPublicationCoordinates.BINDINGS_GRAPH_ADDRESS_ID, shortSecret);
        String pubTokenForBindingsName = ExternalPageTokens.encodeCursor(
                publicationsNamedBindingsScope, ledgerInBindingsNamedBinding);

        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor(longCursor, otherAccountScope));
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor(longCursor, otherBindingScope));
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor(
                pubTokenForBindingsName, bindingsSurfaceScope));

        // Wrong AES-256 key fails authentication.
        SecretKey otherKey = ExternalPageTokens.generateCursorKey();
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor(longCursor, scope, otherKey));

        // Forged raw Base64url CatalogPageToken (unsealed) is rejected.
        CatalogPageToken forgedRaw = CatalogPageToken.newBuilder()
                .setVersion(2)
                .setAccountId(scope.accountId())
                .setGraphId(scope.graphId())
                .setGraphAddressId(scope.graphAddressId())
                .setAfter(longLedger)
                .setFilter(DocumentFilter.getDefaultInstance())
                .setSort(DocumentSort.getDefaultInstance())
                .build();
        String forgedRawEncoded =
                Base64.getUrlEncoder().withoutPadding().encodeToString(forgedRaw.toByteArray());
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor(forgedRawEncoded, scope));

        // Bit-flip tampering at version byte, nonce, ciphertext payload, and GCM tag all fail.
        byte[] rawEnvelope = Base64.getUrlDecoder().decode(longCursor);
        for (int pos : List.of(0, 1, 14, rawEnvelope.length / 2, rawEnvelope.length - 1)) {
            byte[] mutated = rawEnvelope.clone();
            mutated[pos] ^= (byte) 0x01;
            String tampered = Base64.getUrlEncoder().withoutPadding().encodeToString(mutated);
            assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor(tampered, scope));
        }

        // Trailing '=' padding, malformed Base64, truncated envelope, and oversized tokens fail.
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor(longCursor + "=", scope));
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor("not!base64", scope));
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor("AAAA", scope));
        assertInvalidToken(() -> ExternalPageTokens.decodeCatalogCursor("a".repeat(8193), scope));
    }

    private static void assertCursorHidesEveryForbiddenIdentity(
            String cursor,
            List<NodeAddress> unreadableSources,
            List<byte[]> forbiddenByteSequences) {
        assertThat(cursor).doesNotContain("classified-omega", "restricted-vault", "k1.");
        for (NodeAddress secret : unreadableSources) {
            assertThat(cursor).doesNotContain(secret.getDocId());
        }
        byte[] decoded = Base64.getUrlDecoder().decode(cursor);
        for (byte[] needle : forbiddenByteSequences) {
            assertThat(containsSubsequence(decoded, needle)).isFalse();
        }
        try {
            CatalogPageToken parsed = CatalogPageToken.parseFrom(decoded);
            assertThat(parsed.getAfter().getDocId()).doesNotStartWith("k1.");
            for (NodeAddress secret : unreadableSources) {
                assertThat(parsed.getAfter().getDocId())
                        .isNotEqualTo(ExternalPublicationCoordinates.ledgerDocId(secret));
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException expectedOpaqueCiphertext) {
            // Expected: AES-256-GCM ciphertext is not a valid CatalogPageToken wire message.
        }
    }

    private static boolean containsSubsequence(byte[] haystack, byte[] needle) {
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

    private static void assertInvalidToken(ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOfSatisfying(
                StatusRuntimeException.class,
                err -> assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    private static NodeAddress sourceAddress(
            String accountId, String graphId, String graphAddressId, String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId(graphId)
                .setGraphAddressId(graphAddressId)
                .setDocId(docId)
                .build();
    }

    private static final class InstrumentedFixture implements AutoCloseable {
        final AtomicInteger listDocumentsCalls = new AtomicInteger();
        final AtomicInteger getDocumentCalls = new AtomicInteger();
        final AtomicInteger listRevisionsCalls = new AtomicInteger();

        private final NavigableMap<String, Document> ledgerDocsByDocId = new TreeMap<>();
        private final Map<NodeAddress, Boolean> sourceReadable = new HashMap<>();
        private final Server server;
        private final ManagedChannel channel;
        final ExternalPublicationCoordinator coordinator;

        InstrumentedFixture() throws Exception {
            String serverName = "ext-page-tokens-test-" + UUID.randomUUID();
            server = InProcessServerBuilder.forName(serverName)
                    .directExecutor()
                    .addService(new CountingDocumentService())
                    .build()
                    .start();
            channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
            ExternalBindingStore bindingStore = new ExternalBindingStore(
                    channel,
                    emptyProfiles(),
                    (profile, endpoint) -> new Metadata(),
                    null,
                    "drive-test",
                    Set.of(Principal.newBuilder()
                            .setIdentityType("user")
                            .setIdentity("alice@example.com")
                            .build()),
                    Clock.systemUTC());
            RepositoryCaller caller = new RepositoryCaller(
                    "bob",
                    false,
                    Set.of(ACCOUNT),
                    Set.of(Principal.newBuilder()
                            .setIdentityType("user")
                            .setIdentity("bob@example.com")
                            .build()));
            coordinator = new ExternalPublicationCoordinator(
                    channel,
                    bindingStore,
                    new NoopGateway(),
                    new ExternalProviderVerifier(null, false),
                    "drive-test",
                    () -> caller,
                    Clock.systemUTC());
        }

        void resetCounts() {
            listDocumentsCalls.set(0);
            getDocumentCalls.set(0);
            listRevisionsCalls.set(0);
        }

        void putLedger(
                String bindingId,
                NodeAddress source,
                boolean activeCurrentLink,
                boolean callerCanReadSource) {
            NodeAddress ledgerAddr = ExternalPublicationCoordinates.ledgerAddress(
                    source.getAccountId(), bindingId, source);
            ExternalSystemBinding bindingSnapshot = ExternalSystemBinding.newBuilder()
                    .setAccountId(source.getAccountId())
                    .setBindingId(bindingId)
                    .setBindingRevision(1L)
                    .setProvider("managed-search")
                    .setServiceProfileId("profile-1")
                    .setServiceEndpointId("ingest")
                    .setDataset("corpus")
                    .setNamespace("ns")
                    .setContractVersion("v1")
                    .setRetentionPolicy(
                            ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                    .setRequiredIdentityProof(
                            ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                    .setCreatedAt(TIMESTAMP)
                    .build();
            String extObjId = "obj:" + source.getDocId();
            ExternalProviderEvidence publishEvidence = ExternalProviderEvidence.newBuilder()
                    .setProvider("managed-search")
                    .setContractVersion("v1")
                    .setVerifiedServiceProfileId("profile-1")
                    .setVerifiedServiceEndpointId("ingest")
                    .setCredentialBindingSha256(SHA_CRED)
                    .setExternalObjectId(extObjId)
                    .setRequestIntentSha256(SHA_INTENT)
                    .setReceiptSha256(SHA_RECEIPT)
                    .setProviderReceiptId("rcpt-" + source.getDocId())
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setVerifiedAt(TIMESTAMP)
                    .build();
            ExternalProviderEvidence opEvidence = activeCurrentLink
                    ? publishEvidence
                    : publishEvidence.toBuilder()
                            .setSettlement(
                                    ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_DELETED)
                            .build();
            ExternalLink.Builder linkBuilder = ExternalLink.newBuilder()
                    .setBindingId(bindingId)
                    .setBindingRevision(1L)
                    .setBindingSnapshot(bindingSnapshot)
                    .setExternalObjectId(extObjId)
                    .setSourceAddress(source)
                    .setSourceRevision(1L)
                    .setConfirmedByOperationId("op-" + source.getDocId())
                    .setConfirmationEvidence(publishEvidence)
                    .setProjectionLifecycle(
                            activeCurrentLink
                                    ? ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE
                                    : ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED)
                    .setConfirmedAt(TIMESTAMP);
            if (!activeCurrentLink) {
                linkBuilder.setRetiredByOperationId("op-" + source.getDocId())
                        .setDeletionEvidence(opEvidence);
            }
            ExternalPublicationAction action = activeCurrentLink
                    ? ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH
                    : ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_DELETE;
            ExternalPublicationOutcome outcome = activeCurrentLink
                    ? ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED
                    : ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED;
            ExternalPublicationIntent intent = ExternalPublicationIntent.newBuilder()
                    .setEncodingVersion(1)
                    .setAccountId(source.getAccountId())
                    .setSourceAddress(source)
                    .setSourceRevision(1L)
                    .setBindingId(bindingId)
                    .setBindingRevision(1L)
                    .setAction(action)
                    .setExternalObjectId(extObjId)
                    .build();
            ExternalPublicationOperationRecord op = ExternalPublicationOperationRecord.newBuilder()
                    .setOperationId("op-" + source.getDocId())
                    .setIntentSha256(SHA_INTENT)
                    .setIntent(intent)
                    .setBindingSnapshot(bindingSnapshot)
                    .setOutcome(outcome)
                    .addAttempts(ExternalPublicationAttempt.newBuilder()
                            .setAttemptNumber(1)
                            .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL)
                            .setOutcome(outcome)
                            .setStartedAt(TIMESTAMP)
                            .setFinishedAt(TIMESTAMP)
                            .setEvidence(opEvidence))
                    .setTerminalEvidence(opEvidence)
                    .setCreatedAt(TIMESTAMP)
                    .setUpdatedAt(TIMESTAMP)
                    .build();
            ExternalPublicationLedger.Builder ledgerBuilder = ExternalPublicationLedger.newBuilder()
                    .setAccountId(source.getAccountId())
                    .setBindingId(bindingId)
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
            Document ledgerDoc = Document.newBuilder()
                    .setDocId(ledgerAddr.getDocId())
                    .setOwnership(OwnershipContext.newBuilder()
                            .setAccountId(source.getAccountId())
                            .setDatasourceId("ds-pubs"))
                    .setStructuredData(Any.pack(ledgerBuilder.build()))
                    .build();
            ledgerDocsByDocId.put(ledgerAddr.getDocId(), ledgerDoc);
            sourceReadable.put(source, callerCanReadSource);
        }

        @Override
        public void close() {
            channel.shutdownNow();
            server.shutdownNow();
        }

        private final class CountingDocumentService
                extends DocumentServiceGrpc.DocumentServiceImplBase {

            @Override
            public void listDocuments(
                    ListDocumentsRequest request,
                    StreamObserver<ListDocumentsResponse> responseObserver) {
                listDocumentsCalls.incrementAndGet();
                String afterDocId = "";
                if (!request.getPageToken().isEmpty()) {
                    try {
                        CatalogPageToken cursor = CatalogPageToken.parseFrom(
                                Base64.getUrlDecoder().decode(request.getPageToken()));
                        afterDocId = cursor.getAfter().getDocId();
                    } catch (Exception badCursor) {
                        responseObserver.onError(Status.INVALID_ARGUMENT
                                .withDescription("Invalid catalog cursor")
                                .asRuntimeException());
                        return;
                    }
                }
                NavigableMap<String, Document> tail = afterDocId.isEmpty()
                        ? ledgerDocsByDocId
                        : ledgerDocsByDocId.tailMap(afterDocId, false);
                ListDocumentsResponse.Builder resp = ListDocumentsResponse.newBuilder();
                String lastAddedDocId = null;
                int count = 0;
                for (Map.Entry<String, Document> entry : tail.entrySet()) {
                    if (count == request.getPageSize()) {
                        NodeAddress lastAddr = NodeAddress.newBuilder()
                                .setAccountId(request.getAccountId())
                                .setGraphId(request.getGraphId())
                                .setGraphAddressId(request.getGraphAddressId())
                                .setDocId(lastAddedDocId)
                                .build();
                        CatalogPageToken next = CatalogPageToken.newBuilder()
                                .setVersion(2)
                                .setAccountId(request.getAccountId())
                                .setGraphId(request.getGraphId())
                                .setGraphAddressId(request.getGraphAddressId())
                                .setIncludeTombstoned(false)
                                .setAfter(lastAddr)
                                .setFilter(DocumentFilter.getDefaultInstance())
                                .setSort(DocumentSort.getDefaultInstance())
                                .build();
                        resp.setNextPageToken(Base64.getUrlEncoder()
                                .withoutPadding()
                                .encodeToString(next.toByteArray()));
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
                            .setCommittedAt(TIMESTAMP)
                            .build());
                    lastAddedDocId = entry.getKey();
                    count++;
                }
                responseObserver.onNext(resp.build());
                responseObserver.onCompleted();
            }

            @Override
            public void getDocument(
                    GetDocumentRequest request,
                    StreamObserver<GetDocumentResponse> responseObserver) {
                getDocumentCalls.incrementAndGet();
                Document doc = ledgerDocsByDocId.get(request.getAddress().getDocId());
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
                listRevisionsCalls.incrementAndGet();
                Boolean readable = sourceReadable.get(request.getAddress());
                if (readable == null) {
                    responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                    return;
                }
                if (!readable) {
                    responseObserver.onError(Status.PERMISSION_DENIED
                            .withDescription("The caller may not read this document")
                            .asRuntimeException());
                    return;
                }
                responseObserver.onNext(ListRevisionsResponse.newBuilder()
                        .addRevisions(RevisionSummary.newBuilder()
                                .setRevision(1L)
                                .setCommittedAt(TIMESTAMP)
                                .build())
                        .build());
                responseObserver.onCompleted();
            }
        }
    }

    private static ServiceProfileRepository emptyProfiles() {
        return new ServiceProfileRepository() {
            @Override public Optional<ServiceProfile> find(String name) { return Optional.empty(); }
            @Override public List<ServiceProfile> list() { return List.of(); }
            @Override public void save(ServiceProfile profile) { throw new UnsupportedOperationException(); }
            @Override public Optional<DescriptorArtifact> findDescriptorArtifact(String fp) { return Optional.empty(); }
            @Override public void saveDescriptorArtifact(DescriptorArtifact artifact) { throw new UnsupportedOperationException(); }
        };
    }

    private static final class NoopGateway implements ExternalProviderGateway {
        @Override public ProviderCallResult execute(ProviderCallRequest req) { throw Status.UNIMPLEMENTED.asRuntimeException(); }
        @Override public ProviderStatusResult queryStatus(ProviderStatusQuery q) { throw Status.UNIMPLEMENTED.asRuntimeException(); }
    }
}
