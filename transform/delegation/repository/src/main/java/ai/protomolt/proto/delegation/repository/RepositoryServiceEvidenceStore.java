package ai.protomolt.proto.delegation.repository;

import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException;
import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException.Reason;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetManifestRequest;
import ai.protomolt.proto.repo.v2.GetManifestResponse;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.RevisionSelector;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * {@link RepositoryEvidenceStore} backed by the v2 gRPC {@code DocumentService.GetManifest} RPC.
 *
 * <p>Reads exact pinned revisions without substituting current revisions, checks manifest address
 * and revision integrity, and maps gRPC failures into sanitized {@link EvidenceAccessException}
 * categories with zero credential or internal-stack leakage.</p>
 */
public final class RepositoryServiceEvidenceStore implements RepositoryEvidenceStore {

    /** Default per-RPC timeout applied when querying the repository service. */
    public static final Duration DEFAULT_RPC_TIMEOUT = Duration.ofSeconds(15);

    private final DocumentServiceGrpc.DocumentServiceBlockingStub documents;
    private final Duration rpcTimeout;

    /** Creates an evidence store over {@code documents} with the default 15-second timeout. */
    public RepositoryServiceEvidenceStore(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents) {
        this(documents, DEFAULT_RPC_TIMEOUT);
    }

    /** Creates an evidence store over {@code documents} with an explicit per-RPC timeout. */
    public RepositoryServiceEvidenceStore(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents, Duration rpcTimeout) {
        this.documents = Objects.requireNonNull(documents, "documents");
        this.rpcTimeout = Objects.requireNonNull(rpcTimeout, "rpcTimeout");
        if (rpcTimeout.isZero() || rpcTimeout.isNegative()
                || rpcTimeout.compareTo(Duration.ofHours(1)) > 0) {
            throw new IllegalArgumentException(
                    "rpcTimeout must be positive and at most one hour");
        }
    }

    @Override
    public StoredDocument fetchDocument(DocumentKey key) throws EvidenceAccessException {
        Objects.requireNonNull(key, "key");
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId(key.accountId())
                .setGraphId(key.graphId())
                .setGraphAddressId(key.graphAddressId())
                .setDocId(key.docId())
                .build();
        GetManifestRequest request = GetManifestRequest.newBuilder()
                .setAddress(address)
                .setRevision(RevisionSelector.newBuilder()
                        .setRevision(key.expectedRevision()))
                .build();
        GetManifestResponse response;
        try {
            response = documents
                    .withDeadlineAfter(rpcTimeout.toNanos(), TimeUnit.NANOSECONDS)
                    .getManifest(request);
        } catch (StatusRuntimeException e) {
            throw mapStatus(e);
        }
        if (!response.hasManifest()) {
            throw new EvidenceAccessException(Reason.CORRUPT,
                    "repository response omitted document manifest");
        }
        DocumentManifest manifest = response.getManifest();
        if (!manifest.getAddress().equals(address)) {
            throw new EvidenceAccessException(Reason.CORRUPT,
                    "repository manifest address did not match requested document");
        }
        if (manifest.getRevision() != key.expectedRevision()) {
            throw new EvidenceAccessException(Reason.WRONG_REVISION,
                    "repository manifest revision did not match expected revision");
        }
        Map<String, StoredPart> parts = new LinkedHashMap<>();
        for (PartManifestEntry entry : manifest.getPartsList()) {
            String name = partName(entry.getSelector());
            boolean present = entry.getState() == PartState.PART_STATE_PRESENT;
            parts.put(name, new StoredPart(
                    name, present, entry.getSha256(), entry.getSizeBytes()));
        }
        return new StoredDocument(
                key.accountId(), key.graphId(), key.graphAddressId(), key.docId(),
                manifest.getRevision(), manifest.getTombstone(), parts);
    }

    /** Canonical part label matching v2 {@link PartSelector} variants. */
    public static String partName(PartSelector selector) {
        return switch (selector.getSelectorCase()) {
            case PART -> switch (selector.getPart()) {
                case DOCUMENT_PART_CORE -> "core";
                case DOCUMENT_PART_BLOBS -> "blobs";
                case DOCUMENT_PART_PARSED -> "parsed";
                default -> selector.getPart().name().toLowerCase(java.util.Locale.ROOT);
            };
            case SEGMENTATION_ID -> "chunks:" + selector.getSegmentationId();
            case EMBEDDING_SET -> "embeddings:" + selector.getEmbeddingSet().getSegmentationId()
                    + ":" + selector.getEmbeddingSet().getEmbeddingSetId();
            case SELECTOR_NOT_SET -> "unspecified";
        };
    }

    private static EvidenceAccessException mapStatus(StatusRuntimeException cause) {
        return switch (cause.getStatus().getCode()) {
            case NOT_FOUND -> new EvidenceAccessException(
                    Reason.NOT_FOUND, "referenced repository document revision was not found", cause);
            case PERMISSION_DENIED, UNAUTHENTICATED -> new EvidenceAccessException(
                    Reason.UNAUTHORIZED, "access to referenced repository document was denied", cause);
            case FAILED_PRECONDITION -> new EvidenceAccessException(
                    Reason.WRONG_REVISION, "referenced repository document revision mismatch", cause);
            case DATA_LOSS -> new EvidenceAccessException(
                    Reason.CORRUPT, "referenced repository document failed integrity checks", cause);
            default -> new EvidenceAccessException(
                    Reason.UNAVAILABLE, "repository evidence store is temporarily unavailable", cause);
        };
    }
}
