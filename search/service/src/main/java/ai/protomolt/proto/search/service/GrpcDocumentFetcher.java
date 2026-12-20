package ai.protomolt.proto.search.service;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * {@link DocumentFetcher} over the repo wire contract: reads CORE and PARSED
 * parts through the {@code DocumentServiceGrpc} blocking stub. The target is
 * a {@code host:port} authority or {@code inprocess:<name>}. Every call
 * carries the configured deadline, so a hung repository fails the calling
 * workflow step (which requeues with backoff) instead of parking a worker
 * thread forever.
 */
public final class GrpcDocumentFetcher implements DocumentFetcher, DocumentLister, AutoCloseable {

    /** In-process target prefix, shared vocabulary with the composer: {@value}. */
    public static final String INPROCESS_TARGET_PREFIX = "inprocess:";

    /** Call deadline applied when no explicit timeout is given. */
    public static final Duration DEFAULT_CALL_TIMEOUT = Duration.ofSeconds(30);

    private final ManagedChannel channel;
    private final Duration rpcTimeout;

    /**
     * Opens the repo channel with the {@link #DEFAULT_CALL_TIMEOUT} call
     * deadline.
     *
     * @param target a {@code host:port} authority or {@code inprocess:<name>}
     */
    public GrpcDocumentFetcher(String target) {
        this(target, DEFAULT_CALL_TIMEOUT);
    }

    /**
     * Opens the repo channel.
     *
     * @param target a {@code host:port} authority or {@code inprocess:<name>}
     * @param rpcTimeout per-call deadline; must be positive
     */
    public GrpcDocumentFetcher(String target, Duration rpcTimeout) {
        if (target == null || target.isBlank()) {
            throw new IllegalArgumentException("target must not be blank");
        }
        if (rpcTimeout == null || rpcTimeout.isZero() || rpcTimeout.isNegative()) {
            throw new IllegalArgumentException("rpcTimeout must be positive");
        }
        this.rpcTimeout = rpcTimeout;
        if (target.startsWith(INPROCESS_TARGET_PREFIX)) {
            this.channel = InProcessChannelBuilder
                    .forName(target.substring(INPROCESS_TARGET_PREFIX.length()))
                    .build();
        } else {
            this.channel = NettyChannelBuilder.forTarget(target).usePlaintext().build();
        }
    }

    @Override
    public Document fetch(NodeAddress address) {
        return getDocument(address).getDocument();
    }

    @Override
    public FetchedDocument fetchWithProvenance(NodeAddress address) {
        GetDocumentResponse response = getDocument(address);
        Document document = response.getDocument();
        NodeAddress resolvedAddress = resolveAddress(address, response, document.getDocId());
        Long revision = response.hasManifest() && response.getManifest().getRevision() > 0L
                ? response.getManifest().getRevision()
                : null;
        String schemaVersion = response.hasValidation()
                ? extractSchemaVersion(response.getValidation())
                : null;
        ChunkProvenance provenance =
                new ChunkProvenance(resolvedAddress, revision, schemaVersion, null)
                        .withDocument(document);
        return new FetchedDocument(document, provenance);
    }

    private GetDocumentResponse getDocument(NodeAddress address) {
        return stub().getDocument(GetDocumentRequest.newBuilder()
                .setAddress(address)
                .setSelection(PartSelection.newBuilder()
                        .addSelectors(PartSelector.newBuilder()
                                .setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .addSelectors(PartSelector.newBuilder()
                                .setPart(DocumentPart.DOCUMENT_PART_PARSED)))
                .build());
    }

    private static NodeAddress resolveAddress(
            NodeAddress requested, GetDocumentResponse response, String docId) {
        if (response.hasManifest()) {
            DocumentManifest manifest = response.getManifest();
            if (manifest.hasAddress()
                    && ChunkProvenance.isCompleteAddress(manifest.getAddress())
                    && (docId.isBlank() || manifest.getAddress().getDocId().equals(docId))) {
                return manifest.getAddress();
            }
        }
        if (ChunkProvenance.isCompleteAddress(requested)
                && (docId.isBlank() || requested.getDocId().equals(docId))) {
            return requested;
        }
        return null;
    }

    /**
     * The schema identity of chunk evidence is the CORE part's fragment
     * descriptor digest. A PARSED or other part's digest names a different
     * schema, so it is never substituted: without a CORE binding the evidence
     * carries no schema version.
     */
    static String extractSchemaVersion(RevisionValidation validation) {
        for (PartSchemaBinding binding : validation.getPartSchemasList()) {
            if (!binding.hasPart()
                    || binding.getPart().getPart() != DocumentPart.DOCUMENT_PART_CORE
                    || !binding.hasFragmentSchema()) {
                continue;
            }
            String sha = binding.getFragmentSchema().getDescriptorSha256();
            return sha.isBlank() ? null : sha;
        }
        return null;
    }

    @Override
    public ListDocumentsResponse list(ListDocumentsRequest request) {
        return stub().listDocuments(request);
    }

    /** One deadline-carrying stub per call: deadlines are absolute. */
    private DocumentServiceGrpc.DocumentServiceBlockingStub stub() {
        return DocumentServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(rpcTimeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    @Override
    public void close() {
        channel.shutdownNow();
        try {
            channel.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
