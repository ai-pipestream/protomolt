package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.ParseStatus;
import ai.protomolt.proto.repo.v1.ParserDocument;
import ai.protomolt.proto.repo.v1.ParserResult;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.PartSelector;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.Closeable;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * In-process versioned {@code DocumentService} gRPC harness storing exact document
 * revisions with {@code CORE} and {@code PARSED} parts for end-to-end
 * {@link RepositoryParseArtifactLookup} integration tests.
 */
final class InProcessDocumentRepository
        extends DocumentServiceGrpc.DocumentServiceImplBase
        implements Closeable {

    private record RevisionKey(NodeAddress address, long revision) {
    }

    private final Map<RevisionKey, Document> revisions = new ConcurrentHashMap<>();
    private final Server server;
    private final ManagedChannel channel;

    private final Consumer<GetDocumentResponse.Builder> customizeResponse;

    InProcessDocumentRepository() throws Exception {
        this(response -> {});
    }

    InProcessDocumentRepository(Consumer<GetDocumentResponse.Builder> customizeResponse) throws Exception {
        this.customizeResponse = customizeResponse;
        String name = "repo-nlp-it-" + UUID.randomUUID();
        this.server = InProcessServerBuilder.forName(name)
                .directExecutor()
                .addService(this)
                .build()
                .start();
        this.channel = InProcessChannelBuilder.forName(name)
                .directExecutor()
                .build();
    }

    RepositoryParseArtifactLookup lookup() {
        return new RepositoryParseArtifactLookup(channel);
    }

    byte[] putRevision(NodeAddress address, long revision, String parseArtifactId, String bodyText) {
        ParserResult parsed = ParserResult.newBuilder()
                .setParserName(parseArtifactId)
                .setParserVersion("1.0.0")
                .setStatus(ParseStatus.PARSE_STATUS_OK)
                .setConfigFingerprint("cfg-" + parseArtifactId + "-r" + revision)
                .setDocument(ParserDocument.newBuilder()
                        .putMetadata("parse_artifact_id", parseArtifactId)
                        .putMetadata("revision", Long.toString(revision)))
                .build();
        Document doc = Document.newBuilder()
                .setDocId(address.getDocId())
                .setSearchMetadata(SearchMetadata.newBuilder().setBody(bodyText))
                .putParserResults(parseArtifactId, parsed)
                .build();
        revisions.put(new RevisionKey(address, revision), doc);
        return RepositoryParseArtifactLookup.parseArtifactDigest(parsed);
    }

    void removeRevision(NodeAddress address, long revision) {
        revisions.remove(new RevisionKey(address, revision));
    }

    void overwriteBodyPreservingParseResult(NodeAddress address, long revision, String tamperedBody) {
        RevisionKey key = new RevisionKey(address, revision);
        Document existing = revisions.get(key);
        if (existing == null) {
            throw new IllegalStateException("revision does not exist: " + revision);
        }
        Document updated = existing.toBuilder()
                .setSearchMetadata(existing.getSearchMetadata().toBuilder().setBody(tamperedBody))
                .build();
        revisions.put(key, updated);
    }

    @Override
    public void getDocument(
            GetDocumentRequest request,
            StreamObserver<GetDocumentResponse> responseObserver) {
        if (!request.hasAddress() || !request.hasRevision() || !request.getRevision().hasRevision()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("exact revision selector is required")
                    .asRuntimeException());
            return;
        }
        long revision = request.getRevision().getRevision();
        Document stored = revisions.get(new RevisionKey(request.getAddress(), revision));
        if (stored == null) {
            responseObserver.onError(Status.NOT_FOUND
                    .withDescription("document revision not found")
                    .asRuntimeException());
            return;
        }
        boolean includeCore = request.getSelection().getSelectorsCount() == 0;
        boolean includeParsed = includeCore;
        for (PartSelector selector : request.getSelection().getSelectorsList()) {
            if (selector.getPart() == DocumentPart.DOCUMENT_PART_CORE) {
                includeCore = true;
            } else if (selector.getPart() == DocumentPart.DOCUMENT_PART_PARSED) {
                includeParsed = true;
            }
        }
        Document.Builder filtered = Document.newBuilder().setDocId(stored.getDocId());
        if (includeCore && stored.hasSearchMetadata()) {
            filtered.setSearchMetadata(stored.getSearchMetadata());
        }
        if (includeParsed) {
            filtered.putAllParserResults(stored.getParserResultsMap());
        }
        GetDocumentResponse.Builder response = GetDocumentResponse.newBuilder()
                .setDocument(filtered.build())
                .setManifest(DocumentManifest.newBuilder()
                        .setAddress(request.getAddress())
                        .setRevision(revision));
        customizeResponse.accept(response);
        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    @Override
    public void close() {
        channel.shutdownNow();
        server.shutdownNow();
        try {
            channel.awaitTermination(5, TimeUnit.SECONDS);
            server.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
