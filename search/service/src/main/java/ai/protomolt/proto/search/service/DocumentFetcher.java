package ai.protomolt.proto.search.service;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import java.util.Objects;

/**
 * Fetches the stored document an index request addresses. The gRPC
 * implementation is {@link GrpcDocumentFetcher}; tests inject in-memory
 * fetchers, keeping the service's logic transport-free.
 */
@FunctionalInterface
public interface DocumentFetcher {

    /**
     * A fetched document paired with the source and repository provenance
     * established by the read boundary.
     *
     * @param document fetched document message (non-null)
     * @param provenance repository and source provenance; defaults to
     *        {@link ChunkProvenance#NONE} when null
     */
    record FetchedDocument(Document document, ChunkProvenance provenance) {

        /** Validates {@code document} and normalizes {@code provenance}. */
        public FetchedDocument {
            Objects.requireNonNull(document, "document");
            provenance = provenance == null ? ChunkProvenance.NONE : provenance;
        }
    }

    /**
     * The stored document at {@code address}, with CORE and PARSED parts.
     *
     * @param address the stored document's address
     * @return the document
     * @throws io.grpc.StatusRuntimeException when the repository refuses the
     *         read; the service surfaces the repository's status
     */
    Document fetch(NodeAddress address);

    /**
     * Fetches the stored document together with any repository provenance
     * established by the read response.
     *
     * <p>The default implementation delegates to {@link #fetch(NodeAddress)}
     * and records {@code address} only when it is complete and matches
     * {@code document.doc_id}, leaving {@code revision} and
     * {@code schemaVersion} absent so unversioned test stubs never fabricate
     * repository history.
     *
     * @param address the stored document's address
     * @return fetched document and provenance
     */
    default FetchedDocument fetchWithProvenance(NodeAddress address) {
        Document document = fetch(address);
        NodeAddress boundAddress = ChunkProvenance.isCompleteAddress(address)
                && address.getDocId().equals(document.getDocId())
                ? address
                : null;
        ChunkProvenance provenance =
                new ChunkProvenance(boundAddress, null, null, null).withDocument(document);
        return new FetchedDocument(document, provenance);
    }
}
