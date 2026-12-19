package ai.protomolt.proto.search.index.spi;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.Message;

/**
 * Optional source and repository provenance attached to index-time or
 * segmentation-mapped chunk projections.
 *
 * <p>Callers supply only the identities actually established by their read boundary.
 * Unversioned or unaddressed in-memory messages use {@link #NONE} so repository
 * call numbers, revisions, and retained schema versions are never fabricated.
 *
 * @param address repository call number when read from an authorized repository
 *        accession, or {@code null} when unaddressed
 * @param revision positive repository revision ({@code > 0}) when read from a
 *        pinned repository accession, or {@code null} when unversioned
 * @param schemaVersion retained schema version or descriptor digest when known,
 *        or {@code null} when unversioned
 * @param sourceUri original source URI when known, or {@code null} when absent
 */
public record ChunkProvenance(
        NodeAddress address,
        Long revision,
        String schemaVersion,
        String sourceUri) {

    /** Empty provenance for unaddressed, unversioned in-memory messages. */
    public static final ChunkProvenance NONE = new ChunkProvenance(null, null, null, null);

    /**
     * Validates non-null provenance components.
     *
     * @throws IllegalArgumentException when {@code address} has any blank field,
     *         {@code revision <= 0}, {@code schemaVersion} is blank, or
     *         {@code sourceUri} is blank
     */
    public ChunkProvenance {
        if (address != null && !isCompleteAddress(address)) {
            throw new IllegalArgumentException(
                    "address requires non-blank account_id, graph_id, graph_address_id, and doc_id");
        }
        if (revision != null && revision <= 0L) {
            throw new IllegalArgumentException("revision must be positive, got " + revision);
        }
        if (schemaVersion != null && schemaVersion.isBlank()) {
            throw new IllegalArgumentException("schemaVersion must not be blank");
        }
        if (sourceUri != null && sourceUri.isBlank()) {
            throw new IllegalArgumentException("sourceUri must not be blank");
        }
    }

    /**
     * Builds repository provenance from an authorized repository read.
     *
     * @param address complete repository call number (required)
     * @param revision positive committed revision
     * @param schemaVersion optional retained descriptor digest or schema version;
     *        blank values normalize to {@code null}
     * @return validated repository provenance
     */
    public static ChunkProvenance repository(
            NodeAddress address, long revision, String schemaVersion) {
        if (address == null) {
            throw new IllegalArgumentException("address must not be null");
        }
        String normalizedSchema =
                (schemaVersion == null || schemaVersion.isBlank()) ? null : schemaVersion;
        return new ChunkProvenance(address, revision, normalizedSchema, null);
    }

    /**
     * Enriches this provenance with {@code search_metadata.source_uri} from
     * {@code message} when {@code sourceUri} is not already set and {@code message}
     * is a {@link Document} carrying a non-blank source URI.
     *
     * @param message source protobuf message being indexed
     * @return provenance carrying any non-blank document source URI
     */
    public ChunkProvenance withDocument(Message message) {
        if (sourceUri != null || !(message instanceof Document doc)) {
            return this;
        }
        if (!doc.hasSearchMetadata() || !doc.getSearchMetadata().hasSourceUri()) {
            return this;
        }
        String candidate = doc.getSearchMetadata().getSourceUri();
        if (candidate.isBlank()) {
            return this;
        }
        return new ChunkProvenance(address, revision, schemaVersion, candidate);
    }

    /**
     * Checks whether all four components of a repository {@link NodeAddress} are
     * non-blank.
     *
     * @param candidate address to inspect
     * @return {@code true} when {@code candidate} is non-null and every component
     *         is non-blank
     */
    public static boolean isCompleteAddress(NodeAddress candidate) {
        return candidate != null
                && !candidate.getAccountId().isBlank()
                && !candidate.getGraphId().isBlank()
                && !candidate.getGraphAddressId().isBlank()
                && !candidate.getDocId().isBlank();
    }
}
