package ai.protomolt.proto.repo.archive;

import ai.protomolt.proto.asset.bridge.BridgeEngine;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationReceipt;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationResponse;
import ai.protomolt.proto.repo.archive.v1.BridgeEntryRequest;
import ai.protomolt.proto.repo.archive.v1.BridgeEntryResponse;
import ai.protomolt.proto.repo.archive.v1.ClassifyEntryRequest;
import ai.protomolt.proto.repo.archive.v1.ClassifyEntryResponse;
import ai.protomolt.proto.repo.archive.v1.CreateArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.CreateArchiveResponse;
import ai.protomolt.proto.repo.archive.v1.DeleteEntryRequest;
import ai.protomolt.proto.repo.archive.v1.DeleteRenditionRequest;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.GetArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveMutationResponse;
import ai.protomolt.proto.repo.archive.v1.GetArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveResponse;
import ai.protomolt.proto.repo.archive.v1.GetArchiveStatsRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveStatsResponse;
import ai.protomolt.proto.repo.archive.v1.GetEntryManifestRequest;
import ai.protomolt.proto.repo.archive.v1.GetEntryManifestResponse;
import ai.protomolt.proto.repo.archive.v1.GetEntryRequest;
import ai.protomolt.proto.repo.archive.v1.GetEntryResponse;
import ai.protomolt.proto.repo.archive.v1.ListArchivesRequest;
import ai.protomolt.proto.repo.archive.v1.ListArchivesResponse;
import ai.protomolt.proto.repo.archive.v1.ListEntriesRequest;
import ai.protomolt.proto.repo.archive.v1.ListEntriesResponse;
import ai.protomolt.proto.repo.archive.v1.ListVersionsRequest;
import ai.protomolt.proto.repo.archive.v1.ListVersionsResponse;
import ai.protomolt.proto.repo.archive.v1.PruneVersionsRequest;
import ai.protomolt.proto.repo.archive.v1.PutEntryRequest;
import ai.protomolt.proto.repo.archive.v1.PutEntryResponse;
import ai.protomolt.proto.repo.archive.v1.ReadRenditionRequest;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.RevisionSelector;
import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.StatusRuntimeException;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;

/**
 * The archive over v2 documents (docs/design/archive.md, "The archive over v2
 * documents"): {@code ArchiveService} reads as v2 reads projected into the
 * archive view, and archive writes as one v2 save each.
 *
 * <p>Every read is one v2 read per revision it serves. Every write resolves its
 * operation ID, asks {@code GetOperationOutcome} before reading anything else,
 * and replays a recorded outcome whose {@code archive.content_sha256} request
 * metadata matches, unless the ID was derived for a last-write-wins request and
 * the recorded version is no longer current; only with no recorded outcome does
 * it read the current revision and save. Every save asks v2 to record an unchanged outcome
 * ({@code UNCHANGED_POLICY_RECORD_OUTCOME}) instead of a new revision when it
 * changes nothing, which is what {@code deduplicated} reports: the archive does
 * no dedup of its own. v2 save validation is the only write gate: the translator
 * checks only what the archive contract adds (rendition naming, the PARSED
 * fragment's shape, {@code filename} needing an original, and format-declaration
 * and origin door rules).</p>
 */
public final class DocumentArchive {

    /** The request metadata key a translated save records the archive content digest under. */
    public static final String CONTENT_SHA256_METADATA = "archive.content_sha256";

    /** The request metadata key a recorded archive mutation refusal sets for its kind. */
    public static final String MUTATION_KIND_METADATA = "archive.mutation_kind";

    /** The request metadata key a recorded archive mutation sets for its canonical command SHA-256. */
    public static final String MUTATION_SHA256_METADATA = "archive.mutation_sha256";

    /** The request metadata key a recorded archive mutation refusal sets for its refusal message. */
    public static final String MUTATION_REFUSAL_METADATA = "archive.mutation_refusal";

    /**
     * Default maximum total rendition bytes a single unary {@link #getEntry(GetEntryRequest)}
     * response will assemble in memory (32 MiB). Callers needing larger renditions must
     * stream them with {@code ReadRendition}.
     */
    public static final long DEFAULT_MAX_UNARY_GET_BYTES = 32L * 1024 * 1024;

    private final DocumentArchiveSupport support;
    private final DocumentArchiveReads reads;
    private final DocumentArchiveWrites writes;
    private final DocumentArchiveBridges bridges;
    private final DocumentArchiveUploads uploads;
    private final DocumentArchiveMutations mutations;

    /**
     * Constructs a {@link DocumentArchive} with {@link #DEFAULT_MAX_UNARY_GET_BYTES}
     * and {@link BridgeEngine#standard()}.
     *
     * @param documents the v2 document service the archive is stored through
     * @param bindings the archive definitions
     * @param clock stamps {@code created_at} on an entry's creating save
     */
    public DocumentArchive(Channel documents, ArchiveBindings bindings, Clock clock) {
        this(documents, bindings, clock, DEFAULT_MAX_UNARY_GET_BYTES, BridgeEngine.standard());
    }

    /**
     * Constructs a {@link DocumentArchive} with {@link #DEFAULT_MAX_UNARY_GET_BYTES}
     * and an explicit {@link BridgeEngine}.
     *
     * @param documents the v2 document service the archive is stored through
     * @param bindings the archive definitions
     * @param clock stamps {@code created_at} on an entry's creating save
     * @param bridgeEngine the bridges this archive can execute
     */
    public DocumentArchive(
            Channel documents, ArchiveBindings bindings, Clock clock, BridgeEngine bridgeEngine) {
        this(documents, bindings, clock, DEFAULT_MAX_UNARY_GET_BYTES, bridgeEngine);
    }

    /**
     * Constructs a {@link DocumentArchive} with an explicit unary {@code GetEntry} byte limit
     * and {@link BridgeEngine#standard()}.
     *
     * @param documents the v2 document service the archive is stored through
     * @param bindings the archive definitions
     * @param clock stamps {@code created_at} on an entry's creating save
     * @param maxUnaryGetBytes maximum total rendition bytes assembled in one unary {@code GetEntry}
     */
    public DocumentArchive(
            Channel documents, ArchiveBindings bindings, Clock clock, long maxUnaryGetBytes) {
        this(documents, bindings, clock, maxUnaryGetBytes, BridgeEngine.standard());
    }

    /**
     * Constructs a {@link DocumentArchive} with an explicit unary {@code GetEntry} byte limit
     * and {@link BridgeEngine}.
     *
     * @param documents the v2 document service the archive is stored through
     * @param bindings the archive definitions
     * @param clock stamps {@code created_at} on an entry's creating save
     * @param maxUnaryGetBytes maximum total rendition bytes assembled in one unary {@code GetEntry}
     * @param bridgeEngine the bridges this archive can execute
     */
    public DocumentArchive(
            Channel documents,
            ArchiveBindings bindings,
            Clock clock,
            long maxUnaryGetBytes,
            BridgeEngine bridgeEngine) {
        Objects.requireNonNull(documents, "documents");
        Objects.requireNonNull(bindings, "bindings");
        if (maxUnaryGetBytes <= 0) {
            throw new IllegalArgumentException(
                    "maxUnaryGetBytes must be positive: " + maxUnaryGetBytes);
        }
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(bridgeEngine, "bridgeEngine");
        this.support = new DocumentArchiveSupport(documents, bindings, clock);
        this.reads = new DocumentArchiveReads(support, maxUnaryGetBytes);
        this.writes = new DocumentArchiveWrites(support);
        this.bridges = new DocumentArchiveBridges(support, bridgeEngine);
        this.uploads = new DocumentArchiveUploads(support);
        this.mutations = new DocumentArchiveMutations(support);
    }

    /** Package-private read result bundling the archive binding, current doc, and served version doc. */
    record ServedEntry(
            ArchiveBinding binding,
            NodeAddress address,
            GetDocumentResponse current,
            GetDocumentResponse served) {}

    DocumentArchiveSupport support() {
        return support;
    }

    DocumentArchiveUploads uploads() {
        return uploads;
    }

    DocumentServiceGrpc.DocumentServiceBlockingStub documents() {
        return support.documents();
    }

    ArchiveViews views() {
        return support.views();
    }

    ArchiveBinding binding(EntryAddress address) {
        return support.binding(address);
    }

    GetDocumentResponse read(NodeAddress address, RevisionSelector revision, PartSelection selection) {
        return support.read(address, revision, selection);
    }

    Optional<GetDocumentResponse> readCurrent(NodeAddress address) {
        return support.readCurrent(address);
    }

    ServedEntry readEntryDocument(EntryAddress entryAddress, long version) {
        return reads.readEntryDocument(entryAddress, version);
    }

    RenditionReads.Plan planRead(ReadRenditionRequest request) {
        return reads.planRead(request);
    }

    static RevisionSelector current() {
        return DocumentArchiveSupport.current();
    }

    static RevisionSelector revision(long revision) {
        return DocumentArchiveSupport.revision(revision);
    }

    static void requireValid(Message request) {
        DocumentArchiveSupport.requireValid(request);
    }

    static void requireValidView(Message view) {
        DocumentArchiveSupport.requireValidView(view);
    }

    // --------------------------------------------------- archive definitions

    /**
     * {@code CreateArchive}: stores a new archive definition in v2 documents with
     * {@code ExpectedRevision.none} so duplicate archive names in the same account
     * fail with {@code ALREADY_EXISTS}.
     */
    public CreateArchiveResponse createArchive(CreateArchiveRequest request) {
        return reads.createArchive(request);
    }

    /** {@code GetArchive}: fetches one archive definition by account and archive name. */
    public GetArchiveResponse getArchive(GetArchiveRequest request) {
        return reads.getArchive(request);
    }

    /** {@code ListArchives}: lists an account's archive definitions with pagination. */
    public ListArchivesResponse listArchives(ListArchivesRequest request) {
        return reads.listArchives(request);
    }

    /**
     * {@code GetArchiveStats}: computes exact entry, version, current-byte,
     * retained-byte, per-rendition, and per-classification-state counters over the
     * archive's live v2 documents.
     */
    public GetArchiveStatsResponse getArchiveStats(GetArchiveStatsRequest request) {
        return reads.getArchiveStats(request);
    }

    // ----------------------------------------------------------------- reads

    /** {@code GetEntryManifest}: the version's manifest and the entry's current metadata. */
    public GetEntryManifestResponse getEntryManifest(GetEntryManifestRequest request) {
        return reads.getEntryManifest(request);
    }

    /**
     * {@code GetEntry}: the version's manifest, the entry's current metadata and
     * the bytes of the selected PRESENT renditions (every one when the request
     * names none). Bytes are attached, never projected, and bounded across the
     * whole response by {@code maxUnaryGetBytes}.
     */
    public GetEntryResponse getEntry(GetEntryRequest request) {
        return reads.getEntry(request);
    }

    /**
     * {@code ListVersions}: one {@code VersionSummary} per revision, newest first.
     * An archive with {@code VERSIONING_POLICY_NONE} shows its current revision only.
     */
    public ListVersionsResponse listVersions(ListVersionsRequest request) {
        return reads.listVersions(request);
    }

    /**
     * {@code ListEntries}: the archive's live documents, each projected through its
     * {@code DocumentLookup}, with {@code total_count} populated for the archive (or
     * for the requested {@code classification_state} filter). With
     * {@code include_manifests}, each row's current revision is fetched concurrently
     * at its known revision and projected through {@link ArchiveViews#manifest}
     * without repeating the archive-binding lookup or {@code EntryInfo} projection.
     */
    public ListEntriesResponse listEntries(ListEntriesRequest request) {
        return reads.listEntries(request);
    }

    // ---------------------------------------------------------------- writes

    /**
     * {@code PutEntry} as one {@code SaveDocument}: CORE always, BLOBS when a raw
     * rendition is written (every other current blob listed by ID for blob-level
     * carry-forward), PARSED when {@code parsed} is written.
     */
    public PutEntryResponse putEntry(PutEntryRequest request) {
        return writes.putEntry(request);
    }

    /**
     * {@code ClassifyEntry}: validates any supplied format declaration at the door,
     * reads the primary rendition's byte windows from the entry's current revision,
     * resolves the classification state machine, and commits a CORE save.
     */
    public ClassifyEntryResponse classifyEntry(ClassifyEntryRequest request) {
        return writes.classifyEntry(request);
    }

    /**
     * {@code BridgeEntry}: gates on the entry's stored classification state, runs
     * every applicable (or requested) bridge in routing order against the primary
     * rendition's bytes, escalates silent prose extraction to OCR when executable,
     * and saves all produced derived renditions in one BLOBS save.
     */
    public BridgeEntryResponse bridgeEntry(BridgeEntryRequest request) {
        return bridges.bridgeEntry(request);
    }

    // ------------------------------------------------------------- mutations

    /**
     * {@code ArchiveMutation}: executes a durable archive mutation over v2 documents.
     *
     * <p>{@code DeleteEntry} maps to {@code DeleteDocument} (a tombstone revision) and
     * returns a completed {@link ArchiveMutationReceipt}. {@code DeleteRendition} and
     * {@code PruneVersions} are refused by name with {@code FAILED_PRECONDITION} under
     * keep-forever retention until per-blob purge or section 13 retention lands.</p>
     *
     * @param request the archive mutation request
     * @return the archive mutation response carrying the receipt
     * @throws StatusRuntimeException on validation failure, version conflict, missing
     *         archive or entry, operation ID reuse, or unsupported destructive mutation
     */
    public ArchiveMutationResponse archiveMutation(ArchiveMutationRequest request) {
        return mutations.archiveMutation(request);
    }

    /**
     * {@code DeleteEntry} with a deterministic UUIDv5 {@code operation_id} and
     * the request's version guard, or delete-current semantics when absent.
     *
     * @param request the delete-entry request
     * @return the archive mutation response carrying the tombstone receipt
     */
    public ArchiveMutationResponse deleteEntry(DeleteEntryRequest request) {
        return deleteEntry("", request, request.getExpectedVersion(), ArchiveOperationKeys.DELETE_ENTRY);
    }

    /**
     * {@code DeleteEntry} with the supplied {@code operationId} and the request's version
     * guard, or delete-current semantics when absent.
     *
     * @param operationId the caller-supplied UUID, or empty to derive a deterministic UUIDv5
     * @param request the delete-entry request
     * @return the archive mutation response carrying the tombstone receipt
     */
    public ArchiveMutationResponse deleteEntry(String operationId, DeleteEntryRequest request) {
        return deleteEntry(operationId, request, request.getExpectedVersion(), ArchiveOperationKeys.DELETE_ENTRY);
    }

    /**
     * {@code DeleteEntry} mapped to v2 {@code DeleteDocument} (a tombstone revision).
     *
     * @param operationId the caller-supplied UUID, or empty to derive a deterministic UUIDv5
     * @param request the delete-entry request
     * @param expectedVersion the expected live version, or {@code 0} to delete the current live version
     * @param reason the human-readable deletion reason recorded on the tombstone event
     * @return the archive mutation response carrying the tombstone receipt
     */
    public ArchiveMutationResponse deleteEntry(
            String operationId, DeleteEntryRequest request, long expectedVersion, String reason) {
        return mutations.deleteEntry(operationId, request, expectedVersion, reason);
    }

    /**
     * {@code DeleteRendition}: refused by name with {@code FAILED_PRECONDITION}
     * under v2 keep-forever retention after verifying the archive and live entry
     * exist.
     *
     * @param request the delete-rendition request
     * @return never returns normally
     * @throws StatusRuntimeException {@code NOT_FOUND} when the archive or live
     *         entry is absent, {@code ALREADY_EXISTS} on conflicting
     *         {@code operation_id} reuse, or {@code FAILED_PRECONDITION} naming
     *         {@code DeleteRendition}
     */
    public ArchiveMutationResponse deleteRendition(DeleteRenditionRequest request) {
        return deleteRendition("", request);
    }

    /**
     * {@code DeleteRendition}: validates the request, verifies the archive and live
     * entry exist, records the refusal outcome under {@code (account_id, operation_id)},
     * and refuses by name with {@code FAILED_PRECONDITION} under v2 keep-forever
     * retention.
     *
     * @param operationId the caller-supplied operation UUID, or empty
     * @param request the delete-rendition request
     * @return never returns normally
     * @throws StatusRuntimeException {@code NOT_FOUND} when the archive or live
     *         entry is absent, {@code ALREADY_EXISTS} on conflicting
     *         {@code operation_id} reuse, or {@code FAILED_PRECONDITION} naming
     *         {@code DeleteRendition}
     */
    public ArchiveMutationResponse deleteRendition(
            String operationId, DeleteRenditionRequest request) {
        return mutations.deleteRendition(operationId, request);
    }

    /**
     * {@code PruneVersions}: refused by name with {@code FAILED_PRECONDITION}
     * under v2 keep-forever retention after verifying the archive and live entry
     * exist.
     *
     * @param request the prune-versions request
     * @return never returns normally
     * @throws StatusRuntimeException {@code NOT_FOUND} when the archive or live
     *         entry is absent, {@code ALREADY_EXISTS} on conflicting
     *         {@code operation_id} reuse, or {@code FAILED_PRECONDITION} naming
     *         {@code PruneVersions}
     */
    public ArchiveMutationResponse pruneVersions(PruneVersionsRequest request) {
        return pruneVersions("", request);
    }

    /**
     * {@code PruneVersions}: validates the request, verifies the archive and live
     * entry exist, records the refusal outcome under {@code (account_id, operation_id)},
     * and refuses by name with {@code FAILED_PRECONDITION} under v2 keep-forever
     * retention.
     *
     * @param operationId the caller-supplied operation UUID, or empty
     * @param request the prune-versions request
     * @return never returns normally
     * @throws StatusRuntimeException {@code NOT_FOUND} when the archive or live
     *         entry is absent, {@code ALREADY_EXISTS} on conflicting
     *         {@code operation_id} reuse, or {@code FAILED_PRECONDITION} naming
     *         {@code PruneVersions}
     */
    public ArchiveMutationResponse pruneVersions(
            String operationId, PruneVersionsRequest request) {
        return mutations.pruneVersions(operationId, request);
    }

    /**
     * {@code GetArchiveMutation}: inspects a recorded archive mutation by account and
     * operation UUID through v2 {@code GetOperationOutcome}.
     *
     * @param request the get-archive-mutation request
     * @return the recorded archive mutation receipt
     * @throws StatusRuntimeException {@code NOT_FOUND} when the operation ID is absent or
     *         does not name an archive mutation, or the recorded rejection status when
     *         the archive mutation was rejected
     */
    public GetArchiveMutationResponse getArchiveMutation(GetArchiveMutationRequest request) {
        return mutations.getArchiveMutation(request);
    }
}
