package ai.protomolt.proto.search.index.spi;

import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.Segment;
import ai.protomolt.proto.repo.semantic.v1.Segmentation;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.semantic.v1.TextSource;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.validate.ProtoValidator;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Set;

/**
 * Engine-shared projection, encoding, span-slicing, and read-back validation for
 * {@link ChunkEvidence}.
 *
 * <p>Preserves explicit {@link OffsetUnit} values, {@link SourceTextBinding}
 * digests and byte lengths, transformation lineage, and optional repository
 * provenance across Lucene, OpenSearch, Solr, and Qdrant without fabricating
 * chunk or repository metadata on unchunked document hits.
 */
public final class ChunkEvidences {

    /** Reserved index field carrying serialized {@link ChunkEvidence}: {@value}. */
    public static final String EVIDENCE_FIELD = "_protomolt_chunk_evidence";

    /** Reserved index field carrying parent document identity on chunk entries: {@value}. */
    public static final String DOC_ID_FIELD = "_protomolt_doc_id";

    /** Reserved index field carrying chunk identity on chunk entries: {@value}. */
    public static final String CHUNK_ID_FIELD = "_protomolt_chunk_id";

    /**
     * Reserved index field carrying the address-scoped parent document key
     * ({@link #sourceKey}) on chunk entries: {@value}.
     */
    public static final String SOURCE_KEY_FIELD = "_protomolt_source_key";

    /** Default stored field name carrying chunk text on chunk entries: {@value}. */
    public static final String CHUNK_TEXT_FIELD = "chunk_text";

    private static final int POLICY_DIGEST_PREFIX_LENGTH = 12;
    private static final Set<String> RESERVED_FIELDS =
            Set.of(EVIDENCE_FIELD, DOC_ID_FIELD, CHUNK_ID_FIELD, SOURCE_KEY_FIELD);
    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    private ChunkEvidences() {}

    /**
     * Builds a bounded engine key from the full repository address and local identity.
     * Lengths keep delimiters inside ids unambiguous. The default address scopes
     * in-memory documents separately. Revisions and other mutable evidence are
     * excluded so a new revision can replace the same chunk.
     */
    public static String storageKey(NodeAddress address, String... localIds) {
        StringBuilder key = new StringBuilder(MessageFingerprints.fingerprint(address));
        for (String id : localIds) {
            key.append(id.length()).append(':').append(id);
        }
        return MessageFingerprints.sha256Hex(key.toString().getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Deterministic address-scoped source key for one parent document: {@link #storageKey}
     * over {@code address} (or {@link NodeAddress#getDefaultInstance()} when unaddressed)
     * and {@code docId}. Two repository sources that share a {@code doc_id} under distinct
     * coordinates receive distinct source keys, and unaddressed documents stay isolated from
     * addressed sources.
     *
     * @param address optional repository address; when its {@code doc_id} is non-empty, it
     *        must equal {@code docId}
     * @param docId parent document identifier (non-blank)
     * @return 64-character lowercase SHA-256 hex source key
     */
    public static String sourceKey(NodeAddress address, String docId) {
        if (docId == null || docId.isBlank()) {
            throw new IllegalArgumentException("docId must not be blank");
        }
        NodeAddress effective = address == null ? NodeAddress.getDefaultInstance() : address;
        if (!effective.getDocId().isEmpty() && !effective.getDocId().equals(docId)) {
            throw new IllegalArgumentException("address doc_id '" + effective.getDocId()
                    + "' does not match document doc_id '" + docId + "'");
        }
        return storageKey(effective, docId);
    }

    /**
     * Deterministic address-scoped source key for {@code docId} under {@code provenance}
     * (treating {@code null} or unaddressed provenance as
     * {@link NodeAddress#getDefaultInstance()}).
     *
     * @param provenance optional chunk provenance
     * @param docId parent document identifier (non-blank)
     * @return 64-character lowercase SHA-256 hex source key
     */
    public static String sourceKey(ChunkProvenance provenance, String docId) {
        return sourceKey(provenance == null ? null : provenance.address(), docId);
    }

    /**
     * Refuses a chunk entry whose stored identity disagrees with the source it is being
     * written for. Every sink calls this on each entry before touching the engine, so a
     * mapper defect can neither write a chunk under another document's key nor delete
     * another source's chunks.
     *
     * @param chunkRef engine identifier of the entry, for the error message
     * @param expectedDocId the {@link #DOC_ID_FIELD} value the entry must carry
     * @param actualDocId the entry's stored {@link #DOC_ID_FIELD} value, or {@code null}
     * @param expectedSourceKey the {@link #SOURCE_KEY_FIELD} value the entry must carry
     * @param actualSourceKey the entry's stored {@link #SOURCE_KEY_FIELD} value, or {@code null}
     * @throws IllegalArgumentException when either stored value differs from the expected one
     */
    public static void requireChunkIdentity(
            String chunkRef,
            String expectedDocId,
            Object actualDocId,
            String expectedSourceKey,
            Object actualSourceKey) {
        Objects.requireNonNull(expectedDocId, "expectedDocId");
        Objects.requireNonNull(expectedSourceKey, "expectedSourceKey");
        if (!expectedDocId.equals(actualDocId)) {
            throw new IllegalArgumentException("Chunk '" + chunkRef + "' carries " + DOC_ID_FIELD
                    + " '" + actualDocId + "' instead of '" + expectedDocId + "'");
        }
        if (!expectedSourceKey.equals(actualSourceKey)) {
            throw new IllegalArgumentException("Chunk '" + chunkRef + "' carries "
                    + SOURCE_KEY_FIELD + " '" + actualSourceKey + "' instead of '"
                    + expectedSourceKey + "'");
        }
    }

    /**
     * Context for building {@link ChunkEvidence} from one {@link Segment} of a
     * retained {@link Segmentation}.
     *
     * @param document source repository document
     * @param segmentation parent segmentation carrying unit, source binding, and lineage
     * @param segment segment carrying root-source offsets and text
     * @param mapping engine index mapping used to resolve any mapped field name
     * @param fieldMapper protobuf field mapper used when verifying live field paths
     */
    public record SegmentSource(
            Document document,
            Segmentation segmentation,
            Segment segment,
            IndexMapping mapping,
            ProtoFieldMapper fieldMapper) {

        /** Validates required non-null components. */
        public SegmentSource {
            Objects.requireNonNull(document, "document");
            Objects.requireNonNull(segmentation, "segmentation");
            Objects.requireNonNull(segment, "segment");
            Objects.requireNonNull(mapping, "mapping");
            Objects.requireNonNull(fieldMapper, "fieldMapper");
        }
    }

    /**
     * Refuses any {@link IndexMapping} that declares reserved chunk metadata
     * field names.
     *
     * @param mapping index mapping to inspect
     * @throws IllegalArgumentException when {@code mapping} is null or declares a
     *         reserved field name
     */
    public static void requireUnreserved(IndexMapping mapping) {
        if (mapping == null) {
            throw new IllegalArgumentException("mapping must not be null");
        }
        for (IndexMapping.IndexedField field : mapping.fields()) {
            if (RESERVED_FIELDS.contains(field.fieldName())) {
                throw new IllegalArgumentException("reserved index field: " + field.fieldName());
            }
        }
    }

    /** Returns whether {@code fieldName} is a reserved internal chunk field. */
    public static boolean isReservedField(String fieldName) {
        return fieldName != null && RESERVED_FIELDS.contains(fieldName);
    }

    /**
     * Canonical deterministic chunk identifier {@code <docId>#<digest12>#<ordinal>}
     * when a SHA-256 digest is present, or {@code <docId>#<segmentationId>#<segmentId>}
     * otherwise.
     *
     * @param docId parent document identifier
     * @param segmentation parent segmentation
     * @param segment chunk segment
     * @return non-blank deterministic chunk identifier
     */
    public static String chunkId(String docId, Segmentation segmentation, Segment segment) {
        Objects.requireNonNull(segmentation, "segmentation");
        Objects.requireNonNull(segment, "segment");
        if (docId == null || docId.isBlank()) {
            throw new IllegalArgumentException("docId must not be blank");
        }
        String digest = segmentation.getContentDigest();
        if (digest.length() >= POLICY_DIGEST_PREFIX_LENGTH && Formats.isSha256Hex(digest)) {
            return docId + "#" + digest.substring(0, POLICY_DIGEST_PREFIX_LENGTH)
                    + "#" + segment.getOrdinal();
        }
        return docId + "#" + segmentation.getSegmentationId() + "#" + segment.getSegmentId();
    }

    /**
     * The chunk id an engine stores for {@code segment}, unique within one document: the
     * canonical {@link #chunkId} unless {@code used} already holds it, in which case
     * {@code <docId>#<segmentationId>#<segmentId>}. Every engine indexes chunk entries
     * through this so {@code SearchHit.chunk_id} names the same chunk across engines.
     *
     * @param docId parent document identifier
     * @param segmentation parent segmentation
     * @param segment chunk segment
     * @param used chunk ids already assigned in this document; the returned id is added
     * @return the chunk id to index
     * @throws IllegalArgumentException when the fallback id is already used too, which means
     *         two segments share both segmentation id and segment id
     */
    public static String uniqueChunkId(
            String docId, Segmentation segmentation, Segment segment, Set<String> used) {
        Objects.requireNonNull(used, "used");
        String canonical = chunkId(docId, segmentation, segment);
        if (used.add(canonical)) {
            return canonical;
        }
        String fallback = docId + "#" + segmentation.getSegmentationId() + "#" + segment.getSegmentId();
        if (!used.add(fallback)) {
            throw new IllegalArgumentException("Duplicate chunk id '" + fallback
                    + "': segmentation '" + segmentation.getSegmentationId()
                    + "' repeats segment id '" + segment.getSegmentId() + "'");
        }
        return fallback;
    }

    /**
     * Validates a decoded {@link ChunkEvidence} message against structural,
     * offset-unit, range, binding, lineage, and provenance invariants.
     *
     * @param evidence chunk evidence to validate
     * @return validated {@code evidence}
     * @throws IOException when any invariant fails
     * @throws IllegalArgumentException when {@code evidence} is null
     */
    public static ChunkEvidence checked(ChunkEvidence evidence) throws IOException {
        if (evidence == null) {
            throw new IllegalArgumentException("chunk evidence must not be null");
        }
        if (evidence.getStartOffset() < 0
                || evidence.getEndOffset() < evidence.getStartOffset()
                || evidence.getOffsetUnit() == OffsetUnit.OFFSET_UNIT_UNSPECIFIED
                || evidence.getOffsetUnit() == OffsetUnit.UNRECOGNIZED
                || !evidence.hasSourceTextBinding()
                || (!evidence.getSourceField().isEmpty() && evidence.getSourceField().isBlank())
                || (evidence.hasSourceFieldPath() && evidence.getSourceFieldPath().isBlank())
                || (evidence.hasDerivedTextId() && evidence.getDerivedTextId().isBlank())
                || (evidence.hasSourceFieldPath() && evidence.hasDerivedTextId())) {
            throw new IOException(
                    "invalid stored chunk evidence: missing source/unit/lineage or invalid offsets");
        }
        checkOriginSpecific(evidence);
        checkOptionalProvenance(evidence);
        var verdict = VALIDATOR.validate(evidence.getSourceTextBinding());
        if (!verdict.valid()) {
            throw new IOException(
                    "invalid stored chunk evidence binding: " + verdict.violations());
        }
        if (evidence.getEndOffset() > evidence.getSourceTextBinding().getUtf8Length()) {
            throw new IOException(
                    "invalid stored chunk evidence: end_offset exceeds source utf8_length");
        }
        return evidence;
    }

    /**
     * Validates {@code evidence} in the context of its enclosing hit identities.
     *
     * @param evidence chunk evidence to validate
     * @param docId hit parent document id
     * @param chunkId hit chunk id
     * @return validated {@code evidence}
     * @throws IOException when {@code docId} or {@code chunkId} is blank,
     *         {@code evidence} fails {@link #checked}, or {@code evidence.address.doc_id}
     *         disagrees with {@code docId}
     */
    public static ChunkEvidence checkedForHit(
            ChunkEvidence evidence, String docId, String chunkId) throws IOException {
        ChunkEvidence valid = checked(evidence);
        if (chunkId == null || chunkId.isBlank()) {
            throw new IOException("stored chunk evidence on hit without chunk_id");
        }
        if (docId == null || docId.isBlank()) {
            throw new IOException("stored chunk evidence on hit without doc_id");
        }
        if (valid.hasAddress() && !valid.getAddress().getDocId().equals(docId)) {
            throw new IOException("stored chunk evidence address doc_id '"
                    + valid.getAddress().getDocId() + "' does not match hit doc_id '" + docId + "'");
        }
        return valid;
    }

    /**
     * Validates and base64-encodes binary protobuf {@link ChunkEvidence} for JSON
     * or payload-map search engines.
     *
     * @param evidence chunk evidence to serialize
     * @return base64-encoded protobuf bytes
     * @throws IllegalArgumentException when {@code evidence} is null or invalid
     */
    public static String encodeBase64(ChunkEvidence evidence) {
        try {
            return Base64.getEncoder().encodeToString(checked(evidence).toByteArray());
        } catch (IOException e) {
            throw new IllegalArgumentException("invalid chunk evidence: " + e.getMessage(), e);
        }
    }

    /**
     * Decodes and validates binary protobuf {@link ChunkEvidence} stored as a
     * base64 string or raw byte array in an external search engine hit.
     *
     * @param raw engine field value (base64 {@link String} or {@code byte[]})
     * @param hitId engine hit identifier for error messages
     * @return validated {@link ChunkEvidence}
     * @throws IOException when {@code raw} is missing, wrong type, malformed
     *         base64/protobuf, or fails {@link #checked}
     */
    public static ChunkEvidence decodeBase64(Object raw, String hitId) throws IOException {
        if (raw == null) {
            throw new IOException("Chunk hit '" + hitId + "' is missing " + EVIDENCE_FIELD);
        }
        byte[] bytes;
        if (raw instanceof byte[] array) {
            bytes = array;
        } else if (raw instanceof String encoded) {
            if (encoded.isBlank()) {
                throw new IOException("Chunk hit '" + hitId + "' carries blank " + EVIDENCE_FIELD);
            }
            try {
                bytes = Base64.getDecoder().decode(encoded);
            } catch (IllegalArgumentException e) {
                throw new IOException(
                        "Chunk hit '" + hitId + "' carries invalid base64 " + EVIDENCE_FIELD, e);
            }
        } else {
            throw new IOException("Chunk hit '" + hitId + "' carries non-binary "
                    + EVIDENCE_FIELD + " of type " + raw.getClass().getName());
        }
        return checked(ChunkEvidence.parseFrom(bytes));
    }

    /**
     * Applies optional provenance fields onto {@code builder}, validating any
     * repository address against {@code docId}.
     *
     * @param builder target chunk evidence builder
     * @param provenance optional provenance (null treated as {@link ChunkProvenance#NONE})
     * @param docId indexed document identifier
     */
    public static void applyProvenance(
            ChunkEvidence.Builder builder, ChunkProvenance provenance, String docId) {
        Objects.requireNonNull(builder, "builder");
        ChunkProvenance effective = provenance == null ? ChunkProvenance.NONE : provenance;
        if (effective.sourceUri() != null) {
            builder.setSourceUri(effective.sourceUri());
        }
        if (effective.revision() != null) {
            builder.setRevision(effective.revision());
        }
        if (effective.schemaVersion() != null) {
            builder.setSchemaVersion(effective.schemaVersion());
        }
        if (effective.address() != null) {
            if (docId != null && !docId.isBlank()
                    && !effective.address().getDocId().equals(docId)) {
                throw new IllegalArgumentException("provenance address doc_id '"
                        + effective.address().getDocId()
                        + "' does not match document doc_id '" + docId + "'");
            }
            builder.setAddress(effective.address());
        }
    }

    /**
     * Projects validated {@link ChunkEvidence} for one {@link Segment} of a
     * retained {@link Segmentation}.
     *
     * <p>Preserves explicit {@link OffsetUnit} and root-source
     * {@link SourceTextBinding}. When the bound source text is present on
     * {@code source.document()} (or carried inline as {@code DerivedText}),
     * verifies the SHA-256 digest, UTF-8 byte length, and exact sliced span text.
     * {@code source_field_path} (and the mapped {@code source_field}) are set only
     * after that check passed against the field; when the field or a parent
     * message of its path is not set on {@code source.document()}, the span
     * cannot be checked and the evidence carries neither.
     *
     * @param source document, segmentation, segment, mapping, and mapper context
     * @param provenance optional repository provenance
     * @return validated chunk evidence
     * @throws MappingException when the segmentation binding or span is invalid, or
     *         the field path resolves to a list or a non-string value
     */
    public static ChunkEvidence fromSegment(SegmentSource source, ChunkProvenance provenance)
            throws MappingException {
        Objects.requireNonNull(source, "source");
        Segmentation segmentation = source.segmentation();
        Segment segment = source.segment();
        if (!segmentation.hasSource() || !segmentation.getSource().hasBinding()) {
            throw new MappingException(
                    "Segmentation '" + segmentation.getSegmentationId()
                            + "' is missing source text binding",
                    "search_metadata.segmentations.source.binding");
        }
        TextSource textSource = segmentation.getSource();
        SourceTextBinding binding = textSource.getBinding();
        ChunkEvidence.Builder builder = ChunkEvidence.newBuilder()
                .setStartOffset(segment.getStart())
                .setEndOffset(segment.getEnd())
                .setOffsetUnit(segmentation.getOffsetUnit())
                .setSourceTextBinding(binding)
                .setContentDigest(sha256Hex(segment.getText().getBytes(StandardCharsets.UTF_8)))
                .setSegmentationId(segmentation.getSegmentationId());
        if (!segmentation.getContentDigest().isEmpty()) {
            builder.setSegmentationDigest(segmentation.getContentDigest());
        }
        if (segmentation.hasLineage() && hasAnyLineageField(segmentation.getLineage())) {
            builder.setLineage(segmentation.getLineage());
        }
        bindSegmentSource(source, textSource, binding, builder);
        ChunkProvenance effective =
                (provenance == null ? ChunkProvenance.NONE : provenance)
                        .withDocument(source.document());
        try {
            applyProvenance(builder, effective, source.document().getDocId());
            return checked(builder.build());
        } catch (IllegalArgumentException | IOException e) {
            throw new MappingException(
                    "Invalid chunk evidence for segment '" + segment.getSegmentId()
                            + "' in segmentation '" + segmentation.getSegmentationId()
                            + "': " + e.getMessage(),
                    e,
                    "search_metadata.segmentations");
        }
    }

    /**
     * Slices {@code sourceText} across the half-open range
     * {@code [startOffset, endOffset)} in the declared {@link OffsetUnit},
     * refusing mid-character UTF-8 continuation bytes, split UTF-16 surrogate
     * pairs, and out-of-bounds spans.
     *
     * @param sourceText complete root source text
     * @param unit declared offset unit
     * @param startOffset inclusive start in {@code unit}
     * @param endOffset exclusive end in {@code unit}
     * @return exact matched substring
     * @throws IllegalArgumentException when arguments are null, unit is
     *         unspecified, or offsets are out of bounds or misaligned
     */
    public static String sliceSpan(
            String sourceText, OffsetUnit unit, long startOffset, long endOffset) {
        Objects.requireNonNull(sourceText, "sourceText");
        Objects.requireNonNull(unit, "unit");
        if (startOffset < 0 || endOffset < startOffset) {
            throw new IllegalArgumentException(
                    "invalid span [" + startOffset + ", " + endOffset + ")");
        }
        return switch (unit) {
            case OFFSET_UNIT_UTF8_BYTE -> sliceUtf8(sourceText, startOffset, endOffset);
            case OFFSET_UNIT_UTF16_CODE_UNIT -> sliceUtf16(sourceText, startOffset, endOffset);
            case OFFSET_UNIT_CODE_POINT -> sliceCodePoints(sourceText, startOffset, endOffset);
            case OFFSET_UNIT_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("unsupported offset unit: " + unit);
        };
    }

    /**
     * Verifies that {@code sourceText} hashes and measures to {@code binding}.
     *
     * @param sourceText complete candidate text
     * @param binding expected SHA-256 hex digest and UTF-8 byte length
     * @throws IllegalArgumentException when the UTF-8 byte length or SHA-256
     *         digest disagrees
     */
    public static void verifyBinding(String sourceText, SourceTextBinding binding) {
        Objects.requireNonNull(sourceText, "sourceText");
        Objects.requireNonNull(binding, "binding");
        byte[] utf8 = sourceText.getBytes(StandardCharsets.UTF_8);
        if (utf8.length != binding.getUtf8Length()) {
            throw new IllegalArgumentException("source text UTF-8 length " + utf8.length
                    + " does not match binding utf8_length " + binding.getUtf8Length());
        }
        String actualSha = sha256Hex(utf8);
        if (!actualSha.equalsIgnoreCase(binding.getResolvedTextSha256())) {
            throw new IllegalArgumentException("source text SHA-256 " + actualSha
                    + " does not match binding " + binding.getResolvedTextSha256());
        }
    }

    /** Computes lowercase SHA-256 hex over {@code bytes}. */
    public static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JDK SHA-256 is unavailable", e);
        }
    }

    private static void bindSegmentSource(
            SegmentSource source,
            TextSource textSource,
            SourceTextBinding binding,
            ChunkEvidence.Builder builder) throws MappingException {
        Segment segment = source.segment();
        OffsetUnit unit = source.segmentation().getOffsetUnit();
        if (textSource.hasDerived()) {
            String derivationId = textSource.getDerived().getDerivationId();
            builder.setDerivedTextId(derivationId);
            String derivedText = textSource.getDerived().getText();
            verifyLiveSpan(derivedText, binding, unit, segment,
                    "search_metadata.segmentations.source.derived");
            return;
        }
        if (textSource.hasFieldPath()) {
            String fieldPath = textSource.getFieldPath();
            // Defaults are read so an empty string field is verified as the
            // empty text it is, not skipped. A path under a repeated ancestor
            // throws here: a list of values is never one chunked text.
            Object resolved = MappingValues.readWhole(
                    source.fieldMapper(), source.document(), fieldPath, true);
            if (resolved == null) {
                // The field (an unset optional string) or one of its parent
                // messages is not set on the indexed document, for example a
                // part this read did not select, so the span cannot be checked
                // here. The evidence then claims no direct field binding: no
                // source_field_path, no source_field.
                return;
            }
            if (!(resolved instanceof String presentText)) {
                throw new MappingException("Segmentation '"
                        + source.segmentation().getSegmentationId() + "' sources text from "
                        + fieldPath + ", which is not a single string field ("
                        + resolved.getClass().getSimpleName() + ")", fieldPath);
            }
            verifyLiveSpan(presentText, binding, unit, segment, fieldPath);
            builder.setSourceFieldPath(fieldPath);
            var mapped = source.mapping().indexable().stream()
                    .filter(f -> f.path().equals(fieldPath))
                    .toList();
            if (mapped.size() == 1 && !mapped.getFirst().fieldName().isBlank()) {
                builder.setSourceField(mapped.getFirst().fieldName());
            }
        }
    }

    private static void verifyLiveSpan(
            String text,
            SourceTextBinding binding,
            OffsetUnit unit,
            Segment segment,
            String path) throws MappingException {
        try {
            verifyBinding(text, binding);
            String sliced = sliceSpan(text, unit, segment.getStart(), segment.getEnd());
            if (!sliced.equals(segment.getText())) {
                throw new MappingException("Segment '" + segment.getSegmentId()
                        + "' text does not match source span [" + segment.getStart()
                        + ", " + segment.getEnd() + ")", path);
            }
        } catch (IllegalArgumentException e) {
            throw new MappingException(
                    "Segment '" + segment.getSegmentId() + "' failed source verification: "
                            + e.getMessage(),
                    e,
                    path);
        }
    }

    private static void checkOriginSpecific(ChunkEvidence evidence) throws IOException {
        if (evidence.hasSegmentationId()) {
            if (evidence.getSegmentationId().isBlank()) {
                throw new IOException(
                        "invalid stored chunk evidence: segmentation_id must not be blank");
            }
            if (evidence.hasSegmentationDigest()
                    && !Formats.isSha256Hex(evidence.getSegmentationDigest())) {
                throw new IOException("invalid stored chunk evidence:"
                        + " segmentation_digest must be a SHA-256 hex digest");
            }
            if (evidence.hasLineage() && hasBlankLineageField(evidence.getLineage())) {
                throw new IOException(
                        "invalid stored chunk evidence: lineage fields must not be whitespace");
            }
            return;
        }
        if (evidence.getSourceField().isBlank()
                || !evidence.hasLineage()
                || evidence.getLineage().getProducerId().isBlank()
                || evidence.getLineage().getProducerVersion().isBlank()) {
            throw new IOException(
                    "invalid stored chunk evidence: missing source/unit/lineage or invalid offsets");
        }
        if (!Formats.isSha256Hex(evidence.getLineage().getConfigId())) {
            throw new IOException(
                    "invalid stored chunk evidence: lineage.config_id must be a SHA-256 hex digest");
        }
        if (evidence.hasSegmentationDigest() || evidence.hasDerivedTextId()) {
            throw new IOException("invalid stored chunk evidence:"
                    + " segmentation_digest and derived_text_id require segmentation_id");
        }
    }

    private static void checkOptionalProvenance(ChunkEvidence evidence) throws IOException {
        if (evidence.hasContentDigest() && !Formats.isSha256Hex(evidence.getContentDigest())) {
            throw new IOException(
                    "invalid stored chunk evidence: content_digest must be a SHA-256 hex digest");
        }
        if (evidence.hasSourceUri() && evidence.getSourceUri().isBlank()) {
            throw new IOException("invalid stored chunk evidence: source_uri must not be blank");
        }
        if (evidence.hasRevision() && evidence.getRevision() <= 0L) {
            throw new IOException("invalid stored chunk evidence: revision must be positive");
        }
        if (evidence.hasSchemaVersion() && evidence.getSchemaVersion().isBlank()) {
            throw new IOException(
                    "invalid stored chunk evidence: schema_version must not be blank");
        }
        if (evidence.hasAddress() && !ChunkProvenance.isCompleteAddress(evidence.getAddress())) {
            throw new IOException(
                    "invalid stored chunk evidence: address requires all four non-blank fields");
        }
    }

    private static boolean hasAnyLineageField(Lineage lineage) {
        return !lineage.getProducerId().isEmpty()
                || !lineage.getProducerVersion().isEmpty()
                || !lineage.getConfigId().isEmpty()
                || lineage.getDerivedFromSegmentationIdsCount() > 0
                || lineage.getDerivedFromEmbeddingSetsCount() > 0
                || lineage.hasCreatedAt();
    }

    private static boolean hasBlankLineageField(Lineage lineage) {
        return (!lineage.getProducerId().isEmpty() && lineage.getProducerId().isBlank())
                || (!lineage.getProducerVersion().isEmpty()
                        && lineage.getProducerVersion().isBlank())
                || (!lineage.getConfigId().isEmpty() && lineage.getConfigId().isBlank());
    }

    private static String sliceUtf8(String sourceText, long startOffset, long endOffset) {
        byte[] utf8 = sourceText.getBytes(StandardCharsets.UTF_8);
        if (endOffset > utf8.length) {
            throw new IllegalArgumentException("UTF-8 span [" + startOffset + ", " + endOffset
                    + ") exceeds UTF-8 length " + utf8.length);
        }
        int start = (int) startOffset;
        int end = (int) endOffset;
        if (isUtf8Continuation(utf8, start) || isUtf8Continuation(utf8, end)) {
            throw new IllegalArgumentException("UTF-8 span [" + start + ", " + end
                    + ") splits a multi-byte UTF-8 sequence");
        }
        return new String(utf8, start, end - start, StandardCharsets.UTF_8);
    }

    private static String sliceUtf16(String sourceText, long startOffset, long endOffset) {
        if (endOffset > sourceText.length()) {
            throw new IllegalArgumentException("UTF-16 span [" + startOffset + ", " + endOffset
                    + ") exceeds UTF-16 length " + sourceText.length());
        }
        int start = (int) startOffset;
        int end = (int) endOffset;
        if (splitsSurrogatePair(sourceText, start) || splitsSurrogatePair(sourceText, end)) {
            throw new IllegalArgumentException("UTF-16 span [" + start + ", " + end
                    + ") splits a UTF-16 surrogate pair");
        }
        return sourceText.substring(start, end);
    }

    private static String sliceCodePoints(String sourceText, long startOffset, long endOffset) {
        int total = sourceText.codePointCount(0, sourceText.length());
        if (endOffset > total) {
            throw new IllegalArgumentException("code-point span [" + startOffset + ", "
                    + endOffset + ") exceeds code-point length " + total);
        }
        int from = sourceText.offsetByCodePoints(0, (int) startOffset);
        int to = sourceText.offsetByCodePoints(from, (int) (endOffset - startOffset));
        return sourceText.substring(from, to);
    }

    private static boolean isUtf8Continuation(byte[] utf8, int index) {
        return index > 0 && index < utf8.length && (utf8[index] & 0xC0) == 0x80;
    }

    private static boolean splitsSurrogatePair(String text, int index) {
        return index > 0
                && index < text.length()
                && Character.isHighSurrogate(text.charAt(index - 1))
                && Character.isLowSurrogate(text.charAt(index));
    }
}
