package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.ParseStatus;
import ai.protomolt.proto.repo.v1.ParserResult;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.RevisionSelector;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;

/**
 * Authoritative {@link HistoricalNlpEnvelopeReader.ParseArtifactLookup} backed by
 * ProtoMolt's versioned {@link DocumentServiceGrpc} repository contract.
 *
 * <p>Reads the exact requested {@code (address, documentRevision)} selecting only
 * {@code DOCUMENT_PART_CORE} and {@code DOCUMENT_PART_PARSED}, verifies the returned
 * manifest address, revision and document identity, resolves the named {@link ParserResult} and source text body,
 * and computes the deterministic SHA-256 digest of the stored parse artifact.
 */
public final class RepositoryParseArtifactLookup
        implements HistoricalNlpEnvelopeReader.ParseArtifactLookup {

    private final DocumentServiceGrpc.DocumentServiceBlockingStub documents;

    /** Creates a lookup backed by a gRPC {@link Channel} to {@code DocumentService}. */
    public RepositoryParseArtifactLookup(Channel documentServiceChannel) {
        this(DocumentServiceGrpc.newBlockingStub(
                Objects.requireNonNull(documentServiceChannel, "documentServiceChannel")));
    }

    /** Creates a lookup backed by a configured {@code DocumentService} blocking stub. */
    public RepositoryParseArtifactLookup(DocumentServiceGrpc.DocumentServiceBlockingStub documents) {
        this.documents = Objects.requireNonNull(documents, "documents");
    }

    /**
     * {@inheritDoc}
     *
     * <p>Empty means missing: the repository has no such revision ({@code NOT_FOUND}) or
     * the revision has no parse result named {@code parseArtifactId}. Everything else is
     * not "missing" and throws: an answer for another address, revision or document is
     * {@code UNVERIFIED_PROVENANCE}; a tombstoned revision, a parse result that is
     * neither OK nor PARTIAL, or a revision without {@code search_metadata.body} is
     * {@code HISTORICAL_ARTIFACT_UNAVAILABLE}; a non-positive revision or blank parse
     * artifact id is {@code INVALID_BINDING}.
     */
    @Override
    public Optional<HistoricalNlpEnvelopeReader.HistoricalParseArtifact> find(
            NodeAddress address, long documentRevision, String parseArtifactId) {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(parseArtifactId, "parseArtifactId");
        if (documentRevision <= 0 || HexAndDigestSupport.isBlank(parseArtifactId)) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "parse artifact lookup needs a positive document_revision and a parse_artifact_id");
        }
        GetDocumentRequest request = GetDocumentRequest.newBuilder()
                .setAddress(address)
                .setRevision(RevisionSelector.newBuilder().setRevision(documentRevision))
                .setSelection(PartSelection.newBuilder()
                        .addSelectors(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .addSelectors(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_PARSED)))
                .build();
        GetDocumentResponse response;
        try {
            response = documents.getDocument(request);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return Optional.empty();
            }
            throw new NlpRetentionException(
                    NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                    "repository lookup failed with status " + e.getStatus().getCode(),
                    e);
        }
        if (response == null || !response.hasManifest() || !response.hasDocument()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.UNVERIFIED_PROVENANCE,
                    "repository answer carries no manifest or document for the requested revision");
        }
        if (!address.equals(response.getManifest().getAddress())
                || response.getManifest().getRevision() != documentRevision
                || !address.getDocId().equals(response.getDocument().getDocId())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.UNVERIFIED_PROVENANCE,
                    "repository answered for a different address, revision or document than requested");
        }
        if (response.getManifest().getTombstone()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                    "the requested document revision is a tombstone");
        }
        Document doc = response.getDocument();
        ParserResult parsed = doc.getParserResultsMap().get(parseArtifactId);
        if (parsed == null) {
            return Optional.empty();
        }
        if (parsed.getStatus() != ParseStatus.PARSE_STATUS_OK
                && parsed.getStatus() != ParseStatus.PARSE_STATUS_PARTIAL) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                    "parse artifact status " + parsed.getStatusValue() + " is neither OK nor PARTIAL");
        }
        if (!doc.hasSearchMetadata() || !doc.getSearchMetadata().hasBody()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                    "the requested document revision has no search_metadata.body source text");
        }
        byte[] digest = parseArtifactDigest(parsed);
        return Optional.of(new HistoricalNlpEnvelopeReader.HistoricalParseArtifact(
                parseArtifactId,
                digest,
                doc.getSearchMetadata().getBody()));
    }

    /** Computes the canonical deterministic SHA-256 digest of a stored {@link ParserResult}. */
    public static byte[] parseArtifactDigest(ParserResult parsed) {
        Objects.requireNonNull(parsed, "parsed");
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(parsed.getSerializedSize());
            CodedOutputStream cos = CodedOutputStream.newInstance(baos);
            cos.useDeterministicSerialization();
            parsed.writeTo(cos);
            cos.flush();
            return HexAndDigestSupport.sha256(baos.toByteArray());
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to deterministically serialize parse artifact for digest",
                    e);
        }
    }
}
