package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpAnnotationRecord;
import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.NlpSpanFragment;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.v1.NodeAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Historical parse-locked reader that interprets retained NLP envelopes against their
 * exact original document revision, parse artifact, and edit chain even after newer
 * revisions or models exist.
 *
 * <p>When a historical parse artifact is unavailable, mutated, or requires an unsupported
 * reader contract version, this reader fails explicitly and never silently reruns a
 * current model or attaches historical detections to newer text.
 */
public final class HistoricalNlpEnvelopeReader {

    /**
     * Authoritative historical parse artifact resolved for an exact document revision.
     */
    public record HistoricalParseArtifact(
            String parseArtifactId,
            byte[] parseArtifactDigest,
            String sourceText) {
        public HistoricalParseArtifact {
            Objects.requireNonNull(parseArtifactId, "parseArtifactId");
            Objects.requireNonNull(parseArtifactDigest, "parseArtifactDigest");
            Objects.requireNonNull(sourceText, "sourceText");
            parseArtifactDigest = parseArtifactDigest.clone();
        }
    }

    /** Callback resolving a historical parse artifact by exact address, revision, and id. */
    @FunctionalInterface
    public interface ParseArtifactLookup {
        Optional<HistoricalParseArtifact> find(
                NodeAddress address, long documentRevision, String parseArtifactId);
    }

    /** Findings-only projected annotation view carrying zero restricted PII values. */
    public record ProjectedAnnotation(
            String layer,
            String instance,
            int index,
            String category,
            List<NlpSpanFragment> projectedSpans) {
    }

    /** Result of reading a retained envelope locked to its historical parse artifact. */
    public record HistoricalReadResult(
            RetainedNlpEnvelope envelope,
            List<ProjectedAnnotation> projectedAnnotations) {
    }

    private final NlpEnvelopeStore store;
    private final ParseArtifactLookup artifactLookup;
    private final int maxSupportedReaderVersion;

    /** Creates a historical reader supporting up to {@link NlpEnvelopeValidator#CURRENT_READER_CONTRACT_VERSION}. */
    public HistoricalNlpEnvelopeReader(NlpEnvelopeStore store, ParseArtifactLookup artifactLookup) {
        this(store, artifactLookup, NlpEnvelopeValidator.CURRENT_READER_CONTRACT_VERSION);
    }

    /** Creates a historical reader with an explicit maximum supported reader contract version. */
    public HistoricalNlpEnvelopeReader(
            NlpEnvelopeStore store,
            ParseArtifactLookup artifactLookup,
            int maxSupportedReaderVersion) {
        this.store = Objects.requireNonNull(store, "store");
        this.artifactLookup = Objects.requireNonNull(artifactLookup, "artifactLookup");
        this.maxSupportedReaderVersion = maxSupportedReaderVersion;
    }

    /**
     * Reads the retained envelope for an exact historical revision and projects its
     * findings-only annotations into {@code targetViewId} and {@code targetUnit}.
     */
    public HistoricalReadResult readHistorical(
            NodeAddress address,
            long documentRevision,
            String parseArtifactId,
            int targetViewId,
            String targetViewText,
            OffsetUnit targetUnit) {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(parseArtifactId, "parseArtifactId");
        Objects.requireNonNull(targetUnit, "targetUnit");
        if (documentRevision <= 0) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "historical read requires an explicit positive document_revision");
        }
        RetainedNlpEnvelope envelope = store
                .findByAddressAndRevision(address, documentRevision, parseArtifactId)
                .orElseThrow(() -> new NlpRetentionException(
                        NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                        "no retained NLP envelope exists for requested revision and parse artifact"));

        if (envelope.getReaderContractVersion() > maxSupportedReaderVersion) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.UNSUPPORTED_READER_VERSION,
                    "retained envelope requires unsupported reader_contract_version: "
                            + envelope.getReaderContractVersion());
        }
        NlpEnvelopeValidator.validate(envelope);

        NlpInputBinding binding = envelope.getInputBinding();
        HistoricalParseArtifact historicalArtifact = artifactLookup
                .find(address, documentRevision, parseArtifactId)
                .orElseThrow(() -> new NlpRetentionException(
                        NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                        "historical parse artifact is unavailable; refusing to rerun current model"));

        verifyHistoricalArtifactMatchesBinding(binding, historicalArtifact);

        if (targetViewId == 0 && targetViewText != null && !targetViewText.equals(historicalArtifact.sourceText())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "source view text differs from the verified historical artifact");
        }
        String resolvedTargetText = targetViewId == 0 ? historicalArtifact.sourceText() : targetViewText;

        List<ProjectedAnnotation> projected = new ArrayList<>(envelope.getAnnotationsCount());
        for (NlpAnnotationRecord record : envelope.getAnnotationsList()) {
            List<StepwiseEditChainMapper.Span> nativeByteSpans = extractUtf8Spans(
                    record, historicalArtifact.sourceText());
            List<NlpSpanFragment> fragments = StepwiseEditChainMapper.projectFragments(
                    envelope.getEditChain(),
                    record.getNativeViewId(),
                    targetViewId,
                    nativeByteSpans,
                    resolvedTargetText,
                    targetUnit);
            projected.add(new ProjectedAnnotation(
                    record.getLayer(),
                    record.getInstance(),
                    record.getIndex(),
                    record.getCategory(),
                    fragments));
        }
        return new HistoricalReadResult(envelope, List.copyOf(projected));
    }

    private static void verifyHistoricalArtifactMatchesBinding(
            NlpInputBinding binding, HistoricalParseArtifact artifact) {
        if (!binding.getParseArtifactId().equals(artifact.parseArtifactId())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "historical parse_artifact_id does not match retained binding");
        }
        if (!Arrays.equals(binding.getParseArtifactDigest().toByteArray(), artifact.parseArtifactDigest())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "historical parse_artifact_digest changed; refusing to attach old detections");
        }
        byte[] sourceBytes = artifact.sourceText().getBytes(StandardCharsets.UTF_8);
        String computedSha256 = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256(sourceBytes));
        if (!computedSha256.equals(binding.getSourceTextBinding().getResolvedTextSha256())
                || sourceBytes.length != binding.getSourceTextBinding().getUtf8Length()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "historical source text does not match retained SourceTextBinding");
        }
    }

    private static List<StepwiseEditChainMapper.Span> extractUtf8Spans(
            NlpAnnotationRecord record, String sourceText) {
        List<StepwiseEditChainMapper.Span> spans = new ArrayList<>(record.getSpansCount());
        for (NlpSpanFragment fragment : record.getSpansList()) {
            StepwiseEditChainMapper.Span raw = new StepwiseEditChainMapper.Span(
                    fragment.getStart(), fragment.getEnd());
            if (fragment.getUnit() == OffsetUnit.OFFSET_UNIT_UTF8_BYTE) {
                spans.add(raw);
            } else if (record.getNativeViewId() == 0) {
                spans.add(StepwiseEditChainMapper.convertSpan(
                        sourceText, raw, fragment.getUnit(), OffsetUnit.OFFSET_UNIT_UTF8_BYTE));
            } else {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.INVALID_OFFSET,
                        "non-source view spans must be stored in UTF-8 byte coordinates");
            }
        }
        return spans;
    }
}
