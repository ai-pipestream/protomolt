package ai.protomolt.proto.search.service;

import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.search.index.spi.MappingValues;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import com.google.protobuf.Message;
import ai.protomolt.proto.validate.ProtoValidator;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Projects evidence from the source actually passed to the index-time chunker. */
final class ChunkEvidenceProjection {
    static final String STORED_FIELD = "_protomolt_chunk_evidence";
    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    private ChunkEvidenceProjection() {}

    static ChunkEvidence checked(ChunkEvidence evidence) throws IOException {
        if (evidence.getStartOffset() < 0 || evidence.getEndOffset() < evidence.getStartOffset()
                || evidence.getOffsetUnit() == OffsetUnit.OFFSET_UNIT_UNSPECIFIED
                || evidence.getOffsetUnit() == OffsetUnit.UNRECOGNIZED
                || !evidence.hasSourceTextBinding() || evidence.getSourceField().isBlank()
                || !evidence.hasLineage() || evidence.getLineage().getProducerId().isBlank()
                || evidence.getLineage().getProducerVersion().isBlank()
                || evidence.getLineage().getConfigId().isBlank()
                || (evidence.hasSourceFieldPath() && evidence.getSourceFieldPath().isBlank())) {
            throw new IOException("invalid stored chunk evidence: missing source/unit/lineage or invalid offsets");
        }
        var verdict = VALIDATOR.validate(evidence.getSourceTextBinding());
        if (!verdict.valid()) {
            throw new IOException("invalid stored chunk evidence binding: " + verdict.violations());
        }
        return evidence;
    }

    static ChunkEvidence source(ServedMapping served, Message document, String text,
            ProtoFieldMapper mapper) {
        var lane = served.chunkLane();
        byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
        var evidence = ChunkEvidence.newBuilder()
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT)
                .setSourceField(lane.sourceField())
                .setSourceTextBinding(SourceTextBinding.newBuilder()
                        .setResolvedTextSha256(sha256(utf8)).setUtf8Length(utf8.length))
                .setLineage(Lineage.newBuilder()
                        .setProducerId(lane.policy().chunking().strategy())
                        .setProducerVersion(Integer.toString(lane.policy().chunking().strategyVersion()))
                        .setConfigId(lane.policy().digest()));
        var fields = served.mapping().fields().stream()
                .filter(field -> field.fieldName().equals(lane.sourceField())).toList();
        // An arbitrary callback may normalize or compose text. Only one exact
        // descriptor-mapped string can justify a path back into the document.
        if (fields.size() == 1) {
            String path = fields.getFirst().path();
            try {
                if (text.equals(MappingValues.read(mapper, document, path, true))) {
                    evidence.setSourceFieldPath(path);
                }
            } catch (MappingException e) {
                throw new IllegalArgumentException("cannot resolve chunk source '" + path + "'", e);
            }
        }
        return evidence.build();
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JDK SHA-256 is unavailable", e);
        }
    }
}
