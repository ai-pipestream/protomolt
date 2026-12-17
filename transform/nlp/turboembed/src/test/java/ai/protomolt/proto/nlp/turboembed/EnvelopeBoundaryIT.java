package ai.protomolt.proto.nlp.turboembed;

import static ai.protomolt.proto.nlp.turboembed.NlpEnvelopeValidatorAndDigestTest.SAMPLE_TEXT;
import static ai.protomolt.proto.nlp.turboembed.NlpEnvelopeValidatorAndDigestTest.sampleEnvelope;
import static ai.protomolt.proto.nlp.v1.NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.nlp.v1.NlpAnnotationRecord;
import ai.protomolt.proto.nlp.v1.NlpArtifactKind;
import ai.protomolt.proto.nlp.v1.NlpEditRun;
import ai.protomolt.proto.nlp.v1.NlpSpanFragment;
import ai.protomolt.proto.nlp.v1.NlpSpanOutcome;
import ai.protomolt.proto.nlp.v1.NlpViewChain;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import turbo.audit.v1.PiiAccessEvent;

class EnvelopeBoundaryIT {
    @TempDir
    Path dir;

    @Test
    void rejectsSubstitutedRepositoryResponsesAtTheRequestedRevision() throws Exception {
        var binding = sampleEnvelope(NLP_PROCESSING_STATUS_COMPLETE, true, 0).getInputBinding();
        var address = binding.getDocumentAddress();
        String parseId = binding.getParseArtifactId();
        // A wrong answer is not a missing artifact: each refusal keeps its own reason.
        List<java.util.Map.Entry<NlpRetentionException.Code, Consumer<GetDocumentResponse.Builder>>> substitutions =
                List.of(
                        java.util.Map.entry(NlpRetentionException.Code.UNVERIFIED_PROVENANCE,
                                r -> r.getManifestBuilder().getAddressBuilder().setAccountId("other-account")),
                        java.util.Map.entry(NlpRetentionException.Code.UNVERIFIED_PROVENANCE,
                                r -> r.getManifestBuilder().setRevision(2)),
                        java.util.Map.entry(NlpRetentionException.Code.UNVERIFIED_PROVENANCE,
                                r -> r.getDocumentBuilder().setDocId("other-document")),
                        java.util.Map.entry(NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                                r -> r.getManifestBuilder().setTombstone(true)),
                        java.util.Map.entry(NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE,
                                r -> r.getDocumentBuilder().putParserResults(parseId,
                                        r.getDocument().getParserResultsOrThrow(parseId).toBuilder()
                                                .setStatusValue(99).build())));
        for (var substitution : substitutions) {
            try (var repo = new InProcessDocumentRepository(substitution.getValue())) {
                repo.putRevision(address, 1, parseId, SAMPLE_TEXT);
                assertThatThrownBy(() -> repo.lookup().find(address, 1, parseId))
                        .isInstanceOf(NlpRetentionException.class)
                        .extracting(e -> ((NlpRetentionException) e).code())
                        .isEqualTo(substitution.getKey());
            }
        }
        // Missing stays missing: no such revision, or no parse result of that name.
        try (var repo = new InProcessDocumentRepository()) {
            repo.putRevision(address, 1, parseId, SAMPLE_TEXT);
            assertThat(repo.lookup().find(address, 2, parseId)).isEmpty();
            assertThat(repo.lookup().find(address, 1, "no-such-parse")).isEmpty();
        }
    }

    @Test
    void sourceViewMustAgreeWithTheVerifiedInput() {
        var envelope = sampleEnvelope(NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        var view = envelope.getEditChain().getViews(0);
        for (var inconsistent : List.of(
                view.toBuilder().setTextLen(view.getTextLen() + 1).build(),
                view.toBuilder().setTextDigest(ByteString.copyFrom(new byte[32])).build())) {
            var altered = envelope.toBuilder()
                    .setEditChain(envelope.getEditChain().toBuilder().setViews(0, inconsistent))
                    .build();
            // Invalid, not incomplete: both checks report the digest mismatch itself.
            assertThatThrownBy(() -> NlpEnvelopeRetentionService.canPublishAsComplete(altered))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);
            assertThatThrownBy(() -> NlpEnvelopeRetentionService.requirePublishableComplete(altered))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);
        }
    }

    @Test
    void projectsLargeUnsignedByteOffsetsThroughTheHistoricalReader() throws Exception {
        try (var repo = new InProcessDocumentRepository()) {
            var initial = sampleEnvelope(NLP_PROCESSING_STATUS_COMPLETE, true, 1);
            var input = initial.getInputBinding();
            var address = input.getDocumentAddress();
            var parseId = input.getParseArtifactId();
            byte[] digest = repo.putRevision(address, 1, parseId, SAMPLE_TEXT);
            long insertion = 2_500_000_000L;
            var derived = NlpViewChain.newBuilder().setViewId(1).setParentViewId(0)
                    .setTextLen((int) (insertion + input.getSourceTextBinding().getUtf8Length()))
                    .setInstance("expanded").setEditCount(1)
                    .addEdits(NlpEditRun.newBuilder().setChildWidth((int) insertion).setCount(1));
            var span = NlpSpanFragment.newBuilder().setStart((int) (insertion + 1)).setEnd((int) (insertion + 4))
                    .setUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE).setOutcome(NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT);
            var envelope = initial.toBuilder()
                    .setInputBinding(input.toBuilder().setParseArtifactDigest(ByteString.copyFrom(digest)))
                    .setEditChain(initial.getEditChain().toBuilder().addViews(derived))
                    .addAnnotations(NlpAnnotationRecord.newBuilder().setNativeViewId(1).setLayer("turbo:pii")
                            .setCategory("PERSON").addSpans(span))
                    .build();
            new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(dir), repo.lookup()).retain(envelope);
            var reader = new HistoricalNlpEnvelopeReader(new FileNlpEnvelopeStore(dir), repo.lookup());
            var nativeView = reader.readHistorical(address, 1, parseId, 1, null, OffsetUnit.OFFSET_UNIT_UTF8_BYTE);
            assertThat(nativeView.projectedAnnotations().getFirst().projectedSpans()).containsExactly(span.build());
            var source = reader.readHistorical(address, 1, parseId, 0, null, OffsetUnit.OFFSET_UNIT_UTF8_BYTE);
            assertThat(source.projectedAnnotations().getFirst().projectedSpans())
                    .containsExactly(span.setStart(1).setEnd(4).build());
        }
    }

    @Test
    void reopensAnAcknowledgedEnvelopeLargerThan64MiB() throws Exception {
        try (var repo = new InProcessDocumentRepository()) {
            var initial = sampleEnvelope(NLP_PROCESSING_STATUS_COMPLETE, true, 0);
            var input = initial.getInputBinding();
            byte[] digest = repo.putRevision(input.getDocumentAddress(), 1, input.getParseArtifactId(), SAMPLE_TEXT);
            RetainedNlpEnvelope large = withLargeGraph(initial.toBuilder()
                    .setInputBinding(input.toBuilder().setParseArtifactDigest(ByteString.copyFrom(digest))).build());
            new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(dir), repo.lookup()).retain(large);
            var reopened = new FileNlpEnvelopeStore(dir);
            assertThat(reopened.findByOperationKey(
                            large.getInputBinding().getDocumentAddress(), large.getReceipt().getOperationKey())
                    .orElseThrow())
                    .isEqualTo(large);
        }
    }

    private static RetainedNlpEnvelope withLargeGraph(RetainedNlpEnvelope envelope) {
        byte[] graph = new byte[64 * 1024 * 1024];
        var evidence = TgrfDigestVerifier.verifyBytes(NlpArtifactKind.NLP_ARTIFACT_KIND_FULL_TGRF, 1, graph);
        return envelope.toBuilder()
                .setTgrfBytes(ByteString.copyFrom(graph))
                .setResultIdentity(envelope.getResultIdentity().toBuilder()
                        .setTgrfVerification(evidence)
                        .setResultId(HexAndDigestSupport.toLowerHex(evidence.getContentDigest().toByteArray())))
                .build();
    }

    @Test
    void refusesTrailingAndTruncatedBytesOnReopen() throws Exception {
        try (var repo = new InProcessDocumentRepository()) {
            var initial = sampleEnvelope(NLP_PROCESSING_STATUS_COMPLETE, true, 0);
            var input = initial.getInputBinding();
            byte[] digest = repo.putRevision(input.getDocumentAddress(), 1, input.getParseArtifactId(), SAMPLE_TEXT);
            var envelope = initial.toBuilder()
                    .setInputBinding(input.toBuilder().setParseArtifactDigest(ByteString.copyFrom(digest))).build();
            new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(dir), repo.lookup()).retain(envelope);
            Path record;
            try (var files = Files.walk(dir.resolve("records"))) {
                record = files.filter(p -> p.getFileName().toString().endsWith(".rec")).findFirst().orElseThrow();
            }
            long size = Files.size(record);
            Files.write(record, new byte[] {1}, StandardOpenOption.APPEND);
            assertUnreadable(envelope);
            try (var channel = Files.newByteChannel(record, StandardOpenOption.WRITE)) {
                channel.truncate(size - 1);
            }
            assertUnreadable(envelope);
        }
    }

    private void assertUnreadable(RetainedNlpEnvelope envelope) {
        assertThatThrownBy(() -> new FileNlpEnvelopeStore(dir)
                .findByOperationKey(
                        envelope.getInputBinding().getDocumentAddress(), envelope.getReceipt().getOperationKey()))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.STORAGE_FAILURE);
    }

    @Test
    void refusesToAcknowledgeAuditRecordsWhenDirectorySyncFailsEvenOnRetry() throws Exception {
        // Injected through the commit seam, not permission bits, which root ignores.
        var failSync = new java.util.concurrent.atomic.AtomicBoolean(false);
        var store = new FilePiiAuditStore(dir, stage -> {
            if (failSync.get() && stage == DurableFileSupport.Stage.DIRECTORY_SYNC) {
                throw new java.io.IOException("injected directory sync failure");
            }
        });
        var event = PiiAccessEvent.newBuilder().setOperationKey("release").build();
        var keyed = event.toBuilder().setEventId(TurboAuditEventId.compute(event)).build();
        failSync.set(true);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(() -> store.record(keyed))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.STORAGE_FAILURE);
        }
        failSync.set(false);
        assertThat(store.record(keyed)).isEqualTo(PiiAuditStore.RecordOutcome.IDEMPOTENT_REPLAY);
        assertThat(new FilePiiAuditStore(dir).listAll()).containsExactly(keyed);
    }

    @Test
    void auditCommitFailingBeforeTheRenameLeavesNothingAndAStaleTempIsRemovedOnOpen() throws Exception {
        var failWrite = new java.util.concurrent.atomic.AtomicBoolean(true);
        var store = new FilePiiAuditStore(dir, stage -> {
            if (failWrite.get() && stage == DurableFileSupport.Stage.TEMP_WRITTEN) {
                throw new java.io.IOException("injected failure after the temp write");
            }
        });
        var event = PiiAccessEvent.newBuilder().setOperationKey("release-2").build();
        var keyed = event.toBuilder().setEventId(TurboAuditEventId.compute(event)).build();
        assertThatThrownBy(() -> store.record(keyed))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.STORAGE_FAILURE);
        assertThat(store.listAll()).isEmpty();
        try (var files = Files.list(dir)) {
            assertThat(files.filter(p -> p.getFileName().toString().endsWith(".tmp")).toList()).isEmpty();
        }
        // A crash (no cleanup at all) leaves a temp file; the next open removes it.
        Path crashed = Files.writeString(dir.resolve(".audit-crashed.tmp"), "partial audit bytes");
        new FilePiiAuditStore(dir);
        assertThat(crashed).doesNotExist();
        failWrite.set(false);
        assertThat(store.record(keyed)).isEqualTo(PiiAuditStore.RecordOutcome.RECORDED_NEW);
    }
}
