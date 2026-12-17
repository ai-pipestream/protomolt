package ai.protomolt.proto.nlp.turboembed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.nlp.v1.NlpEditChain;
import ai.protomolt.proto.nlp.v1.NlpEditRun;
import ai.protomolt.proto.nlp.v1.NlpSpanFragment;
import ai.protomolt.proto.nlp.v1.NlpSpanOutcome;
import ai.protomolt.proto.nlp.v1.NlpViewChain;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class StepwiseEditChainMapperTest {

    @Test
    void convertsOffsetsAcrossUtf8Utf16AndCodePointsWithEmojiAndCombiningMarks() {
        // "A" (1B, 1u16, 1cp) + "🚀" (4B, 2u16, 1cp) + "e\u0301" (3B, 2u16, 2cp) + "Z" (1B, 1u16, 1cp)
        String text = "A\uD83D\uDE80e\u0301Z";
        assertThat(text.getBytes(StandardCharsets.UTF_8)).hasSize(9);

        StepwiseEditChainMapper.Span utf8 = new StepwiseEditChainMapper.Span(1, 8);
        StepwiseEditChainMapper.Span utf16 = StepwiseEditChainMapper.convertSpan(
                text, utf8, OffsetUnit.OFFSET_UNIT_UTF8_BYTE, OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT);
        assertThat(utf16).isEqualTo(new StepwiseEditChainMapper.Span(1, 5));

        StepwiseEditChainMapper.Span cp = StepwiseEditChainMapper.convertSpan(
                text, utf16, OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT, OffsetUnit.OFFSET_UNIT_CODE_POINT);
        assertThat(cp).isEqualTo(new StepwiseEditChainMapper.Span(1, 4));

        StepwiseEditChainMapper.Span backToUtf8 = StepwiseEditChainMapper.convertSpan(
                text, cp, OffsetUnit.OFFSET_UNIT_CODE_POINT, OffsetUnit.OFFSET_UNIT_UTF8_BYTE);
        assertThat(backToUtf8).isEqualTo(utf8);

        // Mid-UTF-8 scalar (byte 2 is inside rocket emoji) must be refused
        assertThatThrownBy(() -> StepwiseEditChainMapper.convertSpan(
                text,
                new StepwiseEditChainMapper.Span(2, 5),
                OffsetUnit.OFFSET_UNIT_UTF8_BYTE,
                OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INVALID_OFFSET);

        // Mid-UTF-16 surrogate pair (index 2 splits rocket emoji) must be refused
        assertThatThrownBy(() -> StepwiseEditChainMapper.convertSpan(
                text,
                new StepwiseEditChainMapper.Span(2, 5),
                OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT,
                OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INVALID_OFFSET);
    }

    @Test
    void mapsNormalizationExpansionContractionInsertionDeletionAndSiblingLca() {
        NlpEditChain chain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(0)
                        .setTextLen(10))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("norm")
                        .setParentViewId(0)
                        .setTextLen(7)
                        .setEditCount(3)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(1).setParentWidth(3)
                                .setChildStart(1).setChildWidth(2)
                                .setCount(1))
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(5).setParentWidth(3)
                                .setChildStart(4).setChildWidth(2)
                                .setCount(1))
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(8).setParentWidth(1)
                                .setChildStart(6).setChildWidth(0)
                                .setCount(1)))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(2)
                        .setInstance("chunk-prefix")
                        .setParentViewId(0)
                        .setTextLen(12)
                        .setEditCount(1)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(0).setParentWidth(0)
                                .setChildStart(0).setChildWidth(2)
                                .setCount(1)))
                .build();

        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 1, 4))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(1, 3, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        assertThat(StepwiseEditChainMapper.mapSpan(chain, 1, 0, 1, 2))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(1, 4, NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED));

        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 8, 9))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(6, 6, NlpSpanOutcome.NLP_SPAN_OUTCOME_DELETED));

        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 2, 0, 0))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(0, 0, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        // Non-empty span [0, 1) after insertion at 0 moves past the inserted prefix to [2, 3)
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 2, 0, 1))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(2, 3, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        assertThat(StepwiseEditChainMapper.mapSpan(chain, 1, 2, 4, 6))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(7, 10, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
    }

    @Test
    void matchesTurboembedInsertionAndDeletionBoundarySemantics() {
        // Matches Turboembed mapping-cases.txt "insertion_and_deletion":
        // view 0: "ab--cd" (6B)
        // view 1: "a bc\u200bd" (8B): [1,1)->[1,2), [2,4)->[3,3), [5,5)->[4,7)
        NlpEditChain chain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(6))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("spaced")
                        .setParentViewId(0)
                        .setTextLen(8)
                        .setEditCount(3)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(1).setParentWidth(0)
                                .setChildStart(1).setChildWidth(1)
                                .setCount(1))
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(2).setParentWidth(2)
                                .setChildStart(3).setChildWidth(0)
                                .setCount(1))
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(5).setParentWidth(0)
                                .setChildStart(4).setChildWidth(3)
                                .setCount(1)))
                .build();

        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 0, 1))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(0, 1, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 1, 1))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(1, 1, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 1, 2))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(2, 3, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 2, 4))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(3, 3, NlpSpanOutcome.NLP_SPAN_OUTCOME_DELETED));
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 1, 0, 0, 3))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(0, 2, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 1, 0, 3, 4))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(4, 5, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
    }

    @Test
    void coalescesManyToManyFragmentsAndProjectsCompressedMultiCountRuns() {
        NlpEditChain chain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(6))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("dedup")
                        .setParentViewId(0)
                        .setTextLen(3)
                        .setEditCount(3)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(0).setParentWidth(2)
                                .setChildStart(0).setChildWidth(1)
                                .setCount(3)))
                .build();

        List<NlpSpanFragment> projected = StepwiseEditChainMapper.projectFragments(
                chain,
                0,
                1,
                List.of(
                        new StepwiseEditChainMapper.UnsignedSpan(0, 1),
                        new StepwiseEditChainMapper.UnsignedSpan(1, 2),
                        new StepwiseEditChainMapper.UnsignedSpan(4, 6)),
                "abc",
                OffsetUnit.OFFSET_UNIT_UTF8_BYTE);

        assertThat(projected).hasSize(2);
        NlpSpanFragment coalesced = projected.get(0);
        assertThat(coalesced.getStart()).isEqualTo(0);
        assertThat(coalesced.getEnd()).isEqualTo(1);
        assertThat(coalesced.getOutcome()).isEqualTo(NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED);
        assertThat(coalesced.getMembersList()).hasSize(2);
        assertThat(coalesced.getMembers(0).getNativeIndex()).isEqualTo(0);
        assertThat(coalesced.getMembers(1).getNativeIndex()).isEqualTo(1);

        NlpSpanFragment exact = projected.get(1);
        assertThat(exact.getStart()).isEqualTo(2);
        assertThat(exact.getEnd()).isEqualTo(3);
        assertThat(exact.getOutcome()).isEqualTo(NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT);
        assertThat(exact.getMembersList()).isEmpty();
    }

    @Test
    void projectsHugeCompressedRunsInBoundedMemoryWithoutExpansion() {
        // 100,000 consecutive 2->1 contractions encoded as ONE compressed run
        int hugeCount = 100_000;
        NlpEditChain chain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(hugeCount * 2))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("compressed")
                        .setParentViewId(0)
                        .setTextLen(hugeCount)
                        .setEditCount(hugeCount)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(0).setParentWidth(2)
                                .setChildStart(0).setChildWidth(1)
                                .setCount(hugeCount)))
                .build();

        // Validation retains exactly 1 compressed ValidatedRun, never 100,000 objects
        List<StepwiseEditChainMapper.ValidatedRun> runs =
                StepwiseEditChainMapper.validateRuns(chain.getViews(1), hugeCount * 2L);
        assertThat(runs).hasSize(1);

        // Forward exact hit on edit index 50,000: [100000, 100002) -> [50000, 50001) EXACT
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 100_000, 100_002))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(
                        50_000, 50_001, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        // Partial hit inside edit index 99,999 widens cleanly
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 0, 1, 199_998, 199_999))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(
                        99_999, 100_000, NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED));

        // Reverse mapping from child [50000, 50001) -> parent [100000, 100002) EXACT
        assertThat(StepwiseEditChainMapper.mapSpan(chain, 1, 0, 50_000, 50_001))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(
                        100_000, 100_002, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        // 20-byte parent view with 100,000 zero-width insertions (20 -> 100,020) also stays O(1)
        NlpEditChain insertionChain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(20))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("insert-100k")
                        .setParentViewId(0)
                        .setTextLen(20 + hugeCount)
                        .setEditCount(hugeCount)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(10).setParentWidth(0)
                                .setChildStart(10).setChildWidth(1)
                                .setCount(hugeCount)))
                .build();
        assertThat(StepwiseEditChainMapper.validateRuns(insertionChain.getViews(1), 20L)).hasSize(1);
        assertThat(StepwiseEditChainMapper.mapSpan(insertionChain, 0, 1, 15, 20))
                .isEqualTo(new StepwiseEditChainMapper.MappedSpan(
                        100_015, 100_020, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
    }

    @Test
    void supportsUnsigned32BitOffsetsAboveSignedIntMaxAndRejectsMalformedRuns() {
        long baseLen = 2_500_000_000L;
        long editPos = 2_499_999_900L;
        NlpEditChain unsignedChain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen((int) baseLen))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("large-unsigned")
                        .setParentViewId(0)
                        .setTextLen((int) (baseLen - 2))
                        .setEditCount(1)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart((int) editPos).setParentWidth(4)
                                .setChildStart((int) editPos).setChildWidth(2)
                                .setCount(1)))
                .build();

        StepwiseEditChainMapper.UnsignedMappedSpan mapped = StepwiseEditChainMapper.mapUnsignedSpan(
                unsignedChain, 0, 1, editPos + 10, editPos + 20);
        assertThat(mapped).isEqualTo(new StepwiseEditChainMapper.UnsignedMappedSpan(
                editPos + 8, editPos + 18, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        // Overflowing count * width (> view length / uint32) must be rejected fail-closed
        NlpEditChain overflowChain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(100))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("overflow")
                        .setParentViewId(0)
                        .setTextLen(100)
                        .setEditCount(0x7FFF_FFFF)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(0).setParentWidth(4)
                                .setChildStart(0).setChildWidth(4)
                                .setCount(0x7FFF_FFFF)))
                .build();
        assertThatThrownBy(() -> StepwiseEditChainMapper.validateChain(overflowChain))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INVALID_EDIT_CHAIN);

        // Zero count run must be rejected fail-closed
        NlpEditChain zeroCountChain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(10))
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(1)
                        .setInstance("zero-count")
                        .setParentViewId(0)
                        .setTextLen(10)
                        .setEditCount(0)
                        .addEdits(NlpEditRun.newBuilder()
                                .setParentStart(0).setParentWidth(1)
                                .setChildStart(0).setChildWidth(1)
                                .setCount(0)))
                .build();
        assertThatThrownBy(() -> StepwiseEditChainMapper.validateChain(zeroCountChain))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INVALID_EDIT_CHAIN);

        // Excessive run count (> MAX_RUNS_PER_VIEW) rejected before processing
        NlpViewChain.Builder tooManyRuns = NlpViewChain.newBuilder()
                .setViewId(1)
                .setInstance("too-many")
                .setParentViewId(0)
                .setTextLen(StepwiseEditChainMapper.MAX_RUNS_PER_VIEW + 1)
                .setEditCount(StepwiseEditChainMapper.MAX_RUNS_PER_VIEW + 1);
        for (int i = 0; i <= StepwiseEditChainMapper.MAX_RUNS_PER_VIEW; i++) {
            tooManyRuns.addEdits(NlpEditRun.newBuilder()
                    .setParentStart(i).setParentWidth(1)
                    .setChildStart(i).setChildWidth(1)
                    .setCount(1));
        }
        NlpEditChain cappedChain = NlpEditChain.newBuilder()
                .setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder()
                        .setViewId(0)
                        .setTextLen(StepwiseEditChainMapper.MAX_RUNS_PER_VIEW + 1))
                .addViews(tooManyRuns)
                .build();
        assertThatThrownBy(() -> StepwiseEditChainMapper.validateChain(cappedChain))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INVALID_EDIT_CHAIN);
    }
}
