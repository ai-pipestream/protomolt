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

        // Span covering "🚀e\u0301" -> UTF-8 [1, 8), UTF-16 [1, 5), code points [1, 4)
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

        // Mid-UTF-8 scalar (byte 2 is inside 🚀) must be refused
        assertThatThrownBy(() -> StepwiseEditChainMapper.convertSpan(
                text,
                new StepwiseEditChainMapper.Span(2, 5),
                OffsetUnit.OFFSET_UNIT_UTF8_BYTE,
                OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INVALID_OFFSET);

        // Mid-UTF-16 surrogate pair (index 2 splits 🚀) must be refused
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
        // View 0 (source, 10 bytes): "a" + "ﬁ" (3B: [1,4)) + " " (1B: [4,5)) + "e\u0301" (3B: [5,8)) + "XY" (2B: [8,10))
        // View 1 (normalized, parent=0):
        //   edit 1: "ﬁ" [1,4) -> "fi" [1,3)  (contraction 3 -> 2)
        //   edit 2: "e\u0301" [5,8) -> "é" [4,6) (contraction 3 -> 2)
        //   edit 3: delete "X" [8,9) -> "" [6,6)
        //   total child len = 7
        // View 2 (sibling chunk/annotated view, parent=0):
        //   edit 1: insert "[[" at [0,0) -> [0,2)
        //   total child len = 12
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

        // Exact mapping of "ﬁ" [1,4) from view 0 to view 1 -> [1,3) EXACT
        StepwiseEditChainMapper.MappedSpan fi =
                StepwiseEditChainMapper.mapSpan(chain, 0, 1, 1, 4);
        assertThat(fi).isEqualTo(
                new StepwiseEditChainMapper.MappedSpan(1, 3, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        // Widening: partial slice inside "fi" [1,2) in view 1 mapped to view 0 widens to [1,4)
        StepwiseEditChainMapper.MappedSpan partial =
                StepwiseEditChainMapper.mapSpan(chain, 1, 0, 1, 2);
        assertThat(partial).isEqualTo(
                new StepwiseEditChainMapper.MappedSpan(1, 4, NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED));

        // Deletion: "X" [8,9) in view 0 mapped to view 1 lands empty at [6,6) DELETED
        StepwiseEditChainMapper.MappedSpan deleted =
                StepwiseEditChainMapper.mapSpan(chain, 0, 1, 8, 9);
        assertThat(deleted).isEqualTo(
                new StepwiseEditChainMapper.MappedSpan(6, 6, NlpSpanOutcome.NLP_SPAN_OUTCOME_DELETED));

        // Insertion anchor: empty span [0,0) in view 0 stays before inserted "[[" at [0,0) in view 2
        StepwiseEditChainMapper.MappedSpan insertAnchor =
                StepwiseEditChainMapper.mapSpan(chain, 0, 2, 0, 0);
        assertThat(insertAnchor).isEqualTo(
                new StepwiseEditChainMapper.MappedSpan(0, 0, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));

        // Sibling LCA projection: "é" [4,6) in view 1 -> view 0 [5,8) -> view 2 [7,10) EXACT
        StepwiseEditChainMapper.MappedSpan sibling =
                StepwiseEditChainMapper.mapSpan(chain, 1, 2, 4, 6);
        assertThat(sibling).isEqualTo(
                new StepwiseEditChainMapper.MappedSpan(7, 10, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT));
    }

    @Test
    void coalescesManyToManyFragmentsAndDecodesMultiCountEditRuns() {
        // View 0: 6 bytes "aabbcc", View 1: 3 consecutive 2->1 contractions via count=3 -> 3 bytes "abc"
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

        // Two native fragments in view 0: [0,1) and [1,2) both widen to [0,1) in view 1 and coalesce
        List<NlpSpanFragment> projected = StepwiseEditChainMapper.projectFragments(
                chain,
                0,
                1,
                List.of(
                        new StepwiseEditChainMapper.Span(0, 1),
                        new StepwiseEditChainMapper.Span(1, 2),
                        new StepwiseEditChainMapper.Span(4, 6)),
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
}
