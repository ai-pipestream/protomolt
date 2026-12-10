package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpEditChain;
import ai.protomolt.proto.nlp.v1.NlpEditRun;
import ai.protomolt.proto.nlp.v1.NlpFragmentMember;
import ai.protomolt.proto.nlp.v1.NlpSpanFragment;
import ai.protomolt.proto.nlp.v1.NlpSpanOutcome;
import ai.protomolt.proto.nlp.v1.NlpViewChain;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Stepwise bidirectional edit-chain mapper and coordinate unit converter matching
 * Turboembed's view-tree alignment semantics.
 *
 * <p>Spans map one alignment at a time up to the lowest common ancestor (LCA) and
 * down to the target view. A composed net alignment is never substituted because
 * empty-span anchoring at insertions and deletions differs.
 */
public final class StepwiseEditChainMapper {

    /** Half-open span [start, end) in a single coordinate unit. */
    public record Span(int start, int end) {
        public Span {
            if (start < 0 || end < start) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.INVALID_OFFSET,
                        "span bounds must satisfy 0 <= start <= end");
            }
        }

        public boolean isEmpty() {
            return start == end;
        }
    }

    /** Decoded single edit pair between a parent view and a child view in UTF-8 bytes. */
    public record Edit(int parentStart, int parentEnd, int childStart, int childEnd) {
    }

    /** Result of mapping a single byte span from one view to another. */
    public record MappedSpan(int startByte, int endByte, NlpSpanOutcome outcome) {
    }

    private record ViewNode(NlpViewChain view, List<Edit> edits) {
    }

    private StepwiseEditChainMapper() {
    }

    /** Validates the edit chain structure and decodes all view runs. */
    public static void validateChain(NlpEditChain chain) {
        indexViews(chain);
    }

    /** Decodes run-encoded edits for one view and validates ordering and bounds. */
    public static List<Edit> decodeRuns(NlpViewChain view, int parentTextLen) {
        Objects.requireNonNull(view, "view");
        List<Edit> decoded = new ArrayList<>();
        int prevParentEnd = 0;
        int prevChildEnd = 0;
        int childLen = view.getTextLen();
        for (NlpEditRun run : view.getEditsList()) {
            int count = run.getCount();
            int pWidth = run.getParentWidth();
            int cWidth = run.getChildWidth();
            if (count <= 0) {
                throw invalidChain("edit run count must be positive");
            }
            if (pWidth == 0 && cWidth == 0) {
                throw invalidChain("edit run cannot have zero width on both sides");
            }
            long pStart = Integer.toUnsignedLong(run.getParentStart());
            long cStart = Integer.toUnsignedLong(run.getChildStart());
            for (int k = 0; k < count; k++) {
                long ps = pStart + (long) k * pWidth;
                long pe = ps + pWidth;
                long cs = cStart + (long) k * cWidth;
                long ce = cs + cWidth;
                if (pe > parentTextLen || ce > childLen) {
                    throw invalidChain("edit run exceeds view byte length");
                }
                if (ps < prevParentEnd || cs < prevChildEnd) {
                    throw invalidChain("edit runs must be ordered and non-overlapping");
                }
                int parentGap = (int) (ps - prevParentEnd);
                int childGap = (int) (cs - prevChildEnd);
                if (parentGap != childGap) {
                    throw invalidChain("unchanged byte gap mismatch between parent and child");
                }
                decoded.add(new Edit((int) ps, (int) pe, (int) cs, (int) ce));
                prevParentEnd = (int) pe;
                prevChildEnd = (int) ce;
            }
        }
        int trailingParent = parentTextLen - prevParentEnd;
        int trailingChild = childLen - prevChildEnd;
        if (trailingParent != trailingChild) {
            throw invalidChain("trailing unchanged byte length mismatch between parent and child");
        }
        if (decoded.size() != view.getEditCount()) {
            throw invalidChain("view edit_count does not match decoded run total");
        }
        return List.copyOf(decoded);
    }

    /**
     * Maps a UTF-8 byte span [startByte, endByte) from {@code fromViewId} to
     * {@code toViewId} stepwise through their lowest common ancestor and computes
     * its exact, widened, or deleted outcome by round-trip verification.
     */
    public static MappedSpan mapSpan(
            NlpEditChain chain,
            int fromViewId,
            int toViewId,
            int startByte,
            int endByte) {
        Map<Integer, ViewNode> nodes = indexViews(chain);
        ViewNode source = requireView(nodes, fromViewId);
        requireView(nodes, toViewId);
        validateByteSpan(startByte, endByte, source.view().getTextLen());

        if (fromViewId == toViewId) {
            return new MappedSpan(startByte, endByte, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT);
        }

        Span projected = projectRaw(nodes, fromViewId, toViewId, new Span(startByte, endByte));
        NlpSpanOutcome outcome;
        if (startByte < endByte && projected.isEmpty()) {
            outcome = NlpSpanOutcome.NLP_SPAN_OUTCOME_DELETED;
        } else {
            Span roundTrip = projectRaw(nodes, toViewId, fromViewId, projected);
            if (roundTrip.start() == startByte && roundTrip.end() == endByte) {
                outcome = NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT;
            } else {
                outcome = NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED;
            }
        }
        return new MappedSpan(projected.start(), projected.end(), outcome);
    }

    /**
     * Projects native UTF-8 byte fragments from {@code fromViewId} onto {@code toViewId},
     * coalescing overlapping fragments or empty fragments touching/inside another into
     * many-to-many {@link NlpSpanFragment} entries with ascending member indices.
     */
    public static List<NlpSpanFragment> projectFragments(
            NlpEditChain chain,
            int fromViewId,
            int toViewId,
            List<Span> nativeByteFragments,
            String targetViewText,
            OffsetUnit targetUnit) {
        Objects.requireNonNull(nativeByteFragments, "nativeByteFragments");
        Objects.requireNonNull(targetUnit, "targetUnit");
        if (targetUnit == OffsetUnit.OFFSET_UNIT_UNSPECIFIED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_OFFSET,
                    "target offset unit must be specified");
        }
        List<ProjectedEntry> entries = new ArrayList<>(nativeByteFragments.size());
        for (int i = 0; i < nativeByteFragments.size(); i++) {
            Span nativeSpan = nativeByteFragments.get(i);
            MappedSpan mapped = mapSpan(chain, fromViewId, toViewId, nativeSpan.start(), nativeSpan.end());
            entries.add(new ProjectedEntry(mapped.startByte(), mapped.endByte(), i, mapped.outcome()));
        }
        entries.sort(Comparator
                .comparingInt(ProjectedEntry::start)
                .thenComparingInt(ProjectedEntry::end)
                .thenComparingInt(ProjectedEntry::nativeIndex));

        List<CoalescedGroup> groups = coalesce(entries);
        List<NlpSpanFragment> result = new ArrayList<>(groups.size());
        for (CoalescedGroup group : groups) {
            Span converted = convertFromUtf8Bytes(group.start, group.end, targetViewText, targetUnit);
            NlpSpanFragment.Builder builder = NlpSpanFragment.newBuilder()
                    .setStart(converted.start())
                    .setEnd(converted.end())
                    .setOutcome(group.outcome)
                    .setUnit(targetUnit);
            if (group.members.size() > 1) {
                group.members.sort(Comparator.comparingInt(NlpFragmentMember::getNativeIndex));
                builder.addAllMembers(group.members);
            }
            result.add(builder.build());
        }
        return List.copyOf(result);
    }

    /**
     * Converts a half-open span from {@code fromUnit} to {@code toUnit} on {@code text},
     * refusing out-of-bounds, inverted, mid-UTF-8-scalar, or mid-UTF-16-surrogate offsets.
     */
    public static Span convertSpan(String text, Span span, OffsetUnit fromUnit, OffsetUnit toUnit) {
        Objects.requireNonNull(text, "text");
        Objects.requireNonNull(span, "span");
        if (fromUnit == OffsetUnit.OFFSET_UNIT_UNSPECIFIED
                || toUnit == OffsetUnit.OFFSET_UNIT_UNSPECIFIED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_OFFSET,
                    "offset units must be specified");
        }
        if (fromUnit == toUnit) {
            validateOffset(text, span.start(), fromUnit);
            validateOffset(text, span.end(), fromUnit);
            return span;
        }
        int startUtf16 = toUtf16Index(text, span.start(), fromUnit);
        int endUtf16 = toUtf16Index(text, span.end(), fromUnit);
        int outStart = fromUtf16Index(text, startUtf16, toUnit);
        int outEnd = fromUtf16Index(text, endUtf16, toUnit);
        return new Span(outStart, outEnd);
    }

    private static Span convertFromUtf8Bytes(
            int startByte, int endByte, String targetViewText, OffsetUnit targetUnit) {
        if (targetUnit == OffsetUnit.OFFSET_UNIT_UTF8_BYTE) {
            return new Span(startByte, endByte);
        }
        if (targetViewText == null) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_OFFSET,
                    "target view text is required to convert offsets outside UTF-8 bytes");
        }
        return convertSpan(targetViewText, new Span(startByte, endByte),
                OffsetUnit.OFFSET_UNIT_UTF8_BYTE, targetUnit);
    }

    private static Map<Integer, ViewNode> indexViews(NlpEditChain chain) {
        Objects.requireNonNull(chain, "chain");
        if (chain.getMappingSchemaVersion() <= 0) {
            throw invalidChain("mapping_schema_version must be positive");
        }
        if (chain.getViewsCount() == 0) {
            throw invalidChain("edit chain must include the source view");
        }
        Map<Integer, ViewNode> nodes = new HashMap<>();
        for (int i = 0; i < chain.getViewsCount(); i++) {
            NlpViewChain view = chain.getViews(i);
            int viewId = view.getViewId();
            if (nodes.containsKey(viewId)) {
                throw invalidChain("duplicate view_id in edit chain: " + viewId);
            }
            if (i == 0) {
                if (viewId != 0 || view.hasParentViewId() || view.getEditsCount() != 0 || view.getEditCount() != 0) {
                    throw invalidChain("first view must be source view 0 with no parent or edits");
                }
                nodes.put(0, new ViewNode(view, List.of()));
            } else {
                if (!view.hasParentViewId()) {
                    throw invalidChain("derived view must specify parent_view_id: " + viewId);
                }
                ViewNode parent = nodes.get(view.getParentViewId());
                if (parent == null) {
                    throw invalidChain("derived view must appear after its parent: " + viewId);
                }
                List<Edit> decoded = decodeRuns(view, parent.view().getTextLen());
                nodes.put(viewId, new ViewNode(view, decoded));
            }
        }
        return nodes;
    }

    private static ViewNode requireView(Map<Integer, ViewNode> nodes, int viewId) {
        ViewNode node = nodes.get(viewId);
        if (node == null) {
            throw invalidChain("unknown view_id: " + viewId);
        }
        return node;
    }

    private static void validateByteSpan(int start, int end, int textLen) {
        if (start < 0 || end < start || end > textLen) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_OFFSET,
                    "byte span [" + start + ", " + end + ") out of bounds for length " + textLen);
        }
    }

    private static Span projectRaw(
            Map<Integer, ViewNode> nodes, int fromViewId, int toViewId, Span span) {
        List<Integer> fromAncestors = ancestorPathToRoot(nodes, fromViewId);
        List<Integer> toAncestors = ancestorPathToRoot(nodes, toViewId);
        int lca = findLca(fromAncestors, toAncestors);

        Span current = span;
        int cursor = fromViewId;
        while (cursor != lca) {
            ViewNode node = nodes.get(cursor);
            current = mapChildToParent(node.edits(), current);
            cursor = node.view().getParentViewId();
        }
        List<Integer> downPath = new ArrayList<>();
        cursor = toViewId;
        while (cursor != lca) {
            downPath.add(cursor);
            cursor = nodes.get(cursor).view().getParentViewId();
        }
        for (int i = downPath.size() - 1; i >= 0; i--) {
            ViewNode child = nodes.get(downPath.get(i));
            current = mapParentToChild(child.edits(), current);
        }
        return current;
    }

    private static List<Integer> ancestorPathToRoot(Map<Integer, ViewNode> nodes, int viewId) {
        List<Integer> path = new ArrayList<>();
        int cursor = viewId;
        while (true) {
            path.add(cursor);
            NlpViewChain view = nodes.get(cursor).view();
            if (!view.hasParentViewId()) {
                break;
            }
            cursor = view.getParentViewId();
        }
        return path;
    }

    private static int findLca(List<Integer> fromPath, List<Integer> toPath) {
        for (int candidate : fromPath) {
            if (toPath.contains(candidate)) {
                return candidate;
            }
        }
        throw invalidChain("views do not share a common ancestor");
    }

    private static Span mapParentToChild(List<Edit> edits, Span span) {
        if (span.isEmpty()) {
            int pos = mapPoint(edits, span.start(), true, true);
            return new Span(pos, pos);
        }
        int start = mapPoint(edits, span.start(), true, true);
        int end = mapPoint(edits, span.end(), true, false);
        return new Span(start, Math.max(start, end));
    }

    private static Span mapChildToParent(List<Edit> edits, Span span) {
        if (span.isEmpty()) {
            int pos = mapPoint(edits, span.start(), false, true);
            return new Span(pos, pos);
        }
        int start = mapPoint(edits, span.start(), false, true);
        int end = mapPoint(edits, span.end(), false, false);
        return new Span(start, Math.max(start, end));
    }

    private static int mapPoint(List<Edit> edits, int offset, boolean parentToChild, boolean isStart) {
        int delta = 0;
        for (Edit edit : edits) {
            int srcStart = parentToChild ? edit.parentStart() : edit.childStart();
            int srcEnd = parentToChild ? edit.parentEnd() : edit.childEnd();
            int dstStart = parentToChild ? edit.childStart() : edit.parentStart();
            int dstEnd = parentToChild ? edit.childEnd() : edit.parentEnd();

            if (offset < srcStart) {
                return offset + delta;
            }
            if (srcStart == srcEnd) {
                // Insertion on the destination side: empty anchor stays before inserted bytes.
                if (offset == srcStart) {
                    return dstStart;
                }
            } else {
                if (isStart) {
                    if (offset >= srcStart && offset < srcEnd) {
                        return dstStart;
                    }
                } else {
                    if (offset > srcStart && offset <= srcEnd) {
                        return dstEnd;
                    }
                }
            }
            delta = dstEnd - srcEnd;
        }
        return offset + delta;
    }

    private record ProjectedEntry(int start, int end, int nativeIndex, NlpSpanOutcome outcome) {
    }

    private static final class CoalescedGroup {
        int start;
        int end;
        NlpSpanOutcome outcome;
        final List<NlpFragmentMember> members = new ArrayList<>();

        CoalescedGroup(ProjectedEntry first) {
            this.start = first.start();
            this.end = first.end();
            this.outcome = first.outcome();
            this.members.add(NlpFragmentMember.newBuilder()
                    .setNativeIndex(first.nativeIndex())
                    .setOutcome(first.outcome())
                    .build());
        }

        boolean shouldCoalesce(ProjectedEntry next) {
            boolean nextEmpty = next.start() == next.end();
            boolean curEmpty = this.start == this.end;
            if (nextEmpty || curEmpty) {
                return next.start() <= this.end;
            }
            return next.start() < this.end;
        }

        void merge(ProjectedEntry next) {
            this.end = Math.max(this.end, next.end());
            this.outcome = combineOutcome(this.outcome, next.outcome());
            this.members.add(NlpFragmentMember.newBuilder()
                    .setNativeIndex(next.nativeIndex())
                    .setOutcome(next.outcome())
                    .build());
        }
    }

    private static List<CoalescedGroup> coalesce(List<ProjectedEntry> entries) {
        List<CoalescedGroup> groups = new ArrayList<>();
        for (ProjectedEntry entry : entries) {
            if (groups.isEmpty() || !groups.get(groups.size() - 1).shouldCoalesce(entry)) {
                groups.add(new CoalescedGroup(entry));
            } else {
                groups.get(groups.size() - 1).merge(entry);
            }
        }
        return groups;
    }

    private static NlpSpanOutcome combineOutcome(NlpSpanOutcome a, NlpSpanOutcome b) {
        if (a == NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED
                || b == NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED) {
            return NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED;
        }
        if (a == NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT
                || b == NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT) {
            return NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT;
        }
        return NlpSpanOutcome.NLP_SPAN_OUTCOME_DELETED;
    }

    private static void validateOffset(String text, int offset, OffsetUnit unit) {
        toUtf16Index(text, offset, unit);
    }

    private static int toUtf16Index(String text, int offset, OffsetUnit unit) {
        return switch (unit) {
            case OFFSET_UNIT_UTF16_CODE_UNIT -> {
                if (offset < 0 || offset > text.length()) {
                    throw invalidOffset("UTF-16 offset out of bounds: " + offset);
                }
                if (offset > 0 && offset < text.length()
                        && Character.isHighSurrogate(text.charAt(offset - 1))
                        && Character.isLowSurrogate(text.charAt(offset))) {
                    throw invalidOffset("UTF-16 offset splits surrogate pair: " + offset);
                }
                yield offset;
            }
            case OFFSET_UNIT_CODE_POINT -> {
                int total = text.codePointCount(0, text.length());
                if (offset < 0 || offset > total) {
                    throw invalidOffset("code point offset out of bounds: " + offset);
                }
                yield text.offsetByCodePoints(0, offset);
            }
            case OFFSET_UNIT_UTF8_BYTE -> {
                byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
                if (offset < 0 || offset > utf8.length) {
                    throw invalidOffset("UTF-8 byte offset out of bounds: " + offset);
                }
                if (offset < utf8.length && (utf8[offset] & 0xC0) == 0x80) {
                    throw invalidOffset("UTF-8 byte offset splits multi-byte scalar: " + offset);
                }
                yield new String(utf8, 0, offset, StandardCharsets.UTF_8).length();
            }
            default -> throw invalidOffset("unsupported offset unit: " + unit);
        };
    }

    private static int fromUtf16Index(String text, int utf16Index, OffsetUnit unit) {
        return switch (unit) {
            case OFFSET_UNIT_UTF16_CODE_UNIT -> utf16Index;
            case OFFSET_UNIT_CODE_POINT -> text.codePointCount(0, utf16Index);
            case OFFSET_UNIT_UTF8_BYTE ->
                    text.substring(0, utf16Index).getBytes(StandardCharsets.UTF_8).length;
            default -> throw invalidOffset("unsupported offset unit: " + unit);
        };
    }

    private static NlpRetentionException invalidChain(String message) {
        return new NlpRetentionException(NlpRetentionException.Code.INVALID_EDIT_CHAIN, message);
    }

    private static NlpRetentionException invalidOffset(String message) {
        return new NlpRetentionException(NlpRetentionException.Code.INVALID_OFFSET, message);
    }
}
