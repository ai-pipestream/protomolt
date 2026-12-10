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
 * down to the target view directly over compressed {@link NlpEditRun} spans in O(runs)
 * time and O(1) extra memory without expanding runs into individual edit objects.
 */
public final class StepwiseEditChainMapper {

    /** Maximum number of views permitted in a single edit chain. */
    public static final int MAX_VIEWS = 1_024;
    /** Maximum number of compressed edit runs permitted in one view. */
    public static final int MAX_RUNS_PER_VIEW = 65_536;
    /** Maximum total compressed edit runs permitted across an entire edit chain. */
    public static final int MAX_TOTAL_RUNS = 262_144;
    /** Maximum unsigned 32-bit byte offset representable by protobuf uint32. */
    public static final long MAX_UINT32 = 0xFFFF_FFFFL;

    /** Half-open span [start, end) in a single signed coordinate unit. */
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

    /** Half-open unsigned 32-bit UTF-8 byte span [start, end). */
    public record UnsignedSpan(long start, long end) {
        public UnsignedSpan {
            if (start < 0 || end < start || end > MAX_UINT32) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.INVALID_OFFSET,
                        "unsigned byte span bounds must satisfy 0 <= start <= end <= 2^32 - 1");
            }
        }

        public boolean isEmpty() {
            return start == end;
        }
    }

    /** Result of mapping a single signed byte span from one view to another. */
    public record MappedSpan(int startByte, int endByte, NlpSpanOutcome outcome) {}

    /** Result of mapping a single unsigned 32-bit byte span from one view to another. */
    public record UnsignedMappedSpan(long startByte, long endByte, NlpSpanOutcome outcome) {}

    /** Validated compressed edit run keeping O(1) memory regardless of {@code count}. */
    record ValidatedRun(
            long parentStart,
            long parentWidth,
            long parentEnd,
            long childStart,
            long childWidth,
            long childEnd,
            long count) {
    }

    private record ViewNode(NlpViewChain view, long textLen, List<ValidatedRun> runs) {}

    private StepwiseEditChainMapper() {}

    /** Validates the edit chain structure and compressed runs without expanding them. */
    public static void validateChain(NlpEditChain chain) {
        indexViews(chain);
    }

    /** Validates compressed edit runs for one view in O(runs) time and memory. */
    static List<ValidatedRun> validateRuns(NlpViewChain view, long parentTextLen) {
        Objects.requireNonNull(view, "view");
        int runCount = view.getEditsCount();
        if (runCount > MAX_RUNS_PER_VIEW) {
            throw invalidChain("view edit run count exceeds maximum: " + runCount);
        }
        long childTextLen = Integer.toUnsignedLong(view.getTextLen());
        long prevParentEnd = 0;
        long prevChildEnd = 0;
        long totalEdits = 0;
        List<ValidatedRun> validated = new ArrayList<>(runCount);
        for (int i = 0; i < runCount; i++) {
            NlpEditRun run = view.getEdits(i);
            long count = Integer.toUnsignedLong(run.getCount());
            long pWidth = Integer.toUnsignedLong(run.getParentWidth());
            long cWidth = Integer.toUnsignedLong(run.getChildWidth());
            long pStart = Integer.toUnsignedLong(run.getParentStart());
            long cStart = Integer.toUnsignedLong(run.getChildStart());
            if (count == 0) {
                throw invalidChain("edit run count must be positive");
            }
            if (pWidth == 0 && cWidth == 0) {
                throw invalidChain("edit run cannot have zero width on both sides");
            }
            if (pStart > parentTextLen || cStart > childTextLen) {
                throw invalidChain("edit run start exceeds view byte length");
            }
            long pSpan = checkedRunSpan(count, pWidth, parentTextLen - pStart);
            long cSpan = checkedRunSpan(count, cWidth, childTextLen - cStart);
            long pEnd = pStart + pSpan;
            long cEnd = cStart + cSpan;
            if (pStart < prevParentEnd || cStart < prevChildEnd) {
                throw invalidChain("edit runs must be ordered and non-overlapping");
            }
            if ((pStart - prevParentEnd) != (cStart - prevChildEnd)) {
                throw invalidChain("unchanged byte gap mismatch between parent and child");
            }
            if (totalEdits > MAX_UINT32 - count) {
                throw invalidChain("total edit count overflows uint32");
            }
            totalEdits += count;
            validated.add(new ValidatedRun(pStart, pWidth, pEnd, cStart, cWidth, cEnd, count));
            prevParentEnd = pEnd;
            prevChildEnd = cEnd;
        }
        if ((parentTextLen - prevParentEnd) != (childTextLen - prevChildEnd)) {
            throw invalidChain("trailing unchanged byte length mismatch between parent and child");
        }
        if (totalEdits != Integer.toUnsignedLong(view.getEditCount())) {
            throw invalidChain("view edit_count does not match compressed run total");
        }
        return List.copyOf(validated);
    }

    /**
     * Maps a signed UTF-8 byte span [startByte, endByte) from {@code fromViewId} to
     * {@code toViewId} stepwise through their lowest common ancestor.
     */
    public static MappedSpan mapSpan(
            NlpEditChain chain, int fromViewId, int toViewId, int startByte, int endByte) {
        if (startByte < 0 || endByte < startByte) {
            throw invalidOffset("byte span [" + startByte + ", " + endByte + ") must be non-negative");
        }
        UnsignedMappedSpan mapped = mapUnsignedSpan(chain, fromViewId, toViewId, startByte, endByte);
        if (mapped.startByte() > Integer.MAX_VALUE || mapped.endByte() > Integer.MAX_VALUE) {
            throw invalidOffset("mapped byte offset exceeds signed 32-bit int range");
        }
        return new MappedSpan((int) mapped.startByte(), (int) mapped.endByte(), mapped.outcome());
    }

    /**
     * Maps an unsigned 32-bit UTF-8 byte span [startByte, endByte) from {@code fromViewId}
     * to {@code toViewId} stepwise through their lowest common ancestor in O(runs) time.
     */
    public static UnsignedMappedSpan mapUnsignedSpan(
            NlpEditChain chain, int fromViewId, int toViewId, long startByte, long endByte) {
        return mapUnsignedSpan(indexViews(chain), fromViewId, toViewId, startByte, endByte);
    }

    private static UnsignedMappedSpan mapUnsignedSpan(
            Map<Integer, ViewNode> nodes, int fromViewId, int toViewId, long startByte, long endByte) {
        ViewNode source = requireView(nodes, fromViewId);
        requireView(nodes, toViewId);
        validateUnsignedByteSpan(startByte, endByte, source.textLen());

        if (fromViewId == toViewId) {
            return new UnsignedMappedSpan(startByte, endByte, NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT);
        }

        UnsignedSpan projected = projectRaw(nodes, fromViewId, toViewId, new UnsignedSpan(startByte, endByte));
        NlpSpanOutcome outcome;
        if (startByte < endByte && projected.isEmpty()) {
            outcome = NlpSpanOutcome.NLP_SPAN_OUTCOME_DELETED;
        } else {
            UnsignedSpan roundTrip = projectRaw(nodes, toViewId, fromViewId, projected);
            if (roundTrip.start() == startByte && roundTrip.end() == endByte) {
                outcome = NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT;
            } else {
                outcome = NlpSpanOutcome.NLP_SPAN_OUTCOME_WIDENED;
            }
        }
        return new UnsignedMappedSpan(projected.start(), projected.end(), outcome);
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
            List<UnsignedSpan> nativeByteFragments,
            String targetViewText,
            OffsetUnit targetUnit) {
        Objects.requireNonNull(nativeByteFragments, "nativeByteFragments");
        Objects.requireNonNull(targetUnit, "targetUnit");
        if (targetUnit == OffsetUnit.OFFSET_UNIT_UNSPECIFIED) {
            throw invalidOffset("target offset unit must be specified");
        }
        Map<Integer, ViewNode> nodes = indexViews(chain);
        List<ProjectedEntry> entries = new ArrayList<>(nativeByteFragments.size());
        for (int i = 0; i < nativeByteFragments.size(); i++) {
            UnsignedSpan nativeSpan = nativeByteFragments.get(i);
            UnsignedMappedSpan mapped = mapUnsignedSpan(
                    nodes, fromViewId, toViewId, nativeSpan.start(), nativeSpan.end());
            entries.add(new ProjectedEntry(mapped.startByte(), mapped.endByte(), i, mapped.outcome()));
        }
        entries.sort(Comparator
                .comparingLong(ProjectedEntry::start)
                .thenComparingLong(ProjectedEntry::end)
                .thenComparingInt(ProjectedEntry::nativeIndex));

        List<CoalescedGroup> groups = coalesce(entries);
        List<NlpSpanFragment> result = new ArrayList<>(groups.size());
        for (CoalescedGroup group : groups) {
            UnsignedSpan converted = convertFromUtf8Bytes(group.start, group.end, targetViewText, targetUnit);
            NlpSpanFragment.Builder builder = NlpSpanFragment.newBuilder()
                    .setStart((int) converted.start())
                    .setEnd((int) converted.end())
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
            throw invalidOffset("offset units must be specified");
        }
        if (fromUnit == toUnit) {
            toUtf16Index(text, span.start(), fromUnit);
            toUtf16Index(text, span.end(), fromUnit);
            return span;
        }
        int startUtf16 = toUtf16Index(text, span.start(), fromUnit);
        int endUtf16 = toUtf16Index(text, span.end(), fromUnit);
        int outStart = fromUtf16Index(text, startUtf16, toUnit);
        int outEnd = fromUtf16Index(text, endUtf16, toUnit);
        return new Span(outStart, outEnd);
    }

    private static long checkedRunSpan(long count, long width, long remaining) {
        if (width == 0) {
            return 0;
        }
        if (count > remaining / width) {
            throw invalidChain("edit run exceeds view byte length");
        }
        return count * width;
    }

    private static UnsignedSpan convertFromUtf8Bytes(
            long startByte, long endByte, String targetViewText, OffsetUnit targetUnit) {
        if (targetUnit == OffsetUnit.OFFSET_UNIT_UTF8_BYTE) {
            return new UnsignedSpan(startByte, endByte);
        }
        if (targetViewText == null) {
            throw invalidOffset("target view text is required to convert offsets outside UTF-8 bytes");
        }
        if (endByte > Integer.MAX_VALUE) {
            throw invalidOffset("target byte span exceeds the Java text conversion range");
        }
        Span converted = convertSpan(targetViewText, new Span((int) startByte, (int) endByte),
                OffsetUnit.OFFSET_UNIT_UTF8_BYTE, targetUnit);
        return new UnsignedSpan(converted.start(), converted.end());
    }

    private static Map<Integer, ViewNode> indexViews(NlpEditChain chain) {
        Objects.requireNonNull(chain, "chain");
        if (chain.getMappingSchemaVersion() <= 0) {
            throw invalidChain("mapping_schema_version must be positive");
        }
        int viewCount = chain.getViewsCount();
        if (viewCount == 0) {
            throw invalidChain("edit chain must include the source view");
        }
        if (viewCount > MAX_VIEWS) {
            throw invalidChain("edit chain view count exceeds maximum: " + viewCount);
        }
        int totalRuns = 0;
        Map<Integer, ViewNode> nodes = new HashMap<>(viewCount * 2);
        for (int i = 0; i < viewCount; i++) {
            NlpViewChain view = chain.getViews(i);
            int viewId = view.getViewId();
            if (nodes.containsKey(viewId)) {
                throw invalidChain("duplicate view_id in edit chain: " + viewId);
            }
            totalRuns += view.getEditsCount();
            if (totalRuns > MAX_TOTAL_RUNS) {
                throw invalidChain("edit chain total run count exceeds maximum");
            }
            long viewLen = Integer.toUnsignedLong(view.getTextLen());
            if (i == 0) {
                if (viewId != 0 || view.hasParentViewId() || view.getEditsCount() != 0 || view.getEditCount() != 0) {
                    throw invalidChain("first view must be source view 0 with no parent or edits");
                }
                nodes.put(0, new ViewNode(view, viewLen, List.of()));
            } else {
                if (!view.hasParentViewId()) {
                    throw invalidChain("derived view must specify parent_view_id: " + viewId);
                }
                ViewNode parent = nodes.get(view.getParentViewId());
                if (parent == null) {
                    throw invalidChain("derived view must appear after its parent: " + viewId);
                }
                List<ValidatedRun> validated = validateRuns(view, parent.textLen());
                nodes.put(viewId, new ViewNode(view, viewLen, validated));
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

    private static void validateUnsignedByteSpan(long start, long end, long textLen) {
        if (start < 0 || end < start || end > textLen) {
            throw invalidOffset("byte span [" + start + ", " + end + ") out of bounds for length " + textLen);
        }
    }

    private static UnsignedSpan projectRaw(
            Map<Integer, ViewNode> nodes, int fromViewId, int toViewId, UnsignedSpan span) {
        List<Integer> fromAncestors = ancestorPathToRoot(nodes, fromViewId);
        List<Integer> toAncestors = ancestorPathToRoot(nodes, toViewId);
        int lca = findLca(fromAncestors, toAncestors);

        UnsignedSpan current = span;
        int cursor = fromViewId;
        while (cursor != lca) {
            ViewNode node = nodes.get(cursor);
            current = mapAlongRuns(node.runs(), current, false);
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
            current = mapAlongRuns(child.runs(), current, true);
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

    private static UnsignedSpan mapAlongRuns(
            List<ValidatedRun> runs, UnsignedSpan span, boolean parentToChild) {
        if (span.isEmpty()) {
            long pos = mapEmptyAnchor(runs, span.start(), parentToChild);
            return new UnsignedSpan(pos, pos);
        }
        long start = mapStart(runs, span.start(), parentToChild);
        long end = mapEnd(runs, span.end(), parentToChild);
        return new UnsignedSpan(start, Math.max(start, end));
    }

    private static long mapEmptyAnchor(List<ValidatedRun> runs, long offset, boolean parentToChild) {
        long delta = 0;
        for (ValidatedRun run : runs) {
            long srcStart = parentToChild ? run.parentStart() : run.childStart();
            long srcWidth = parentToChild ? run.parentWidth() : run.childWidth();
            long srcEnd = parentToChild ? run.parentEnd() : run.childEnd();
            long dstStart = parentToChild ? run.childStart() : run.parentStart();
            long dstWidth = parentToChild ? run.childWidth() : run.parentWidth();
            long dstEnd = parentToChild ? run.childEnd() : run.parentEnd();

            if (offset < srcStart) {
                return offset + delta;
            }
            if (srcWidth == 0) {
                if (offset == srcStart) {
                    return dstStart;
                }
            } else if (offset < srcEnd) {
                long k = (offset - srcStart) / srcWidth;
                return dstStart + k * dstWidth;
            }
            delta = dstEnd - srcEnd;
        }
        return offset + delta;
    }

    private static long mapStart(List<ValidatedRun> runs, long offset, boolean parentToChild) {
        long delta = 0;
        for (ValidatedRun run : runs) {
            long srcStart = parentToChild ? run.parentStart() : run.childStart();
            long srcWidth = parentToChild ? run.parentWidth() : run.childWidth();
            long srcEnd = parentToChild ? run.parentEnd() : run.childEnd();
            long dstStart = parentToChild ? run.childStart() : run.parentStart();
            long dstWidth = parentToChild ? run.childWidth() : run.parentWidth();
            long dstEnd = parentToChild ? run.childEnd() : run.parentEnd();

            if (offset < srcStart) {
                return offset + delta;
            }
            if (srcWidth > 0 && offset < srcEnd) {
                long k = (offset - srcStart) / srcWidth;
                return dstStart + k * dstWidth;
            }
            delta = dstEnd - srcEnd;
        }
        return offset + delta;
    }

    private static long mapEnd(List<ValidatedRun> runs, long offset, boolean parentToChild) {
        long delta = 0;
        for (ValidatedRun run : runs) {
            long srcStart = parentToChild ? run.parentStart() : run.childStart();
            long srcWidth = parentToChild ? run.parentWidth() : run.childWidth();
            long srcEnd = parentToChild ? run.parentEnd() : run.childEnd();
            long dstStart = parentToChild ? run.childStart() : run.parentStart();
            long dstWidth = parentToChild ? run.childWidth() : run.parentWidth();
            long dstEnd = parentToChild ? run.childEnd() : run.parentEnd();

            if (offset <= srcStart) {
                return offset + delta;
            }
            if (srcWidth > 0 && offset <= srcEnd) {
                long k = (offset - srcStart - 1) / srcWidth;
                return dstStart + (k + 1) * dstWidth;
            }
            delta = dstEnd - srcEnd;
        }
        return offset + delta;
    }

    private record ProjectedEntry(long start, long end, int nativeIndex, NlpSpanOutcome outcome) {}

    private static final class CoalescedGroup {
        long start;
        long end;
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
