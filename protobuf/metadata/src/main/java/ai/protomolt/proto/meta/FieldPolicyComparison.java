package ai.protomolt.proto.meta;

import ai.protomolt.proto.validate.model.BytesConstraints;
import ai.protomolt.proto.validate.model.EnumConstraints;
import ai.protomolt.proto.validate.model.FieldConstraints;
import ai.protomolt.proto.validate.model.FloatingConstraints;
import ai.protomolt.proto.validate.model.IntegralConstraints;
import ai.protomolt.proto.validate.model.RepeatedConstraints;
import ai.protomolt.proto.validate.model.StringConstraints;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import ai.protomolt.proto.validate.spi.ValidationRuleSource;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.WireFormat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Compares validation constraints ({@code validate.v1} and {@code buf.validate}) and indexing
 * hints ({@code index.hints.v1}) across source and target fields so conflicting or weakened
 * policies fail closed instead of silently dropping rules.
 */
final class FieldPolicyComparison {

    private static final int INDEX_TYPE_SKIP = 13;
    private static final int MAP_MODE_SKIP = 4;

    private static final ValidationRuleSource PROTOMOLT_RULES = new ProtomoltRuleSource();
    private static final ValidationRuleSource PROTOVALIDATE_RULES = new ProtovalidateRuleSource();

    private FieldPolicyComparison() {
    }

    /** Wire-decoded summary of {@code ai.protomolt.proto.index.hints.v1.FieldIndexHint}. */
    record IndexHintSummary(
            ByteString rawBytes,
            int type,
            Boolean stored,
            Boolean indexed,
            int vectorDims,
            String analyzer,
            int mapMode) {

        boolean isSkip() {
            return type == INDEX_TYPE_SKIP || mapMode == MAP_MODE_SKIP;
        }

        boolean restrictsIndexing() {
            return isSkip() || Boolean.FALSE.equals(indexed);
        }

        boolean enablesIndexing() {
            return !isSkip() && !Boolean.FALSE.equals(indexed);
        }

        String signature() {
            return "type=" + type
                    + ",stored=" + stored
                    + ",indexed=" + indexed
                    + ",vectorDims=" + vectorDims
                    + ",analyzer=" + analyzer
                    + ",mapMode=" + mapMode;
        }
    }

    static List<FieldConstraints> readValidationConstraints(FieldDescriptor field) {
        List<FieldConstraints> list = new ArrayList<>(2);
        PROTOMOLT_RULES.fieldConstraints(field).ifPresent(list::add);
        PROTOVALIDATE_RULES.fieldConstraints(field).ifPresent(list::add);
        return list;
    }

    static boolean hasValueValidationRules(FieldConstraints constraints) {
        return constraints.string().isPresent()
                || constraints.integral().isPresent()
                || constraints.floating().isPresent()
                || constraints.bool().isPresent()
                || constraints.bytes().isPresent()
                || constraints.enumeration().isPresent()
                || constraints.repeated().isPresent()
                || constraints.map().isPresent()
                || constraints.timestamp().isPresent()
                || constraints.duration().isPresent()
                || constraints.any().isPresent()
                || constraints.fieldMask().isPresent()
                || constraints.taxonomy().isPresent()
                || !constraints.conceptSchemes().isEmpty()
                || !constraints.cel().isEmpty();
    }

    static void verifyOneToOneValidation(
            PropagationOperation operation,
            FieldDescriptor source,
            FieldDescriptor target,
            boolean explicitTransferable) {
        List<FieldConstraints> sourceRules = readValidationConstraints(source);
        boolean sourceHasValueRules = sourceRules.stream()
                .anyMatch(FieldPolicyComparison::hasValueValidationRules);
        if (!sourceHasValueRules) {
            return;
        }
        List<FieldConstraints> targetRules = readValidationConstraints(target);
        boolean targetHasAnyRules = !targetRules.isEmpty();
        if (!targetHasAnyRules) {
            if (explicitTransferable) {
                throw new MetadataPropagationException(
                        operation,
                        target.getFullName(),
                        PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                        "Transferable field '" + source.getFullName()
                                + "' declares validation rules that target '"
                                + target.getFullName() + "' drops");
            }
            return;
        }
        for (FieldConstraints src : sourceRules) {
            for (FieldConstraints dst : targetRules) {
                String conflict = findValidationConflict(src, dst);
                if (conflict != null) {
                    throw new MetadataPropagationException(
                            operation,
                            target.getFullName(),
                            PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                            "Conflicting or weakened validation policy from '"
                                    + source.getFullName() + "' to '" + target.getFullName()
                                    + "': " + conflict);
                }
            }
        }
    }

    static void verifyCoalescedValidation(String targetFieldName, List<FieldDescriptor> origins) {
        List<List<FieldConstraints>> perOrigin = origins.stream()
                .map(FieldPolicyComparison::readValidationConstraints)
                .toList();
        boolean anyHasRules = perOrigin.stream().anyMatch(list -> !list.isEmpty());
        if (!anyHasRules) {
            return;
        }
        List<FieldConstraints> baseline = perOrigin.getFirst();
        for (int i = 1; i < perOrigin.size(); i++) {
            if (!perOrigin.get(i).equals(baseline)) {
                throw new MetadataPropagationException(
                        PropagationOperation.PROPAGATION_OPERATION_MERGE,
                        targetFieldName,
                        PropagationClass.PROPAGATION_CLASS_DERIVED,
                        "Coalesced merge field '" + targetFieldName
                                + "' has conflicting validation rules across sources '"
                                + origins.getFirst().getFullName() + "' and '"
                                + origins.get(i).getFullName() + "'");
            }
        }
    }

    static void verifyOneToOneIndexing(
            PropagationOperation operation,
            FieldDescriptor source,
            FieldDescriptor target) {
        Optional<IndexHintSummary> sourceHint = readIndexHint(source);
        Optional<IndexHintSummary> targetHint = readIndexHint(target);
        if (sourceHint.isEmpty() || targetHint.isEmpty()) {
            return;
        }
        IndexHintSummary src = sourceHint.get();
        IndexHintSummary dst = targetHint.get();
        if (src.restrictsIndexing() && dst.enablesIndexing()) {
            throw new MetadataPropagationException(
                    operation,
                    target.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                    "Field '" + source.getFullName()
                            + "' restricts indexing (" + src.signature() + "), but target '"
                            + target.getFullName() + "' enables indexing (" + dst.signature() + ")");
        }
        if (src.type() != 0 && dst.type() != 0 && !dst.isSkip() && src.type() != dst.type()) {
            throw new MetadataPropagationException(
                    operation,
                    target.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                    "Conflicting index field type from '" + source.getFullName()
                            + "' (type=" + src.type() + ") to '"
                            + target.getFullName() + "' (type=" + dst.type() + ")");
        }
        if (src.vectorDims() > 0 && dst.vectorDims() > 0 && src.vectorDims() != dst.vectorDims()) {
            throw new MetadataPropagationException(
                    operation,
                    target.getFullName(),
                    PropagationClass.PROPAGATION_CLASS_TRANSFERABLE,
                    "Conflicting vector dimensions from '" + source.getFullName()
                            + "' (" + src.vectorDims() + ") to '"
                            + target.getFullName() + "' (" + dst.vectorDims() + ")");
        }
    }

    static void verifyCoalescedIndexing(String targetFieldName, List<FieldDescriptor> origins) {
        List<Optional<IndexHintSummary>> hints = origins.stream()
                .map(FieldPolicyComparison::readIndexHint)
                .toList();
        boolean anyPresent = hints.stream().anyMatch(Optional::isPresent);
        if (!anyPresent) {
            return;
        }
        Optional<String> baselineSig = hints.getFirst().map(IndexHintSummary::signature);
        for (int i = 1; i < hints.size(); i++) {
            Optional<String> currentSig = hints.get(i).map(IndexHintSummary::signature);
            if (!Objects.equals(baselineSig, currentSig)) {
                throw new MetadataPropagationException(
                        PropagationOperation.PROPAGATION_OPERATION_MERGE,
                        targetFieldName,
                        PropagationClass.PROPAGATION_CLASS_DERIVED,
                        "Coalesced merge field '" + targetFieldName
                                + "' has conflicting indexing hints across sources '"
                                + origins.getFirst().getFullName() + "' ("
                                + baselineSig.orElse("none") + ") and '"
                                + origins.get(i).getFullName() + "' ("
                                + currentSig.orElse("none") + ")");
            }
        }
    }

    static Optional<IndexHintSummary> readIndexHint(FieldDescriptor field) {
        Optional<ByteString> raw = OptionPropagationCatalog.lastRawLengthDelimitedExtension(
                field.getOptions(), OptionPropagationCatalog.EXT_INDEX_FIELD_HINT);
        if (raw.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(decodeIndexHint(raw.get()));
    }

    private static IndexHintSummary decodeIndexHint(ByteString bytes) {
        int type = 0;
        Boolean stored = null;
        Boolean indexed = null;
        int vectorDims = 0;
        String analyzer = "";
        int mapMode = 0;
        try {
            CodedInputStream in = bytes.newCodedInput();
            while (!in.isAtEnd()) {
                int tag = in.readTag();
                int number = WireFormat.getTagFieldNumber(tag);
                switch (number) {
                    case 1 -> type = in.readEnum();
                    case 2 -> stored = in.readBool();
                    case 3 -> indexed = in.readBool();
                    case 5 -> vectorDims = in.readInt32();
                    case 10 -> analyzer = in.readStringRequireUtf8();
                    case 16 -> mapMode = in.readEnum();
                    default -> in.skipField(tag);
                }
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("Malformed FieldIndexHint option bytes", e);
        }
        return new IndexHintSummary(bytes, type, stored, indexed, vectorDims, analyzer, mapMode);
    }

    private static String findValidationConflict(FieldConstraints src, FieldConstraints dst) {
        if (src.string().isPresent() && dst.string().isPresent()) {
            String conflict = checkStringConflict(src.string().get(), dst.string().get());
            if (conflict != null) {
                return conflict;
            }
        }
        if (src.integral().isPresent() && dst.integral().isPresent()) {
            String conflict = checkIntegralConflict(src.integral().get(), dst.integral().get());
            if (conflict != null) {
                return conflict;
            }
        }
        if (src.floating().isPresent() && dst.floating().isPresent()) {
            String conflict = checkFloatingConflict(src.floating().get(), dst.floating().get());
            if (conflict != null) {
                return conflict;
            }
        }
        if (src.bytes().isPresent() && dst.bytes().isPresent()) {
            String conflict = checkBytesConflict(src.bytes().get(), dst.bytes().get());
            if (conflict != null) {
                return conflict;
            }
        }
        if (src.repeated().isPresent() && dst.repeated().isPresent()) {
            String conflict = checkRepeatedConflict(src.repeated().get(), dst.repeated().get());
            if (conflict != null) {
                return conflict;
            }
        }
        if (src.enumeration().isPresent() && dst.enumeration().isPresent()) {
            String conflict = checkEnumConflict(src.enumeration().get(), dst.enumeration().get());
            if (conflict != null) {
                return conflict;
            }
        }
        if (src.taxonomy().isPresent() && dst.taxonomy().isPresent()
                && !src.taxonomy().get().equals(dst.taxonomy().get())) {
            return "taxonomy mismatch ('" + src.taxonomy().get()
                    + "' vs '" + dst.taxonomy().get() + "')";
        }
        return null;
    }

    private static String checkStringConflict(StringConstraints src, StringConstraints dst) {
        if (src.constant().isPresent() && dst.constant().isPresent()
                && !src.constant().get().equals(dst.constant().get())) {
            return "conflicting string.const";
        }
        if (src.minLen().isPresent() && dst.minLen().isPresent()
                && dst.minLen().getAsLong() < src.minLen().getAsLong()) {
            return "target string.min_len (" + dst.minLen().getAsLong()
                    + ") weakens source (" + src.minLen().getAsLong() + ")";
        }
        if (src.maxLen().isPresent() && dst.maxLen().isPresent()
                && dst.maxLen().getAsLong() > src.maxLen().getAsLong()) {
            return "target string.max_len (" + dst.maxLen().getAsLong()
                    + ") weakens source (" + src.maxLen().getAsLong() + ")";
        }
        if (src.minLen().isPresent() && dst.maxLen().isPresent()
                && dst.maxLen().getAsLong() < src.minLen().getAsLong()) {
            return "target string.max_len (" + dst.maxLen().getAsLong()
                    + ") is below source string.min_len (" + src.minLen().getAsLong() + ")";
        }
        if (src.maxBytes().isPresent() && dst.maxBytes().isPresent()
                && dst.maxBytes().getAsLong() > src.maxBytes().getAsLong()) {
            return "target string.max_bytes weakens source";
        }
        if (!src.formats().isEmpty() && !dst.formats().isEmpty()
                && !dst.formats().containsAll(src.formats())) {
            return "conflicting string format rules (" + src.formats()
                    + " vs " + dst.formats() + ")";
        }
        if (!src.in().isEmpty() && !dst.in().isEmpty() && !src.in().containsAll(dst.in())) {
            return "target string.in permits values outside source string.in";
        }
        return null;
    }

    private static String checkIntegralConflict(IntegralConstraints src, IntegralConstraints dst) {
        if (src.constant().isPresent() && dst.constant().isPresent()
                && src.constant().getAsLong() != dst.constant().getAsLong()) {
            return "conflicting integral const";
        }
        Long srcMin = src.gte().isPresent() ? src.gte().getAsLong()
                : (src.gt().isPresent() ? src.gt().getAsLong() + 1 : null);
        Long dstMin = dst.gte().isPresent() ? dst.gte().getAsLong()
                : (dst.gt().isPresent() ? dst.gt().getAsLong() + 1 : null);
        Long srcMax = src.lte().isPresent() ? src.lte().getAsLong()
                : (src.lt().isPresent() ? src.lt().getAsLong() - 1 : null);
        Long dstMax = dst.lte().isPresent() ? dst.lte().getAsLong()
                : (dst.lt().isPresent() ? dst.lt().getAsLong() - 1 : null);
        if (srcMin != null && dstMin != null && compareIntegral(dstMin, srcMin, src.unsigned()) < 0) {
            return "target lower bound (" + dstMin + ") weakens source (" + srcMin + ")";
        }
        if (srcMax != null && dstMax != null && compareIntegral(dstMax, srcMax, src.unsigned()) > 0) {
            return "target upper bound (" + dstMax + ") weakens source (" + srcMax + ")";
        }
        if (srcMin != null && dstMax != null && compareIntegral(dstMax, srcMin, src.unsigned()) < 0) {
            return "target upper bound (" + dstMax + ") is below source lower bound (" + srcMin + ")";
        }
        return null;
    }

    private static int compareIntegral(long a, long b, boolean unsigned) {
        return unsigned ? Long.compareUnsigned(a, b) : Long.compare(a, b);
    }

    private static String checkFloatingConflict(FloatingConstraints src, FloatingConstraints dst) {
        Double srcMin = src.gte().isPresent() ? src.gte().getAsDouble()
                : (src.gt().isPresent() ? src.gt().getAsDouble() : null);
        Double dstMin = dst.gte().isPresent() ? dst.gte().getAsDouble()
                : (dst.gt().isPresent() ? dst.gt().getAsDouble() : null);
        Double srcMax = src.lte().isPresent() ? src.lte().getAsDouble()
                : (src.lt().isPresent() ? src.lt().getAsDouble() : null);
        Double dstMax = dst.lte().isPresent() ? dst.lte().getAsDouble()
                : (dst.lt().isPresent() ? dst.lt().getAsDouble() : null);
        if (srcMin != null && dstMin != null && Double.compare(dstMin, srcMin) < 0) {
            return "target floating lower bound (" + dstMin + ") weakens source (" + srcMin + ")";
        }
        if (srcMax != null && dstMax != null && Double.compare(dstMax, srcMax) > 0) {
            return "target floating upper bound (" + dstMax + ") weakens source (" + srcMax + ")";
        }
        return null;
    }

    private static String checkBytesConflict(BytesConstraints src, BytesConstraints dst) {
        if (src.minLen().isPresent() && dst.minLen().isPresent()
                && dst.minLen().getAsLong() < src.minLen().getAsLong()) {
            return "target bytes.min_len weakens source";
        }
        if (src.maxLen().isPresent() && dst.maxLen().isPresent()
                && dst.maxLen().getAsLong() > src.maxLen().getAsLong()) {
            return "target bytes.max_len weakens source";
        }
        return null;
    }

    private static String checkRepeatedConflict(RepeatedConstraints src, RepeatedConstraints dst) {
        if (src.minItems().isPresent() && dst.minItems().isPresent()
                && dst.minItems().getAsLong() < src.minItems().getAsLong()) {
            return "target repeated.min_items weakens source";
        }
        if (src.maxItems().isPresent() && dst.maxItems().isPresent()
                && dst.maxItems().getAsLong() > src.maxItems().getAsLong()) {
            return "target repeated.max_items weakens source";
        }
        return null;
    }

    private static String checkEnumConflict(EnumConstraints src, EnumConstraints dst) {
        if (src.constant().isPresent() && dst.constant().isPresent()
                && src.constant().getAsInt() != dst.constant().getAsInt()) {
            return "conflicting enum.const";
        }
        if (!src.in().isEmpty() && !dst.in().isEmpty() && !src.in().containsAll(dst.in())) {
            return "target enum.in permits values outside source enum.in";
        }
        return null;
    }
}
