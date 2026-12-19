package ai.protomolt.proto.meta;

import ai.protomolt.proto.validate.DoubleRules;
import ai.protomolt.proto.validate.FieldRules;
import ai.protomolt.proto.validate.FloatRules;
import ai.protomolt.proto.validate.Int32Rules;
import ai.protomolt.proto.validate.Int64Rules;
import ai.protomolt.proto.validate.UInt32Rules;
import ai.protomolt.proto.validate.UInt64Rules;
import ai.protomolt.proto.validate.ValidateProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.stream.Stream;

import static ai.protomolt.proto.meta.PropagationOperation.PROPAGATION_OPERATION_PROJECTION;
import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64;
import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type.TYPE_UINT64;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NumericPolicyPropagationTest {

    static Stream<Arguments> oneSidedBounds() {
        return Stream.of(
                Arguments.of(FieldDescriptorProto.Type.TYPE_INT64,
                        FieldRules.newBuilder().setInt64(Int64Rules.newBuilder().setGte(5)).build(),
                        FieldRules.newBuilder().setInt64(Int64Rules.newBuilder().setGt(6)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_INT64,
                        FieldRules.newBuilder().setInt64(Int64Rules.newBuilder().setLte(5)).build(),
                        FieldRules.newBuilder().setInt64(Int64Rules.newBuilder().setLt(4)).build()),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setGte(5)),
                        signed(Int64Rules.newBuilder().setGt(5).setGte(5))),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setLte(5)),
                        signed(Int64Rules.newBuilder().setLt(5).setLte(5))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGte(Long.MAX_VALUE)),
                        unsigned(UInt64Rules.newBuilder().setGt(Long.MAX_VALUE))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setLte(Long.MIN_VALUE)),
                        unsigned(UInt64Rules.newBuilder().setLt(Long.MIN_VALUE))),
                Arguments.of(FieldDescriptorProto.Type.TYPE_DOUBLE,
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setGte(1.5)).build(),
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setGt(2.5)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_DOUBLE,
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setLte(1.5)).build(),
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setLt(0.5)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_DOUBLE,
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setGte(1.5)).build(),
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setGt(1.5)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_DOUBLE,
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setLte(1.5)).build(),
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setLt(1.5)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_FLOAT,
                        FieldRules.newBuilder().setFloat(FloatRules.newBuilder().setGte(1.5f)).build(),
                        FieldRules.newBuilder().setFloat(FloatRules.newBuilder().setGt(1.5f)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_FLOAT,
                        FieldRules.newBuilder().setFloat(FloatRules.newBuilder().setLte(1.5f)).build(),
                        FieldRules.newBuilder().setFloat(FloatRules.newBuilder().setLt(1.5f)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_DOUBLE,
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setGte(0.0)).build(),
                        FieldRules.newBuilder().setDouble(DoubleRules.newBuilder().setGt(-0.0)).build()),
                Arguments.of(FieldDescriptorProto.Type.TYPE_FLOAT,
                        FieldRules.newBuilder().setFloat(FloatRules.newBuilder().setLte(-0.0f)).build(),
                        FieldRules.newBuilder().setFloat(FloatRules.newBuilder().setLt(0.0f)).build()));
    }

    @ParameterizedTest
    @MethodSource("oneSidedBounds")
    void projectionAllowsTighteningAndRejectsWeakeningWithOneBound(
            FieldDescriptorProto.Type type, FieldRules wider, FieldRules narrower)
            throws DescriptorValidationException {
        Descriptor ranges = ranges(type, wider, narrower);
        FieldDescriptor wideField = ranges.findFieldByName("wider");
        FieldDescriptor narrowField = ranges.findFieldByName("narrower");

        MetadataPropagation.verifyPathToTarget(PROPAGATION_OPERATION_PROJECTION, List.of(wideField), wideField);
        MetadataPropagation.verifyPathToTarget(PROPAGATION_OPERATION_PROJECTION, List.of(narrowField), narrowField);
        MetadataPropagation.verifyPathToTarget(PROPAGATION_OPERATION_PROJECTION, List.of(wideField), narrowField);

        assertThatThrownBy(() -> MetadataPropagation.verifyPathToTarget(
                PROPAGATION_OPERATION_PROJECTION, List.of(narrowField), wideField))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("weakens source");
    }

    static Stream<Arguments> emptyRanges() {
        return Stream.of(
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setGte(Long.MAX_VALUE)),
                        signed(Int64Rules.newBuilder().setGt(Long.MAX_VALUE))),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setLte(Long.MIN_VALUE)),
                        signed(Int64Rules.newBuilder().setLt(Long.MIN_VALUE))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGte(-1L)),
                        unsigned(UInt64Rules.newBuilder().setGt(-1L))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setLte(0)),
                        unsigned(UInt64Rules.newBuilder().setLt(0))),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setGte(5).setLte(5)),
                        signed(Int64Rules.newBuilder().setGt(5).setLte(5))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGte(Long.MAX_VALUE)),
                        unsigned(UInt64Rules.newBuilder().setGt(Long.MAX_VALUE).setLt(Long.MIN_VALUE))),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setGte(0)),
                        signed(Int64Rules.newBuilder().setGt(Long.MAX_VALUE).setLt(Long.MIN_VALUE))));
    }

    @ParameterizedTest
    @MethodSource("emptyRanges")
    void refusesEmptyRangesOnEitherSide(FieldDescriptorProto.Type type, FieldRules valid, FieldRules empty)
            throws DescriptorValidationException {
        Descriptor ranges = ranges(type, valid, empty);
        FieldDescriptor permitted = ranges.findFieldByName("wider");
        FieldDescriptor impossible = ranges.findFieldByName("narrower");

        verify(permitted, permitted);
        assertThatThrownBy(() -> verify(permitted, impossible))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("empty target integral range").hasMessageNotContaining("weakens source");
        assertThatThrownBy(() -> verify(impossible, permitted))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("empty source integral range").hasMessageNotContaining("weakens source");
        assertThatThrownBy(() -> verify(impossible, impossible))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("empty source integral range");
    }

    @ParameterizedTest
    @EnumSource(value = FieldDescriptorProto.Type.class,
            names = {"TYPE_INT64", "TYPE_UINT64", "TYPE_FLOAT", "TYPE_DOUBLE"})
    void comparesBothRaysAndTheGap(FieldDescriptorProto.Type type) throws DescriptorValidationException {
        var outside = bounds(type, 20, 3, false);
        var inclusive = bounds(type, 20, 3, true);
        var narrower = bounds(type, 24, 2, true);
        var middle = bounds(type, 5, 15, true);
        rejects(type, middle, outside);
        rejects(type, outside, middle);
        rejects(type, outside, inclusive);
        rejects(type, narrower, outside);
        rejects(type, outside, bounds(type, 2, 21, true));
        rejects(type, outside, bounds(type, 20, 24, true));
        rejects(type, outside, bounds(type, 1, 3, true));
        accepts(type, inclusive, outside);
        accepts(type, outside, narrower);
        accepts(type, outside, bounds(type, 21, 24, true));
        accepts(type, outside, bounds(type, 1, 2, true));
        accepts(type, inclusive, bounds(type, 20, 24, true));
        accepts(type, inclusive, bounds(type, 1, 3, true));
    }

    private static FieldRules bounds(FieldDescriptorProto.Type type, int lower, int upper, boolean inclusive) {
        return switch (type) {
            case TYPE_INT64 -> signed(inclusive ? Int64Rules.newBuilder().setGte(lower).setLte(upper)
                    : Int64Rules.newBuilder().setGt(lower).setLt(upper));
            case TYPE_UINT64 -> unsigned(inclusive ? UInt64Rules.newBuilder().setGte(lower).setLte(upper)
                    : UInt64Rules.newBuilder().setGt(lower).setLt(upper));
            case TYPE_FLOAT -> FieldRules.newBuilder().setFloat(inclusive
                    ? FloatRules.newBuilder().setGte(lower).setLte(upper)
                    : FloatRules.newBuilder().setGt(lower).setLt(upper)).build();
            case TYPE_DOUBLE -> FieldRules.newBuilder().setDouble(inclusive
                    ? DoubleRules.newBuilder().setGte(lower).setLte(upper)
                    : DoubleRules.newBuilder().setGt(lower).setLt(upper)).build();
            default -> throw new AssertionError(type);
        };
    }

    @Test
    void mixedSignednessComparesMathematicalValues() throws DescriptorValidationException {
        var signedSource = bounds(TYPE_INT64, 0, 10, true);
        var unsignedTarget = bounds(TYPE_UINT64, 20, 3, false);
        Descriptor widening = ranges(TYPE_INT64, signedSource, TYPE_UINT64, unsignedTarget);
        assertThatThrownBy(() -> verify(widening.findFieldByName("wider"), widening.findFieldByName("narrower")))
                .isInstanceOf(MetadataPropagationException.class).hasMessageContaining("weakens source");

        Descriptor tightening = ranges(TYPE_UINT64, unsignedTarget, TYPE_INT64, bounds(TYPE_INT64, 1, 2, true));
        verify(tightening.findFieldByName("wider"), tightening.findFieldByName("narrower"));
        Descriptor negative = ranges(TYPE_UINT64, unsignedTarget, TYPE_INT64, bounds(TYPE_INT64, -3, -1, true));
        assertThatThrownBy(() -> verify(negative.findFieldByName("wider"), negative.findFieldByName("narrower")))
                .isInstanceOf(MetadataPropagationException.class).hasMessageContaining("weakens source");
    }

    @Test
    void identicalBitsDoNotMakeUnsignedMaxEqualToNegativeOne() throws DescriptorValidationException {
        Descriptor constants = ranges(TYPE_INT64, signed(Int64Rules.newBuilder().setConst(-1)),
                TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setConst(-1)));
        assertThatThrownBy(() -> verify(constants.findFieldByName("wider"), constants.findFieldByName("narrower")))
                .isInstanceOf(MetadataPropagationException.class).hasMessageContaining("conflicting integral const");
        Descriptor bounds = ranges(TYPE_INT64, signed(Int64Rules.newBuilder().setLte(Long.MAX_VALUE)),
                TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setLte(-1)));
        assertThatThrownBy(() -> verify(bounds.findFieldByName("wider"), bounds.findFieldByName("narrower")))
                .isInstanceOf(MetadataPropagationException.class).hasMessageContaining("weakens source");
    }

    @Test
    void oneSidedRangesMustStayOnOneRayAndUseUnsignedOrdering() throws DescriptorValidationException {
        var outside = unsigned(UInt64Rules.newBuilder().setGt(Long.MIN_VALUE).setLt(3));
        accepts(TYPE_UINT64, outside, unsigned(UInt64Rules.newBuilder().setGt(Long.MIN_VALUE)));
        accepts(TYPE_UINT64, outside, unsigned(UInt64Rules.newBuilder().setLte(2)));
        rejects(TYPE_UINT64, outside, unsigned(UInt64Rules.newBuilder().setGt(Long.MAX_VALUE)));
        rejects(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGte(1)), outside);
        accepts(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGte(Long.MIN_VALUE)
                .setLte(Long.MAX_VALUE)), unsigned(UInt64Rules.newBuilder().setGte(0)));
    }

    @Test
    void strictLimitsCanRemoveOneRayAtThe32BitBoundary() throws DescriptorValidationException {
        accepts(FieldDescriptorProto.Type.TYPE_INT32,
                FieldRules.newBuilder().setInt32(Int32Rules.newBuilder().setLt(5)).build(),
                FieldRules.newBuilder().setInt32(Int32Rules.newBuilder().setGt(Integer.MAX_VALUE).setLt(5)).build());
        accepts(FieldDescriptorProto.Type.TYPE_UINT32,
                FieldRules.newBuilder().setUint32(UInt32Rules.newBuilder().setLt(5)).build(),
                FieldRules.newBuilder().setUint32(UInt32Rules.newBuilder().setGt(-1).setLt(5)).build());
    }

    @Test
    void floatingRaysUseRepresentableEndpointsAndSignedZero() throws DescriptorValidationException {
        var type = FieldDescriptorProto.Type.TYPE_FLOAT;
        var outside = FieldRules.newBuilder().setFloat(FloatRules.newBuilder()
                .setGt(1f).setLte(-0f)).build();
        accepts(type, outside, FieldRules.newBuilder().setFloat(FloatRules.newBuilder()
                .setLte(0f)).build());
        accepts(type, outside, FieldRules.newBuilder().setFloat(FloatRules.newBuilder()
                .setGte(Math.nextUp(1f))).build());
        rejects(type, outside, FieldRules.newBuilder().setFloat(FloatRules.newBuilder()
                .setLte(Float.MIN_VALUE)).build());
        accepts(type, FieldRules.newBuilder().setFloat(FloatRules.newBuilder()
                .setGte(Math.nextUp(1f)).setLte(1f)).build(), bounds(type, 0, 2, true));
    }

    private static void accepts(FieldDescriptorProto.Type type, FieldRules source, FieldRules target)
            throws DescriptorValidationException {
        Descriptor ranges = ranges(type, source, target);
        verify(ranges.findFieldByName("wider"), ranges.findFieldByName("narrower"));
    }

    private static void rejects(FieldDescriptorProto.Type type, FieldRules source, FieldRules target)
            throws DescriptorValidationException {
        Descriptor ranges = ranges(type, source, target);
        assertThatThrownBy(() -> verify(ranges.findFieldByName("wider"), ranges.findFieldByName("narrower")))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("weakens source");
    }

    static Stream<Arguments> equivalentBounds() {
        return Stream.of(
                Arguments.of(TYPE_INT64,
                        signed(Int64Rules.newBuilder().setGte(Long.MAX_VALUE).setLte(Long.MIN_VALUE)),
                        signed(Int64Rules.newBuilder().setGt(Long.MAX_VALUE - 1).setLt(Long.MIN_VALUE + 1))),
                Arguments.of(TYPE_UINT64,
                        unsigned(UInt64Rules.newBuilder().setGte(-1L).setLte(0)),
                        unsigned(UInt64Rules.newBuilder().setGt(-2L).setLt(1))),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setGt(Long.MAX_VALUE - 1)),
                        signed(Int64Rules.newBuilder().setGte(Long.MAX_VALUE))),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setLt(Long.MIN_VALUE + 1)),
                        signed(Int64Rules.newBuilder().setLte(Long.MIN_VALUE))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGt(-2L)),
                        unsigned(UInt64Rules.newBuilder().setGte(-1L))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setLt(1)),
                        unsigned(UInt64Rules.newBuilder().setLte(0))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGt(Long.MAX_VALUE)),
                        unsigned(UInt64Rules.newBuilder().setGte(Long.MIN_VALUE))),
                Arguments.of(TYPE_UINT64, unsigned(UInt64Rules.newBuilder().setGt(4).setLt(0)),
                        unsigned(UInt64Rules.newBuilder().setGte(5))),
                Arguments.of(TYPE_INT64, signed(Int64Rules.newBuilder().setGt(Long.MAX_VALUE).setLt(4)),
                        signed(Int64Rules.newBuilder().setLte(3))));
    }

    @ParameterizedTest
    @MethodSource("equivalentBounds")
    void equivalentBoundsWorkInBothDirections(FieldDescriptorProto.Type type, FieldRules first, FieldRules second)
            throws DescriptorValidationException {
        Descriptor ranges = ranges(type, first, second);
        verify(ranges.findFieldByName("wider"), ranges.findFieldByName("narrower"));
        verify(ranges.findFieldByName("narrower"), ranges.findFieldByName("wider"));
    }

    @Test
    void missingBoundsDoNotBecomeNumericLimits() throws DescriptorValidationException {
        Descriptor ranges = ranges(TYPE_INT64,
                signed(Int64Rules.newBuilder().setGte(3)), signed(Int64Rules.newBuilder().setLte(5)));
        verify(ranges.findFieldByName("wider"), ranges.findFieldByName("narrower"));
        verify(ranges.findFieldByName("narrower"), ranges.findFieldByName("wider"));
    }

    @Test
    void rejectsDisjointOneSidedBounds() throws DescriptorValidationException {
        Descriptor ranges = ranges(TYPE_INT64,
                signed(Int64Rules.newBuilder().setGt(3)), signed(Int64Rules.newBuilder().setLt(4)));
        assertThatThrownBy(() -> verify(ranges.findFieldByName("wider"), ranges.findFieldByName("narrower")))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("target upper bound (3) is below source lower bound (4)");
    }

    private static void verify(FieldDescriptor source, FieldDescriptor target) {
        MetadataPropagation.verifyPathToTarget(PROPAGATION_OPERATION_PROJECTION, List.of(source), target);
    }

    private static FieldRules signed(Int64Rules.Builder rules) {
        return FieldRules.newBuilder().setInt64(rules).build();
    }

    private static FieldRules unsigned(UInt64Rules.Builder rules) {
        return FieldRules.newBuilder().setUint64(rules).build();
    }

    private static Descriptor ranges(FieldDescriptorProto.Type type, FieldRules wider, FieldRules narrower)
            throws DescriptorValidationException {
        return ranges(type, wider, type, narrower);
    }

    private static Descriptor ranges(FieldDescriptorProto.Type type, FieldRules wider,
            FieldDescriptorProto.Type targetType, FieldRules narrower) throws DescriptorValidationException {
        FileDescriptor validation = ValidateProto.getDescriptor();
        FileDescriptor file = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
                .setName("numeric_policy.proto")
                .setSyntax("proto3")
                .addDependency(validation.getName())
                .addMessageType(DescriptorProto.newBuilder().setName("Ranges")
                        .addField(field("wider", 1, type, wider))
                        .addField(field("narrower", 2, targetType, narrower)))
                .build(), new FileDescriptor[]{validation});
        return file.findMessageTypeByName("Ranges");
    }

    private static FieldDescriptorProto field(
            String name, int number, FieldDescriptorProto.Type type, FieldRules rules) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number).setType(type)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setOptions(FieldOptions.newBuilder().setExtension(ValidateProto.field, rules))
                .build();
    }
}
