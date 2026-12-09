package ai.protomolt.proto.meta;

import ai.protomolt.proto.validate.DoubleRules;
import ai.protomolt.proto.validate.FieldRules;
import ai.protomolt.proto.validate.FloatRules;
import ai.protomolt.proto.validate.Int64Rules;
import ai.protomolt.proto.validate.ValidateProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static ai.protomolt.proto.meta.PropagationOperation.PROPAGATION_OPERATION_PROJECTION;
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
        FileDescriptor validation = ValidateProto.getDescriptor();
        FileDescriptor file = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
                .setName("numeric_policy.proto")
                .setSyntax("proto3")
                .addDependency(validation.getName())
                .addMessageType(DescriptorProto.newBuilder().setName("Ranges")
                        .addField(field("wider", 1, type, wider))
                        .addField(field("narrower", 2, type, narrower)))
                .build(), new FileDescriptor[]{validation});
        Descriptor ranges = file.findMessageTypeByName("Ranges");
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

    private static FieldDescriptorProto field(
            String name, int number, FieldDescriptorProto.Type type, FieldRules rules) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number).setType(type)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setOptions(FieldOptions.newBuilder().setExtension(ValidateProto.field, rules))
                .build();
    }
}
