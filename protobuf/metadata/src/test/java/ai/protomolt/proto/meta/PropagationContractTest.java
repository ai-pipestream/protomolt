package ai.protomolt.proto.meta;

import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PropagationContractTest {

    private static final ProtoValidator PROTOMOLT =
            ProtoValidator.create(List.of(new ProtomoltRuleSource()));
    private static final ProtoValidator PROTOVALIDATE =
            ProtoValidator.create(List.of(new ProtovalidateRuleSource()));

    @Test
    void extensionNumbersArePinnedInNonCollidingMetadataBlock() {
        assertThat(PropagationProto.fieldPropagation.getNumber()).isEqualTo(59100561);
        assertThat(PropagationProto.messagePropagation.getNumber()).isEqualTo(59100562);
    }

    @Test
    void validFieldAndMessagePropagationPassBothDialects() {
        FieldPropagation validField = FieldPropagation.newBuilder()
                .setClassification(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL)
                .setAllowContextualRebind(true)
                .addContextualSources("example.v1.Envelope")
                .addProhibitedOperations(PropagationOperation.PROPAGATION_OPERATION_INDEXING)
                .build();
        assertValidBothDialects(validField);

        MessagePropagation validMsg = MessagePropagation.newBuilder()
                .setDefaultFieldClassification(PropagationClass.PROPAGATION_CLASS_TRANSFERABLE)
                .addProhibitedOperations(PropagationOperation.PROPAGATION_OPERATION_INFERENCE)
                .addSensitivityOrder("public")
                .addSensitivityOrder("internal")
                .addSensitivityOrder("restricted")
                .build();
        assertValidBothDialects(validMsg);
    }

    @Test
    void invalidFieldAndMessagePropagationFailBothDialects() {
        FieldPropagation derivedAndNot = FieldPropagation.newBuilder()
                .setClassification(PropagationClass.PROPAGATION_CLASS_TRANSFERABLE)
                .setDerivedOutput(true)
                .build();
        assertInvalidBothDialects(derivedAndNot);

        FieldPropagation prohibitedWithRebind = FieldPropagation.newBuilder()
                .setClassification(PropagationClass.PROPAGATION_CLASS_PROHIBITED)
                .setAllowContextualRebind(true)
                .build();
        assertInvalidBothDialects(prohibitedWithRebind);

        FieldPropagation duplicateOp = FieldPropagation.newBuilder()
                .addProhibitedOperations(PropagationOperation.PROPAGATION_OPERATION_JOIN)
                .addProhibitedOperations(PropagationOperation.PROPAGATION_OPERATION_JOIN)
                .build();
        assertInvalidBothDialects(duplicateOp);

        FieldPropagation unspecifiedOp = FieldPropagation.newBuilder()
                .addProhibitedOperations(PropagationOperation.PROPAGATION_OPERATION_UNSPECIFIED)
                .build();
        assertInvalidBothDialects(unspecifiedOp);

        MessagePropagation duplicateOrder = MessagePropagation.newBuilder()
                .addSensitivityOrder("public")
                .addSensitivityOrder("public")
                .build();
        assertInvalidBothDialects(duplicateOrder);
    }

    @Test
    void descriptorMetadataReadsPropagationFromUnknownOptionBytes() throws Exception {
        FieldOptions rawFieldOpts = FieldOptions.parseFrom(
                FieldOptions.newBuilder()
                        .setExtension(
                                PropagationProto.fieldPropagation,
                                FieldPropagation.newBuilder()
                                        .setClassification(PropagationClass.PROPAGATION_CLASS_PROHIBITED)
                                        .build())
                        .build()
                        .toByteArray());
        MessageOptions rawMsgOpts = MessageOptions.parseFrom(
                MessageOptions.newBuilder()
                        .setExtension(
                                PropagationProto.messagePropagation,
                                MessagePropagation.newBuilder()
                                        .setDefaultFieldClassification(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL)
                                        .build())
                        .build()
                        .toByteArray());

        FileDescriptorProto fileProto = FileDescriptorProto.newBuilder()
                .setName("test/meta/v1/unknown_reparsed.proto")
                .setSyntax("proto3")
                .setPackage("test.meta.v1")
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("Record")
                        .setOptions(rawMsgOpts)
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("secret")
                                .setNumber(1)
                                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                                .setOptions(rawFieldOpts)))
                .build();
        FileDescriptor file = FileDescriptor.buildFrom(fileProto, new FileDescriptor[0]);
        Descriptor record = file.findMessageTypeByName("Record");
        FieldDescriptor secret = record.findFieldByName("secret");

        assertThat(DescriptorMetadata.messagePropagation(record))
                .isPresent()
                .get()
                .extracting(MessagePropagation::getDefaultFieldClassification)
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL);
        assertThat(DescriptorMetadata.fieldPropagation(secret))
                .isPresent()
                .get()
                .extracting(FieldPropagation::getClassification)
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_PROHIBITED);
    }

    private static void assertValidBothDialects(Message message) {
        ValidationResult pm = PROTOMOLT.validate(message);
        ValidationResult pv = PROTOVALIDATE.validate(message);
        assertThat(pm.valid()).as("validate.v1: %s", pm.violations()).isTrue();
        assertThat(pv.valid()).as("buf.validate: %s", pv.violations()).isTrue();
    }

    private static void assertInvalidBothDialects(Message message) {
        assertThat(PROTOMOLT.validate(message).valid()).as("validate.v1 should reject").isFalse();
        assertThat(PROTOVALIDATE.validate(message).valid()).as("buf.validate should reject").isFalse();
    }
}
