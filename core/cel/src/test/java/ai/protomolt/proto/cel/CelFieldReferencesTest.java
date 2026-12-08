package ai.protomolt.proto.cel;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import dev.cel.bundle.Cel;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class CelFieldReferencesTest {

    private static Descriptor orderType;
    private static CelEvaluator evaluator;

    @BeforeAll
    static void setUpDescriptors() throws Exception {
        DescriptorProto itemProto = DescriptorProto.newBuilder()
                .setName("LineItem")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("sku")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("cents")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_INT64))
                .build();

        DescriptorProto attrEntry = DescriptorProto.newBuilder()
                .setName("AttrsEntry")
                .setOptions(MessageOptions.newBuilder().setMapEntry(true).build())
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("key")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("value")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .build();

        DescriptorProto customerProto = DescriptorProto.newBuilder()
                .setName("Customer")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("email")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("tier")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .build();

        DescriptorProto orderProto = DescriptorProto.newBuilder()
                .setName("Order")
                .addNestedType(attrEntry)
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("order_id")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("customer")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.cel.v1.Customer"))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("items")
                        .setNumber(3)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.cel.v1.LineItem"))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("attrs")
                        .setNumber(4)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.cel.v1.Order.AttrsEntry"))
                .build();

        FileDescriptorProto fileProto = FileDescriptorProto.newBuilder()
                .setName("test/cel/v1/orders.proto")
                .setSyntax("proto3")
                .setPackage("test.cel.v1")
                .addMessageType(itemProto)
                .addMessageType(customerProto)
                .addMessageType(orderProto)
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(fileProto, new FileDescriptor[0]);
        orderType = file.findMessageTypeByName("Order");
        Cel cel = CelEnvironmentFactory.builder()
                .addMessageVar("source", orderType)
                .build();
        evaluator = new CelEvaluator(cel);
    }

    @Test
    void extractsNestedSelectsAndTernaryBranches() {
        var ast = evaluator.ast(
                "source.customer.tier == 'vip' ? source.customer.email : source.order_id");
        CelFieldReferences.Analysis analysis =
                CelFieldReferences.analyze(ast, Map.of("source", orderType));

        List<String> names = analysis.fields().stream().map(FieldDescriptor::getFullName).toList();
        assertThat(names).containsExactlyInAnyOrder(
                "test.cel.v1.Order.customer",
                "test.cel.v1.Customer.tier",
                "test.cel.v1.Customer.email",
                "test.cel.v1.Order.order_id");
        assertThat(analysis.wholeMessageVariables()).isEmpty();
    }

    @Test
    void extractsFieldsInsideComprehensionsWithoutMistakingShadowedIterVar() {
        var ast = evaluator.ast("source.items.exists(source, source.cents > 100 && source.sku != '')");
        CelFieldReferences.Analysis analysis =
                CelFieldReferences.analyze(ast, Map.of("source", orderType));

        List<String> names = analysis.fields().stream().map(FieldDescriptor::getFullName).toList();
        assertThat(names).containsExactlyInAnyOrder(
                "test.cel.v1.Order.items",
                "test.cel.v1.LineItem.cents",
                "test.cel.v1.LineItem.sku");
        assertThat(analysis.wholeMessageVariables()).isEmpty();
    }

    @Test
    void detectsWholeMessageVariableWhenRootReturnedDirectly() {
        var ast = evaluator.ast("source");
        CelFieldReferences.Analysis analysis =
                CelFieldReferences.analyze(ast, Map.of("source", orderType));

        assertThat(analysis.fields()).isEmpty();
        assertThat(analysis.wholeMessageVariables()).containsExactly("source");
    }
}
