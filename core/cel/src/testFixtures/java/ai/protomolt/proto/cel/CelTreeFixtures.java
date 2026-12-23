package ai.protomolt.proto.cel;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;

/**
 * A dynamic {@code celtree} schema for the tree function tests: a {@code Tree} root over
 * recursive {@code Node}s (text, children, an optional {@code Link}), a {@code Links} root whose
 * children are leaf {@code Link}s, and a {@code Holder} that carries a tree and a mapped output.
 */
public final class CelTreeFixtures {
    /** The {@code celtree.Link} message type: {@code url}. */
    public static final Descriptor LINK;
    /** The {@code celtree.Node} message type: {@code text}, {@code content}, {@code link}. */
    public static final Descriptor NODE;
    /** The {@code celtree.Tree} root: {@code content}, scalar {@code notes}, singular {@code single}. */
    public static final Descriptor TREE;
    /** The {@code celtree.Links} root: {@code content} of leaf links. */
    public static final Descriptor LINKS;
    /** The {@code celtree.Holder} message type: {@code doc} tree and string {@code output}. */
    public static final Descriptor HOLDER;
    static {
        try {
            DescriptorProto link = DescriptorProto.newBuilder().setName("Link")
                    .addField(field("url", 1, Type.TYPE_STRING)).build();
            DescriptorProto node = DescriptorProto.newBuilder().setName("Node")
                    .addField(field("text", 1, Type.TYPE_STRING))
                    .addField(repeated("content", 2, ".celtree.Node"))
                    .addField(field("link", 3, Type.TYPE_MESSAGE).setTypeName(".celtree.Link")).build();
            DescriptorProto tree = DescriptorProto.newBuilder().setName("Tree")
                    .addField(repeated("content", 1, ".celtree.Node"))
                    .addField(field("notes", 2, Type.TYPE_STRING))
                    .addField(field("single", 3, Type.TYPE_MESSAGE).setTypeName(".celtree.Node")).build();
            DescriptorProto links = DescriptorProto.newBuilder().setName("Links")
                    .addField(repeated("content", 1, ".celtree.Link")).build();
            DescriptorProto holder = DescriptorProto.newBuilder().setName("Holder")
                    .addField(field("doc", 1, Type.TYPE_MESSAGE).setTypeName(".celtree.Tree"))
                    .addField(field("output", 2, Type.TYPE_STRING)).build();
            FileDescriptor file = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
                    .setName("cel_tree_fixtures.proto").setPackage("celtree").setSyntax("proto3")
                    .addMessageType(link).addMessageType(node).addMessageType(tree)
                    .addMessageType(links).addMessageType(holder).build(), new FileDescriptor[0]);
            LINK = file.findMessageTypeByName("Link");
            NODE = file.findMessageTypeByName("Node");
            TREE = file.findMessageTypeByName("Tree");
            LINKS = file.findMessageTypeByName("Links");
            HOLDER = file.findMessageTypeByName("Holder");
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private CelTreeFixtures() {
    }

    /**
     * Builds a {@code Node} with text and children.
     *
     * @param text the node's text
     * @param children the node's children, in order
     * @return the node
     */
    public static Message node(String text, Message... children) {
        DynamicMessage.Builder builder = DynamicMessage.newBuilder(NODE).setField(NODE.findFieldByName("text"), text);
        for (Message child : children) {
            builder.addRepeatedField(NODE.findFieldByName("content"), child);
        }
        return builder.build();
    }

    /**
     * Builds a {@code Node} with no text that carries a link.
     *
     * @param url the link's url
     * @return the node
     */
    public static Message linkNode(String url) {
        Message link = DynamicMessage.newBuilder(LINK).setField(LINK.findFieldByName("url"), url).build();
        return DynamicMessage.newBuilder(NODE).setField(NODE.findFieldByName("link"), link).build();
    }

    /**
     * Builds a {@code Tree} root over the given top-level nodes.
     *
     * @param nodes the top-level nodes, in order
     * @return the tree
     */
    public static Message tree(Message... nodes) {
        DynamicMessage.Builder builder = DynamicMessage.newBuilder(TREE);
        for (Message node : nodes) {
            builder.addRepeatedField(TREE.findFieldByName("content"), node);
        }
        return builder.build();
    }

    private static FieldDescriptorProto.Builder field(String name, int number, Type type) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number).setType(type);
    }

    private static FieldDescriptorProto.Builder repeated(String name, int number, String typeName) {
        return field(name, number, Type.TYPE_MESSAGE).setLabel(Label.LABEL_REPEATED).setTypeName(typeName);
    }
}
