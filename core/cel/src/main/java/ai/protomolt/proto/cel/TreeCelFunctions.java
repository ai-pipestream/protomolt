package ai.protomolt.proto.cel;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.runtime.CelFunctionBinding;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * Tree functions every CEL environment gets: {@code msg.descendants('field')} and
 * {@code descendants(msg, 'field')} list the messages under {@code msg} reached through the
 * repeated message field of that name, in document order (pre-order, parents before children).
 * The receiver itself is not in the list. A node whose type has no field of that name is a leaf;
 * the receiver must have it, as a repeated message field.
 */
public final class TreeCelFunctions {
    private static final String MEMBER = "message_descendants_string";
    private static final String GLOBAL = "descendants_message_string";

    private TreeCelFunctions() {
    }

    /** Returns the compiler declarations of the tree functions. */
    public static List<CelFunctionDecl> declarations() {
        ListType nodes = ListType.create(SimpleType.DYN);
        return List.of(CelFunctionDecl.newFunctionDeclaration("descendants",
                CelOverloadDecl.newMemberOverload(MEMBER, nodes, SimpleType.DYN, SimpleType.STRING),
                CelOverloadDecl.newGlobalOverload(GLOBAL, nodes, SimpleType.DYN, SimpleType.STRING)));
    }

    /** Returns the runtime bindings of the tree functions. */
    public static List<CelFunctionBinding> bindings() {
        return List.of(
                CelFunctionBinding.from(MEMBER, Message.class, String.class, TreeCelFunctions::descendants),
                CelFunctionBinding.from(GLOBAL, Message.class, String.class, TreeCelFunctions::descendants));
    }

    /**
     * Lists the messages under {@code root} reached through {@code childField}, in pre-order.
     *
     * @param root the message whose descendants are listed; not part of the result
     * @param childField the name of the repeated message field that holds a node's children
     * @return the descendants, parents before their children, siblings in field order
     * @throws IllegalArgumentException if {@code root} has no repeated message field of that name
     */
    public static List<Message> descendants(Message root, String childField) {
        FieldDescriptor rootField = root.getDescriptorForType().findFieldByName(childField);
        if (!isChildField(rootField)) {
            throw new IllegalArgumentException("descendants: " + root.getDescriptorForType().getFullName()
                    + " has no repeated message field '" + childField + "'");
        }
        List<Message> result = new ArrayList<>();
        Deque<Message> pending = new ArrayDeque<>();
        pushChildren(pending, root, rootField);
        while (!pending.isEmpty()) {
            Message node = pending.pop();
            result.add(node);
            FieldDescriptor field = node.getDescriptorForType().findFieldByName(childField);
            if (isChildField(field)) {
                pushChildren(pending, node, field);
            }
        }
        return result;
    }

    private static boolean isChildField(FieldDescriptor field) {
        return field != null && field.isRepeated() && !field.isMapField()
                && field.getJavaType() == FieldDescriptor.JavaType.MESSAGE;
    }

    private static void pushChildren(Deque<Message> pending, Message node, FieldDescriptor field) {
        for (int i = node.getRepeatedFieldCount(field) - 1; i >= 0; i--) {
            pending.push((Message) node.getRepeatedField(field, i));
        }
    }
}
