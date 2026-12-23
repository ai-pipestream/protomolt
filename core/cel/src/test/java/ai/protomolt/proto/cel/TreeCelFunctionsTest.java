package ai.protomolt.proto.cel;

import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static ai.protomolt.proto.cel.CelTreeFixtures.linkNode;
import static ai.protomolt.proto.cel.CelTreeFixtures.node;
import static ai.protomolt.proto.cel.CelTreeFixtures.tree;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@code descendants}: order, root, leaves, bad fields, depth, and use with the list macros. */
class TreeCelFunctionsTest {
    private static final Message TREE = tree(
            node("a", node("a1", node("a1x")), node("a2")),
            node("b"),
            node("c", node("c1")));

    private final CelEvaluator evaluator = new CelEvaluator(CelEnvironmentFactory.builder()
            .addMessageVar("tree", CelTreeFixtures.TREE)
            .addMessageVar("links", CelTreeFixtures.LINKS)
            .addVar("any")
            .build());

    private Object eval(String expression, String name, Message value) {
        return evaluator.evaluateValue(expression, Map.of(name, value));
    }

    @Test
    void listsNodesInPreOrder() {
        assertEquals(List.of("a", "a1", "a1x", "a2", "b", "c", "c1"),
                eval("tree.descendants('content').map(n, n.text)", "tree", TREE));
    }

    @Test
    void globalFormMatchesTheMemberForm() {
        assertEquals(List.of("a", "a1", "a1x", "a2", "b", "c", "c1"),
                eval("descendants(tree, 'content').map(n, n.text)", "tree", TREE));
    }

    @Test
    void leavesTheRootOutAndAddsItWhenAsked() {
        Message root = node("root", node("child"));
        assertEquals(List.of("child"), eval("any.descendants('content').map(n, n.text)", "any", root));
        assertEquals(List.of("root", "child"),
                eval("([any] + any.descendants('content')).map(n, n.text)", "any", root));
    }

    @Test
    void aTreeWithoutChildrenIsEmpty() {
        assertEquals(0L, eval("size(tree.descendants('content'))", "tree", tree()));
    }

    @Test
    void nodesOfATypeWithoutTheFieldAreLeaves() {
        Message link = DynamicMessage.newBuilder(CelTreeFixtures.LINK)
                .setField(CelTreeFixtures.LINK.findFieldByName("url"), "https://a.example").build();
        Message links = DynamicMessage.newBuilder(CelTreeFixtures.LINKS)
                .addRepeatedField(CelTreeFixtures.LINKS.findFieldByName("content"), link).build();
        assertEquals(List.of("https://a.example"), eval("links.descendants('content').map(n, n.url)", "links", links));
    }

    @Test
    void readsOneofLikeAttributesWithHasAndJoinsText() {
        Message withLink = tree(node("see", linkNode("https://b.example")), node("end"));
        assertEquals("see https://b.example end",
                eval("tree.descendants('content').map(n, has(n.link) ? n.link.url : n.text).join(' ')",
                        "tree", withLink));
    }

    @Test
    void refusesAFieldTheRootDoesNotHave() {
        CelEvaluationException missing = assertThrows(CelEvaluationException.class,
                () -> eval("tree.descendants('children')", "tree", TREE));
        assertTrue(String.valueOf(rootMessage(missing)).contains("celtree.Tree has no repeated message field 'children'"),
                String.valueOf(rootMessage(missing)));
    }

    @Test
    void refusesAScalarOrSingularField() {
        assertThrows(CelEvaluationException.class, () -> eval("tree.descendants('notes')", "tree", TREE));
        assertThrows(CelEvaluationException.class, () -> eval("tree.descendants('single')", "tree", TREE));
    }

    @Test
    void refusesANonMessageReceiverAtCompileTimeOrRun() {
        assertThrows(RuntimeException.class, () -> eval("'text'.descendants('content')", "tree", TREE));
    }

    @Test
    void walksADeepTreeWithoutRecursion() {
        Message deep = node("leaf");
        for (int depth = 0; depth < 10_000; depth++) {
            deep = node("n", deep);
        }
        assertEquals(10_001L, eval("size(any.descendants('content'))", "any", tree(deep)));
    }

    private static String rootMessage(Throwable error) {
        Throwable cause = error;
        StringBuilder messages = new StringBuilder();
        while (cause != null) {
            messages.append(cause.getMessage()).append('\n');
            cause = cause.getCause();
        }
        return messages.toString();
    }
}
