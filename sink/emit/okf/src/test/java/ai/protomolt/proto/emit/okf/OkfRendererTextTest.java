package ai.protomolt.proto.emit.okf;

import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OkfRendererTextTest {

    @Test
    void frontmatterKeepsYamlIndicatorsAndImplicitTypesAsStrings() {
        StringBuilder doc = new StringBuilder();
        OkfRenderer.frontmatter(doc, "Protobuf Message", "Null", "Caution:",
                Map.of("id", "2018"), "true", null);
        assertThat(doc.toString()).isEqualTo("""
                ---
                type: "Protobuf Message"
                title: "Null"
                description: "Caution:"
                tags: ["owner:true", "id:2018"]
                ---

                """);
        for (String value : List.of("- example", "true", "2018", "---", "a: b", "null")) {
            assertThat(OkfRenderer.yaml(value)).isEqualTo("\"" + value + "\"");
        }
    }

    @Test
    void lineBreaksAndControlsCannotEndTheFrontmatter() {
        assertThat(OkfRenderer.yaml("a\r\n---\n\"\\\t\u0085\u2028😀"))
                .isEqualTo("\"a\\u000d\\u000a---\\u000a\\\"\\\\\\u0009\\u0085\\u2028😀\"");
    }

    @Test
    void subjectPunctuationCannotCloseTheIndexLink() {
        var store = new InMemorySchemaRegistryStore();
        store.register("a]b", "syntax = \"proto3\"; message Example {}", List.of());
        for (boolean nested : List.of(false, true)) {
            var bundle = OkfRegistryBundles.render(store, new OkfRenderer.Options("Demo", null, nested));
            assertThat(bundle.text("subjects/index.md")).contains("[a\\]b](a_b.md)");
            assertThat(bundle.text("subjects/a_b.md")).contains("title: \"a]b\"");
        }
    }
}
