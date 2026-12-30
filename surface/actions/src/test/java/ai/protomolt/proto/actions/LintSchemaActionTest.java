package ai.protomolt.proto.actions;

import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import java.util.Base64;
import org.junit.jupiter.api.Test;

import static ai.protomolt.proto.actions.TestFixtures.MAPPER;
import static org.assertj.core.api.Assertions.assertThat;

class LintSchemaActionTest {
    private final ActionCatalog catalog = ActionCatalog.defaults(TestFixtures.personContext());

    @Test
    void fileSubjectTypeAndSerializedDescriptorsPreserveMetadata() throws Exception {
        var input = MAPPER.createObjectNode().put("subject", "actions/person.proto");
        var expected = catalog.execute("lint-schema", input);
        assertThat(expected.findValuesAsText("path")).containsExactly("actions.test.Person.age", "actions.test.Person.nickname");
        assertThat(expected.findValuesAsText("ruleId")).containsOnly("meta.description");
        assertThat(expected.findValuesAsText("file")).containsOnly("actions/person.proto");

        input.removeAll().putObject("schema").put("type", "actions.test.Person");
        assertThat(catalog.execute("lint-schema", input)).isEqualTo(expected);

        var set = FileDescriptorSet.newBuilder().addFile(TestFixtures.personFile().toProto()).build();
        input.putObject("schema").put("descriptorSetBase64", Base64.getEncoder().encodeToString(set.toByteArray()));
        assertThat(catalog.execute("lint-schema", input)).isEqualTo(expected);
    }

    @Test
    void absentAndUnknownSubjectsNeverFallBackToEveryRegisteredType() throws Exception {
        var input = MAPPER.createObjectNode();
        assertThat(catalog.execute("lint-schema", input).findValuesAsText("ruleId")).containsExactly("source.unresolved");
        input.put("subject", "person.proto");
        var result = catalog.execute("lint-schema", input);
        assertThat(result.findValuesAsText("severity")).containsExactly("LINT_SEVERITY_FATAL");
        assertThat(result.findValuesAsText("file")).containsExactly("person.proto");
    }
}
