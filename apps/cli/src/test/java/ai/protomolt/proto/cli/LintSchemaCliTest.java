package ai.protomolt.proto.cli;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.grpc.service.ProtoMoltCatalog;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.networknt.schema.InputFormat;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LintSchemaCliTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String META = "ai/protomolt/proto/meta/v1/metadata.proto";
    private static final String VALIDATE = "ai/protomolt/proto/validate/v1/validate.proto";
    private static final String INDEX = "ai/protomolt/proto/index/hints/v1/indexing_hints.proto";
    private static final String SHOP = "demo/shop/v1/shop.proto";

    private static String resource(String name) throws IOException {
        try (var in = LintSchemaCliTest.class.getResourceAsStream("/" + name)) {
            assertThat(in).as(name).isNotNull();
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static ObjectNode request(String proto, String... imports) throws IOException {
        var request = JSON.createObjectNode();
        var sources = request.putObject("schema").put("root", SHOP).putObject("sources").put(SHOP, proto);
        for (String file : imports) {
            sources.put(file, resource(file));
        }
        return request;
    }

    private static String invoke(int expected, ObjectNode input, String... args) throws Exception {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        int status = ProtoMoltCli.run(args, new ByteArrayInputStream(JSON.writeValueAsBytes(input)),
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8),
                ProtoMoltCatalog.full(ActionContext.create()));
        assertThat(status).as("stderr %s, stdout %s", err, out).isEqualTo(expected);
        if (expected != 2) {
            assertThat(err.size()).isZero();
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    private static JsonNode report(int exit, ObjectNode input) throws Exception {
        String json = invoke(exit, input, "lint-schema", "--format", "json");
        var schema = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
                .getSchema(resource("lint-report.schema.json"));
        assertThat(schema.validate(json, InputFormat.JSON)).isEmpty();
        return JSON.readTree(json).required("issues");
    }

    @Test
    void demoUsesRealOptionsAndPublishedReportSchema() throws Exception {
        var shop = request(resource("demo_shop.proto"), META, VALIDATE, INDEX);
        shop.putArray("searchableFields").add("demo.shop.v1.Customer.display_name").add("demo.shop.v1.Customer.id");
        var issues = report(0, shop);
        assertThat(issues.findValuesAsText("file")).containsOnly(SHOP);
        assertThat(issues.findValuesAsText("severity")).containsOnly("LINT_SEVERITY_WARNING");
        assertThat(issues.findValuesAsText("path")).contains("demo.shop.v1.LineItem")
                .doesNotContain("demo.shop.v1.Order", "demo.shop.v1.Customer");
        assertThat(issues).filteredOn(i -> i.path("ruleId").asText().equals("index.missing"))
                .extracting(i -> i.path("path").asText()).containsExactly("demo.shop.v1.Customer.id");
        assertThat(invoke(1, shop, "lint-schema", "--strict")).isEqualTo(invoke(0, shop, "lint-schema"));
        assertThat(invoke(0, shop, "lint-schema", "--format", "plain"))
                .contains(SHOP + ":demo.shop.v1.Customer.id WARNING index.missing");
        assertThat(invoke(0, shop, "lint-schema", "--format", "terminal")).contains("Findings: " + issues.size());
    }

    @Test
    void followsCyclesMapsAndRpcTypesAndHonorsExplicitEntryTypes() throws Exception {
        var input = request("""
                syntax = "proto3"; package t;
                message Root { map<string, Item> items = 1; }
                message Item { Root parent = 1; Kind kind = 2; }
                enum Kind { ZERO = 0; }
                message Extra { Extra self = 1; }
                enum Other { OTHER = 0; }
                service Store { rpc Save(Root) returns (Root); }
                """);
        JsonNode issues = report(0, input);
        assertThat(issues).filteredOn(i -> i.path("ruleId").asText().equals("type.unused"))
                .extracting(i -> i.path("path").asText()).containsExactly("t.Extra", "t.Other");
        assertThat(issues.findValuesAsText("path")).noneMatch(path -> path.contains("ItemsEntry"));
        input.putArray("entryTypes").add("t.Other").add("t.Extra");
        assertThat(report(0, input).findValuesAsText("ruleId")).containsOnly("meta.description");
        input.putArray("entryTypes").add("t.Missing");
        assertThat(report(1, input).findValuesAsText("ruleId")).contains("target.unknown");
    }

    @Test
    void invalidSizesAndDisabledSearchAreErrorsEvenWithoutStrict() throws Exception {
        var input = request("""
                syntax = "proto3"; package t;
                import "ai/protomolt/proto/validate/v1/validate.proto";
                import "ai/protomolt/proto/index/hints/v1/indexing_hints.proto";
                message Doc {
                  string name = 1 [(ai.protomolt.proto.validate.v1.field) = {string: {min_len: 8 max_len: 2}},
                    (ai.protomolt.proto.index.hints.v1.index) = {type: INDEX_FIELD_TYPE_SKIP}];
                  bytes id = 2 [(ai.protomolt.proto.validate.v1.field) = {bytes: {len: 2 min_len: 3}}];
                }
                """, VALIDATE, INDEX);
        input.putArray("searchableFields").add("t.Doc.name");
        assertThat(report(1, input)).filteredOn(i -> i.path("severity").asText().equals("LINT_SEVERITY_ERROR"))
                .extracting(i -> i.path("ruleId").asText())
                .containsExactly("index.disabled", "validation.bounds", "validation.bounds");
    }

    @Test
    void malformedIndexHintsDoNotHideLaterSearchableFields() throws Exception {
        var input = request("""
                syntax = "proto3"; package t;
                import "ai/protomolt/proto/index/hints/v1/indexing_hints.proto";
                message Doc {
                  string name = 1 [(ai.protomolt.proto.index.hints.v1.index) = {
                    sub_fields: {type: INDEX_FIELD_TYPE_KEYWORD}}];
                  string title = 2 [(ai.protomolt.proto.index.hints.v1.index) = {vector_dims: -1}];
                  string body = 3;
                }
                """, INDEX);
        input.putArray("searchableFields").add("t.Doc.name").add("t.Doc.title").add("t.Doc.body");
        var issues = report(1, input);
        assertThat(issues).filteredOn(i -> i.path("ruleId").asText().equals("index.invalid"))
                .extracting(i -> i.path("path").asText()).containsExactly("t.Doc.name", "t.Doc.title");
        assertThat(issues).filteredOn(i -> i.path("ruleId").asText().equals("index.missing"))
                .extracting(i -> i.path("path").asText()).containsExactly("t.Doc.body");
    }

    @Test
    void skippedSearchableMapFailsWithoutStrict() throws Exception {
        var input = request("""
                syntax = "proto3"; package t;
                import "ai/protomolt/proto/index/hints/v1/indexing_hints.proto";
                message Doc {
                  map<string, string> tags = 1 [(ai.protomolt.proto.index.hints.v1.index) = {map_mode: MAP_MODE_SKIP}];
                }
                """, INDEX);
        input.putArray("searchableFields").add("t.Doc.tags");
        assertThat(report(1, input)).filteredOn(i -> i.path("ruleId").asText().equals("index.disabled"))
                .extracting(i -> i.path("path").asText()).containsExactly("t.Doc.tags");
    }

    @Test
    void rejectsConflictingRulesInsideCollectionsAndChecksSearchableLabels() throws Exception {
        var input = request("""
                syntax = "proto3"; package t;
                import "ai/protomolt/proto/validate/v1/validate.proto";
                import "ai/protomolt/proto/meta/v1/metadata.proto";
                message Doc {
                  repeated string names = 1 [(ai.protomolt.proto.validate.v1.field) = {
                    repeated: {items: {string: {len: 4 max_len: 2}}}}];
                  map<string, bytes> ids = 2 [(ai.protomolt.proto.validate.v1.field) = {
                    map: {values: {bytes: {min_len: 4 max_len: 1}}}}];
                  string title = 3 [(ai.protomolt.proto.meta.v1.field) = {
                    description: " " labels: {key: "searchable" value: "true"}}];
                }
                """, VALIDATE, META);
        var issues = report(1, input);
        assertThat(issues).filteredOn(i -> i.path("ruleId").asText().equals("validation.bounds"))
                .extracting(i -> i.path("path").asText()).containsExactly("t.Doc.names", "t.Doc.ids");
        assertThat(issues).filteredOn(i -> i.path("path").asText().equals("t.Doc.title"))
                .extracting(i -> i.path("ruleId").asText()).containsExactly("meta.description", "index.missing");
    }

    @Test
    void followsValidatorDispatchForWrappedStringsAndBytes() throws Exception {
        var input = request("""
                syntax = "proto3"; package t;
                import "ai/protomolt/proto/validate/v1/validate.proto";
                import "google/protobuf/wrappers.proto";
                message Doc {
                  google.protobuf.StringValue title = 1 [(ai.protomolt.proto.validate.v1.field) = {
                    string: {min_len: 5 max_len: 2}}];
                  google.protobuf.BytesValue id = 2 [(ai.protomolt.proto.validate.v1.field) = {
                    bytes: {len: 4 max_len: 1}}];
                  repeated google.protobuf.StringValue tags = 3 [(ai.protomolt.proto.validate.v1.field) = {
                    repeated: {items: {string: {min_len: 5 max_len: 2}}}}];
                  map<string, google.protobuf.BytesValue> by_name = 4 [(ai.protomolt.proto.validate.v1.field) = {
                    map: {values: {bytes: {len: 4 max_len: 1}}}}];
                }
                """, VALIDATE);
        assertThat(report(1, input)).filteredOn(i -> i.path("ruleId").asText().equals("validation.bounds"))
                .extracting(i -> i.path("path").asText())
                .containsExactly("t.Doc.title", "t.Doc.id", "t.Doc.tags", "t.Doc.by_name");
    }

    @Test
    void sizeRulesRespectTheFieldTypeAndNonnegativeDomain() throws Exception {
        var input = request("""
                syntax = "proto3"; package t;
                import "ai/protomolt/proto/validate/v1/validate.proto";
                message Doc {
                  string impossible = 1 [(ai.protomolt.proto.validate.v1.field) = {
                    string: {min_len: -4 max_len: -2}}];
                  string empty = 2 [(ai.protomolt.proto.validate.v1.field) = {
                    string: {min_len: -4 max_len: 0}}];
                  int32 number = 3 [(ai.protomolt.proto.validate.v1.field) = {
                    string: {min_len: 5 max_len: 2}}];
                  repeated int32 numbers = 4 [(ai.protomolt.proto.validate.v1.field) = {
                    repeated: {items: {string: {min_len: 5 max_len: 2}}}}];
                  map<string, int32> counts = 5 [(ai.protomolt.proto.validate.v1.field) = {
                    map: {keys: {string: {len: 2 min_len: 5}} values: {bytes: {len: 2 min_len: 5}}}}];
                }
                """, VALIDATE);
        assertThat(report(1, input)).filteredOn(i -> i.path("ruleId").asText().equals("validation.bounds"))
                .extracting(i -> i.path("path").asText()).containsExactly("t.Doc.impossible", "t.Doc.counts");
    }

    @Test
    void blankAndDuplicateFileNamesGiveFatalReports() throws Exception {
        var blank = JSON.createObjectNode();
        blank.putObject("schema").putObject("sources").put("  ", "syntax = \"proto3\"; message T {}");
        assertThat(report(1, blank).findValuesAsText("file")).containsExactly("<schema>");

        var unnamed = FileDescriptorProto.newBuilder().addMessageType(DescriptorProto.newBuilder().setName("T")).build();
        var first = FileDescriptorProto.newBuilder().setName("a.proto").build();
        var second = unnamed.toBuilder().setName("a.proto").build();
        for (var files : List.of(FileDescriptorSet.newBuilder().addFile(FileDescriptorProto.getDefaultInstance()).build(),
                FileDescriptorSet.newBuilder().addFile(unnamed).build(),
                FileDescriptorSet.newBuilder().addFile(first).addFile(second).build())) {
            var input = JSON.createObjectNode();
            input.putObject("schema").put("descriptorSetBase64",
                    Base64.getEncoder().encodeToString(files.toByteArray()));
            var issues = report(1, input);
            assertThat(issues.findValuesAsText("ruleId")).containsExactly("source.unresolved");
            assertThat(issues.findValuesAsText("severity")).containsExactly("LINT_SEVERITY_FATAL");
            assertThat(issues.findValuesAsText("path")).containsExactly("/schema");
        }
    }

    @Test
    void cleanSubjectAndInvalidSourceHaveDistinctReports() throws Exception {
        var clean = request("""
                syntax = "proto3"; package t;
                import "ai/protomolt/proto/meta/v1/metadata.proto";
                message Good {
                  option (ai.protomolt.proto.meta.v1.message) = {description: "Document"};
                  string id = 1 [(ai.protomolt.proto.meta.v1.field) = {description: "Identifier"}];
                }
                """, META).put("subject", SHOP);
        assertThat(report(0, clean)).isEmpty();
        assertThat(invoke(0, clean, "lint-schema", "--strict", "--format", "plain")).isEmpty();
        for (var bad : List.of(clean.put("subject", "missing.proto"), request("syntax = \"proto3\"; message Bad { nope }"))) {
            assertThat(report(1, bad).findValuesAsText("severity")).containsExactly("LINT_SEVERITY_FATAL");
        }
        assertThat(invoke(2, clean, "list-types", "--strict")).isEmpty();
        assertThat(invoke(2, clean, "lint-schema", "--format", "unknown")).isEmpty();
    }
}
