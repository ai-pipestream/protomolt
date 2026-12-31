package ai.protomolt.proto.serve;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.emit.okf.OkfRegistryBundles;
import ai.protomolt.proto.emit.okf.OkfRenderer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code --demo} gives every surface instant material: the demo types resolve by name on the
 * verbs, and the demo schema is a subject in the (temp-dir) registry.
 */
class DemoModeTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static ProtoMoltServe serve;
    private static HttpClient http;
    private static String base;

    @BeforeAll
    static void start() {
        // The demo workflow calls this server's own gRPC port, which needs the loopback
        // allowance the local launch configurations pass.
        serve = ProtoMoltServe.start(new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0,
                null, true, null, null, List.of(), null, LoopbackOutbound.policy()));
        http = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + serve.httpPort();
    }

    @AfterAll
    static void stop() {
        serve.close();
    }

    private static JsonNode post(String path, String body) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(base + path))
                        .header("content-type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return MAPPER.readTree(response.body());
    }

    @Test
    void demoWorkflowIsStoredAndRunsByName() throws Exception {
        HttpResponse<String> listed = http.send(HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + serve.registryPort()
                                + "/protomolt/workflows")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(listed.body()).contains("compile-and-list");

        JsonNode run = post("/grpc-json/ProtoMoltService/RunWorkflow", """
                {"workflowName": "compile-and-list",
                 "input": {"sources": {"d.proto":
                   "syntax = \\"proto3\\"; package d; message Demo { int32 n = 1; }"}}}
                """);
        assertThat(run.path("ok").asBoolean()).as(run.toString()).isTrue();
        assertThat(run.path("output").path("types").findValuesAsText("fullName"))
                .contains("d.Demo");
    }

    @Test
    void demoRegistryLinksResolveInsideTheExport(@TempDir Path dir) {
        try (var store = RegistryStoreMount.openStore(dir, true)) {
            DemoSchemas.seed(DescriptorRegistry.create(), store);
            for (boolean nested : List.of(false, true)) {
                var bundle = OkfRegistryBundles.render(store, new OkfRenderer.Options("Demo", null, nested));
                assertThat(bundle.text("subjects/demo_shop_v1_shop.proto.md"))
                        .contains("](../messages/demo.shop.v1.Order.md)");
                for (String path : bundle.paths()) {
                    String text = bundle.text(path);
                    for (int i = text.indexOf("]("); i >= 0; i = text.indexOf("](", i + 2)) {
                        String target = text.substring(i + 2, text.indexOf(')', i + 2));
                        String resolved = Path.of(path).resolveSibling(target).normalize().toString()
                                .replace(java.io.File.separatorChar, '/');
                        assertThat(bundle.paths()).as("%s links to %s", path, target).contains(resolved);
                    }
                }
            }
        }
    }

    @Test
    void exportsDemoSchemaAsStandaloneAndNestedOkf() throws Exception {
        for (boolean nested : List.of(false, true)) {
            JsonNode files = post("/grpc-json/ProtoMoltService/EmitOkf", """
                    {"schema":{"type":"demo.shop.v1.Order"},"title":"Shop","nested":%s}
                    """.formatted(nested)).path("files");
            String root = files.path("index.md").asText();
            assertThat(root).startsWith(nested ? "# Shop" : "---\nokf_version: \"0.3\"\n---")
                    .contains("](messages/index.md)", "](enums/index.md)", "](services/index.md)");
            assertThat(files.path("messages/demo.shop.v1.Order.md").asText())
                    .contains("](../enums/demo.shop.v1.Order.Status.md)");
            assertThat(files.path("enums/demo.shop.v1.Order.Status.md").asText()).contains("type: ");
            assertThat(files.path("services/demo.shop.v1.OrderService.md").asText())
                    .contains("](../messages/demo.shop.v1.Order.md)");
        }
    }

    @Test
    void demoTypesResolveByName() throws Exception {
        JsonNode result = post("/grpc-json/ProtoMoltService/ListTypes", """
                {"filter": "demo.shop"}
                """);
        assertThat(result.path("types").findValuesAsText("fullName"))
                .contains("demo.shop.v1.Order", "demo.shop.v1.Customer", "demo.shop.v1.OrderService");
    }

    @Test
    void validationRulesFireOnTheDemoSchema() throws Exception {
        JsonNode result = post("/grpc-json/ProtoMoltService/ValidateMessage", """
                {"schema": {"type": "demo.shop.v1.Order"},
                 "message": {"id": "not-a-uuid", "items": []}}
                """);
        assertThat(result.path("valid").asBoolean()).isFalse();
        assertThat(result.path("violations").findValuesAsText("field").toString())
                .contains("id");
    }

    @Test
    void indexMappingsRenderFromTheDemoHints() throws Exception {
        JsonNode result = post("/grpc-json/ProtoMoltService/RenderIndexMappings", """
                {"schema": {"type": "demo.shop.v1.Order"}, "engine": "INDEX_ENGINE_OPENSEARCH"}
                """);
        // RenderIndexMappings returns RenderIndexMappingsResponse: the engine it rendered for,
        // and the artifact under 'mappings'. The artifact's own shape is the engine's, not
        // ProtoMolt's.
        assertThat(result.path("engine").asText()).isEqualTo("INDEX_ENGINE_OPENSEARCH");
        assertThat(result.path("mappings").path("properties").isObject()).isTrue();
    }

    @Test
    void demoSubjectsAreInTheRegistry() throws Exception {
        HttpResponse<String> subjects = http.send(HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + serve.registryPort() + "/subjects")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(subjects.statusCode()).isEqualTo(200);
        assertThat(subjects.body()).contains(DemoSchemas.SHOP_SUBJECT);
    }

    @Test
    void everyDemoSubjectExposesItsRegistrationBreakdown() throws Exception {
        String registry = base + "/api/protomolt";
        var subjects = http.send(HttpRequest.newBuilder(URI.create(registry + "/subjects")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        var names = MAPPER.readTree(subjects.body());
        assertThat(names).hasSize(DemoSchemas.OPTION_SUBJECTS.size() + 1);
        for (var name : names) {
            var query = MAPPER.createObjectNode().put("subject", name.asText()).put("version", 1);
            var response = http.send(HttpRequest.newBuilder(
                            URI.create(registry + "/protomolt/actions/documentation-score"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(query.toString())).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            var result = MAPPER.readTree(response.body());
            assertThat(result.path("subject")).isEqualTo(name);
            assertThat(result.path("version").asInt()).isOne();
            var score = result.path("score");
            assertThat(score.path("eligible").asInt()).as(name.asText()).isPositive();
            assertThat(score.path("total").asInt()).isEqualTo(score.path("coveragePoints").asInt()
                    + score.path("metadataPoints").asInt() + score.path("reusePoints").asInt());
            if (DemoSchemas.SHOP_SUBJECT.equals(name.asText())) {
                assertThat(score.path("documented").asInt()).isPositive();
                assertThat(score.path("coveragePoints").asInt()).isPositive();
            }
        }
    }

    @Test
    void metadataBagCarriesTheDeclaredOptions() throws Exception {
        JsonNode result = post("/grpc-json/ProtoMoltService/ExtractMetadata", """
                {"schema": {"type": "demo.shop.v1.Customer"}}
                """);
        assertThat(result.path("metadata").path("field.email.sensitivity").asText())
                .isEqualTo("pii");
    }
}
