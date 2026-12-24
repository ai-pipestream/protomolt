package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import ai.protomolt.proto.registry.StoreFederationPeer;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Unit tests for {@link ApicurioFederationPeer}: shared outbound policy enforcement, URI
 * credential hygiene, and the refusal of rules that name no mode, of listings without a readable
 * list, and of references into another group.
 */
class ApicurioFederationPeerTest {

    private static final String ARTIFACT_RULE = "/groups/fed-unit/artifacts/orders/rules/COMPATIBILITY";
    private static final String GLOBAL_RULE = "/admin/rules/COMPATIBILITY";
    private static final String VERSIONS = "/groups/fed-unit/artifacts/orders/versions";
    private static final String ARTIFACTS = "/search/artifacts";
    private static final String NOT_FOUND = "404";
    private static final String FULL_RULE = "{\"ruleType\":\"COMPATIBILITY\",\"config\":\"FULL\"}";

    private static final String TAG_PROTO = """
            syntax = "proto3";
            package fed.v1;
            message Tag {
              string key = 1;
            }
            """;
    private static final String ORDER_V1 = """
            syntax = "proto3";
            package fed.v1;
            message Order {
              string id = 1;
            }
            """;
    private static final String ORDER_V2 = """
            syntax = "proto3";
            package fed.v1;
            message Order {
              string id = 1;
              string note = 2;
            }
            """;
    private static final String INCOMPATIBLE_ORDER = """
            syntax = "proto3";
            package fed.v1;
            message Order {
              int32 id = 1;
            }
            """;
    private static final String TAGGED_ORDER = """
            syntax = "proto3";
            package fed.v1;
            import "tag.proto";
            message Order {
              string id = 1;
              Tag tag = 2;
            }
            """;

    @Test
    void enforcesOutboundPolicyAndSanitizesCredentialsInTargetLabelAndErrors() {
        ApicurioFederationPeer peer = ApicurioFederationPeer.builder()
                .registryUrl("http://admin:super-secret-pw@127.0.0.1:18080")
                .groupId("fed-unit")
                .build();

        assertThat(peer.target())
                .contains("group=fed-unit")
                .doesNotContain("super-secret-pw");

        assertThatThrownBy(peer::subjects)
                .isInstanceOf(OutboundChannelPolicyException.class)
                .satisfies(err -> assertThat(err.getMessage()).doesNotContain("super-secret-pw"));
    }

    @Test
    void compatibilityReadFailsClosedOnANon404RuleResponse() throws IOException {
        CopyOnWriteArrayList<String> paths = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            paths.add(path);
            int status = path.contains("/admin/rules") ? 500 : 404;
            byte[] body = ("{\"status\":" + status + "}").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        try {
            ApicurioFederationPeer peer = ApicurioFederationPeer.builder()
                    .registryUrl("http://127.0.0.1:" + server.getAddress().getPort())
                    .groupId("fed-unit")
                    .outboundPolicy(OutboundAllowedCidrs.policy("127.0.0.0/8,::1/128", "test"))
                    .build();
            assertThatThrownBy(() -> peer.compatibilityMode("orders"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("global compatibility rule");
            assertThat(paths).anyMatch(path -> path.contains("/admin/rules"));
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest(name = "{0} {1}")
    @CsvSource({
        "409, RuleViolationException, IncompatibleRegistrationException",
        "400, RuleViolationException, IncompatibleRegistrationException",
        "409, '', IncompatibleRegistrationException",
        "409, VersionAlreadyExistsException, ConcurrentRegistrationConflictException",
        "400, InvalidArtifactIdException, InvalidSchemaException",
        "400, '', InvalidSchemaException",
        "422, UnprocessableSchemaException, InvalidSchemaException"
    })
    void aRefusedRegistrationIsClassifiedByItsErrorName(int status, String name, String expected)
            throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            boolean registers = "POST".equals(exchange.getRequestMethod());
            int code = registers ? status : 404;
            String error = registers ? name : "ArtifactNotFoundException";
            byte[] body = ("{\"status\":" + code + (error.isEmpty() ? "" : ",\"name\":\"" + error + "\"")
                    + ",\"title\":\"the registry said no\"}").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(code, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        try {
            ApicurioFederationPeer peer = ApicurioFederationPeer.builder()
                    .registryUrl("http://127.0.0.1:" + server.getAddress().getPort())
                    .groupId("fed-unit")
                    .outboundPolicy(OutboundAllowedCidrs.policy("127.0.0.0/8,::1/128", "test"))
                    .build();

            assertThatThrownBy(() -> peer.registerTextVersion(
                    "orders", "syntax = \"proto3\";", List.of()))
                    .satisfies(e -> assertThat(e.getClass().getSimpleName()).isEqualTo(expected))
                    .hasMessageContaining("the registry said no");
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest(name = "[{index}] {0} rule answers {1}")
    @CsvSource(delimiter = '|', nullValues = "EMPTY", value = {
        "artifact | {\"ruleType\":\"COMPATIBILITY\",\"config\":\"SIDEWAYS\"}",
        "artifact | {\"ruleType\":\"COMPATIBILITY\",\"config\":\"\"}",
        "artifact | {\"ruleType\":\"COMPATIBILITY\"}",
        "artifact | []",
        "artifact | not json",
        "artifact | EMPTY",
        "global | {\"ruleType\":\"COMPATIBILITY\",\"config\":\"SIDEWAYS\"}",
        "global | {\"ruleType\":\"COMPATIBILITY\",\"config\":\"\"}",
        "global | {\"ruleType\":\"COMPATIBILITY\"}",
        "global | []",
        "global | not json",
        "global | EMPTY"
    })
    void aSuccessfulAnswerThatNamesNoModeRegistersNothing(String scope, String body) throws Exception {
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            registry.holdsVersion("fed-unit", "orders", ORDER_V1, "[]");
            boolean artifact = "artifact".equals(scope);
            registry.answers(artifact ? ARTIFACT_RULE : GLOBAL_RULE, body == null ? "" : body);
            if (artifact) {
                registry.answers(GLOBAL_RULE, FULL_RULE);
            }
            local.register("orders", ORDER_V1, List.of());
            local.register("orders", ORDER_V2, List.of());
            ApicurioFederationPeer peer = registry.peer("fed-unit");

            Throwable stopped = catchThrowable(() -> SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(local), peer,
                    Options.forSubjects(List.of("orders")).withFallbackCompatibilityMode("NONE")));

            assertThat(registry.registrations()).isEmpty();
            assertThat(stopped).isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining(scope)
                    .hasMessageContaining("compatibility rule");
            assertThatThrownBy(() -> peer.compatibilityMode("orders")).hasMessage(stopped.getMessage());
            assertThat(registry.requests).contains("GET " + ARTIFACT_RULE);
            if (artifact) {
                assertThat(registry.requests)
                        .as("a broken artifact rule must not read as the global one")
                        .doesNotContain("GET " + GLOBAL_RULE);
            }
        }
    }

    @ParameterizedTest(name = "{0} rule")
    @CsvSource({"artifact", "global", "no"})
    void aModeOrNoRuleAtAllLetsTheSameMirrorRegister(String scope) throws Exception {
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            registry.holdsVersion("fed-unit", "orders", ORDER_V1, "[]");
            if (!"no".equals(scope)) {
                registry.answers("artifact".equals(scope) ? ARTIFACT_RULE : GLOBAL_RULE, FULL_RULE);
            }
            local.register("orders", ORDER_V1, List.of());
            local.register("orders", ORDER_V2, List.of());

            SyncReport report = SelectiveRegistryFederation.mirrorSelected(
                    StoreFederationPeer.of(local), registry.peer("fed-unit"), List.of("orders"));

            assertThat(report.hasConflicts()).as("%s", report).isFalse();
            assertThat(registry.registrations())
                    .containsExactly("POST /groups/fed-unit/artifacts");
        }
    }

    @ParameterizedTest(name = "[{index}] versions answered with {0}")
    @CsvSource(delimiter = '|', nullValues = "EMPTY", value = {
        "EMPTY",
        "{}",
        "[]",
        "not json",
        "{\"count\":0}",
        "{\"count\":1}",
        "{\"count\":0,\"versions\":\"none\"}",
        "{\"versions\":[]}",
        "{\"count\":1,\"versions\":[]}",
        "{\"count\":-1,\"versions\":[]}",
        "{\"count\":-1,\"versions\":[{\"version\":\"1\",\"globalId\":1}]}"
    })
    void aSubjectWhoseVersionsCannotBeReadIsNotANewOne(String body) throws Exception {
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            registry.holdsVersion("fed-unit", "orders", ORDER_V1, "[]");
            registry.answers(ARTIFACT_RULE, FULL_RULE);
            registry.answers(VERSIONS, body == null ? "" : body);
            local.register("orders", INCOMPATIBLE_ORDER, List.of());
            ApicurioFederationPeer peer = registry.peer("fed-unit");

            SyncReport push = SelectiveRegistryFederation.mirrorSelected(
                    StoreFederationPeer.of(local), peer, List.of("orders"));

            assertThat(registry.registrations()).isEmpty();
            assertThat(push.subjects()).singleElement().satisfies(outcome -> assertThat(outcome.conflicts())
                    .singleElement().asString().contains("listing versions of artifact 'fed-unit/orders'"));
            assertThatThrownBy(() -> peer.history("orders"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("listing versions of artifact 'fed-unit/orders'");
        }
    }

    @ParameterizedTest(name = "[{index}] versions answered with {0}")
    @CsvSource(delimiter = '|', nullValues = "NOT FOUND", value = {
        "NOT FOUND",
        "{\"count\":0,\"versions\":[]}"
    })
    void aSubjectWithoutVersionsIsANewOne(String body) throws Exception {
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            if (body != null) {
                registry.answers(VERSIONS, body);
            }
            local.register("orders", ORDER_V1, List.of());
            ApicurioFederationPeer peer = registry.peer("fed-unit");

            assertThat(peer.history("orders")).isEmpty();
            SyncReport push = SelectiveRegistryFederation.mirrorSelected(
                    StoreFederationPeer.of(local), peer, List.of("orders"));

            assertThat(push.hasConflicts()).as("%s", push).isFalse();
            assertThat(registry.registrations()).containsExactly("POST /groups/fed-unit/artifacts");
        }
    }

    @ParameterizedTest(name = "[{index}] artifacts answered with {0}")
    @CsvSource(delimiter = '|', nullValues = "EMPTY", value = {
        "EMPTY",
        "{}",
        "[]",
        "not json",
        "{\"count\":0}",
        "{\"count\":1}",
        "{\"count\":0,\"artifacts\":\"none\"}",
        "{\"artifacts\":[]}",
        "{\"count\":1,\"artifacts\":[]}",
        "{\"count\":-1,\"artifacts\":[]}",
        "{\"count\":-1,\"artifacts\":[{\"artifactId\":\"orders\"}]}"
    })
    void aGroupWhoseArtifactsCannotBeListedIsNotAnEmptyOne(String body) throws Exception {
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            registry.holdsVersion("fed-unit", "orders", ORDER_V1, "[]");
            registry.answers(ARTIFACTS, body == null ? "" : body);
            ApicurioFederationPeer peer = registry.peer("fed-unit");

            assertThatThrownBy(() -> SelectiveRegistryFederation.mirror(
                    peer, StoreFederationPeer.of(local), Options.matching(subject -> true)))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("listing artifacts in group 'fed-unit'");
        }
    }

    @Test
    void aGroupWithoutArtifactsHasNoSubjects() throws Exception {
        try (StubApicurio registry = new StubApicurio()) {
            registry.answers(ARTIFACTS, "{\"count\":0,\"artifacts\":[]}");

            assertThat(registry.peer("fed-unit").subjects()).isEmpty();
        }
    }

    /**
     * Listings of two pages: the count of the first one, the second one, and the number of entries
     * that are read, or none if the read fails. The first page holds 100 entries. The count may go
     * down before the second one is read, but it may not get lost.
     */
    static Stream<Arguments> laterPages() {
        return Stream.of(ARTIFACTS, VERSIONS).flatMap(path -> Stream.of(
                Arguments.of(path, "101", "{'count':101,LIST:[ENTRY]}", 101),
                Arguments.of(path, "101", "{'count':100,LIST:[]}", 100),
                Arguments.of(path, "null", "{LIST:[ENTRY]}", 101),
                Arguments.of(path, "null", "{LIST:[]}", 100),
                Arguments.of(path, "100", "{}", 100),
                Arguments.of(path, "101", "", null),
                Arguments.of(path, "101", NOT_FOUND, null),
                Arguments.of(path, "null", NOT_FOUND, null),
                Arguments.of(path, "101", "{}", null),
                Arguments.of(path, "101", "{'count':101}", null),
                Arguments.of(path, "101", "{'count':101,LIST:[]}", null),
                Arguments.of(path, "101", "{'count':-1,LIST:[]}", null),
                Arguments.of(path, "101", "{LIST:[]}", null),
                Arguments.of(path, "101", "{LIST:[ENTRY]}", null),
                Arguments.of(path, "101", "{'count':null,LIST:[]}", null),
                Arguments.of(path, "101", "{'count':'101',LIST:[]}", null),
                Arguments.of(path, "101", "{'count':true,LIST:[]}", null),
                Arguments.of(path, "101", "{'count':3000000000,LIST:[]}", null)));
    }

    @ParameterizedTest(name = "{0}, count {1}, then {2}")
    @MethodSource("laterPages")
    void aLaterPageEndsAListingOnlyWhenNothingIsMissing(
            String path, String count, String second, Integer entries) throws Exception {
        boolean artifacts = path.equals(ARTIFACTS);
        String list = artifacts ? "'artifacts'" : "'versions'";
        String entry = artifacts ? "{'artifactId':'orders'}" : "{'version':'1','globalId':1}";
        String first = "{'count':" + count + ",LIST:[" + String.join(",", Collections.nCopies(100, "ENTRY")) + "]}";
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            registry.holdsVersion("fed-unit", "orders", ORDER_V1, "[]");
            registry.answers(path, json(first, list, entry));
            if (!second.equals(NOT_FOUND)) {
                registry.answers(path + "?offset=100", json(second, list, entry));
            }
            ApicurioFederationPeer peer = registry.peer("fed-unit");

            if (entries != null) {
                assertThat(artifacts ? peer.subjects() : peer.history("orders")).hasSize(entries);
                return;
            }
            assertThatThrownBy(() -> {
                if (artifacts) {
                    peer.subjects();
                } else {
                    peer.history("orders");
                }
            }).isInstanceOf(RegistryStoreException.class).hasMessageContaining(artifacts
                    ? "listing artifacts in group 'fed-unit'" : "listing versions of artifact 'fed-unit/orders'");
            if (!artifacts) {
                local.register("orders", INCOMPATIBLE_ORDER, List.of());
                assertThat(SelectiveRegistryFederation.mirrorSelected(
                        StoreFederationPeer.of(local), peer, List.of("orders")).hasConflicts()).isTrue();
                assertThat(registry.registrations()).isEmpty();
            }
        }
    }

    private static String json(String page, String list, String entry) {
        return page.replace("LIST", list).replace("ENTRY", entry).replace('\'', '"');
    }

    @ParameterizedTest(name = "peer group {0}, reference group {1}")
    @CsvSource({
        "fed-unit, '\"other\"', other",
        "fed-unit, null, default",
        "default, '\"other\"', other"
    })
    void aReferenceIntoAnotherGroupIsRefusedWithoutReadingEitherGroupsArtifact(
            String peerGroup, String referenceGroup, String otherGroup) throws Exception {
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            registry.holdsVersion(peerGroup, "orders", TAGGED_ORDER, tagReference(referenceGroup));
            registry.holdsVersion(peerGroup, "tag", TAG_PROTO, "[]");
            registry.holdsVersion(otherGroup, "tag", TAG_PROTO, "[]");
            ApicurioFederationPeer peer = registry.peer(peerGroup);

            SyncReport pull = SelectiveRegistryFederation.mirrorSelected(
                    peer, StoreFederationPeer.of(local), List.of("orders"));

            assertThat(pull.errors()).singleElement().asString()
                    .contains("in group '" + otherGroup + "'")
                    .contains("outside the federated group '" + peerGroup + "'");
            assertThat(local.subjects()).isEmpty();
            assertThat(registry.requests)
                    .isNotEmpty()
                    .noneMatch(request -> request.contains("/groups/" + otherGroup + "/"))
                    .noneMatch(request -> request.contains("/artifacts/tag"));

            // The same version in the destination: nothing can be appended after it.
            local.register("orders", ORDER_V1, List.of());
            SyncReport push = SelectiveRegistryFederation.mirrorSelected(
                    StoreFederationPeer.of(local), peer, List.of("orders"));

            assertThat(push.subjects()).singleElement().satisfies(outcome -> assertThat(outcome.conflicts())
                    .singleElement().asString().contains("in group '" + otherGroup + "'"));
            assertThat(registry.registrations()).isEmpty();
            assertThat(registry.requests)
                    .noneMatch(request -> request.contains("/groups/" + otherGroup + "/"));
        }
    }

    @ParameterizedTest(name = "peer group {0}, reference group {1}")
    @CsvSource({
        "fed-unit, '\"fed-unit\"'",
        "default, '\"default\"'",
        "default, '\"\"'",
        "default, null"
    })
    void aReferenceInTheSameGroupResolves(String peerGroup, String referenceGroup) throws Exception {
        try (StubApicurio registry = new StubApicurio();
             InMemorySchemaRegistryStore local = new InMemorySchemaRegistryStore()) {
            registry.holdsVersion(peerGroup, "orders", TAGGED_ORDER, tagReference(referenceGroup));
            registry.holdsVersion(peerGroup, "tag", TAG_PROTO, "[]");
            ApicurioFederationPeer peer = registry.peer(peerGroup);

            assertThat(peer.history("orders")).singleElement().satisfies(version ->
                    assertThat(version.references())
                            .containsExactly(new FederatedReference("tag.proto", "tag", "1")));
            SyncReport pull = SelectiveRegistryFederation.mirrorSelected(
                    peer, StoreFederationPeer.of(local), List.of("orders"));

            assertThat(pull.hasConflicts()).as("%s", pull).isFalse();
            assertThat(local.latest("tag")).hasValueSatisfying(
                    tag -> assertThat(tag.schemaText()).isEqualTo(TAG_PROTO));
            assertThat(local.latest("orders")).hasValueSatisfying(orders ->
                    assertThat(orders.references())
                            .containsExactly(new SchemaReference("tag.proto", "tag", 1)));
            assertThat(registry.requests)
                    .allMatch(request -> request.startsWith("GET /groups/" + peerGroup + "/"));
        }
    }

    private static String tagReference(String groupJson) {
        return "[{\"groupId\":" + groupJson
                + ",\"artifactId\":\"tag\",\"version\":\"1\",\"name\":\"tag.proto\"}]";
    }

    /**
     * An Apicurio v3 endpoint with fixed answers. It records every request, answers 404 for what it
     * does not hold, and accepts every registration, so an unwanted one is seen and not refused.
     */
    private static final class StubApicurio implements AutoCloseable {
        private static final String API = "/apis/registry/v3";

        private final Map<String, String> answers = new ConcurrentHashMap<>();
        private final List<String> requests = new CopyOnWriteArrayList<>();
        private final HttpServer server;

        StubApicurio() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                exchange.getRequestBody().readAllBytes();
                String path = exchange.getRequestURI().getPath();
                path = path.startsWith(API) ? path.substring(API.length()) : path;
                requests.add(exchange.getRequestMethod() + " " + path);
                String answer = "POST".equals(exchange.getRequestMethod())
                        ? "{\"version\":{\"version\":\"2\",\"globalId\":2}}"
                        : answers.get(path + laterPage(exchange.getRequestURI()));
                byte[] body = (answer == null ? "{\"status\":404}" : answer)
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(
                        answer == null ? 404 : 200, body.length == 0 ? -1 : body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            server.start();
        }

        /** {@code ?offset=N} for a page after the first one, else empty. */
        private static String laterPage(URI uri) {
            String query = uri.getQuery() == null ? "" : uri.getQuery();
            return Stream.of(query.split("&"))
                    .filter(part -> part.startsWith("offset=") && !part.equals("offset=0"))
                    .map("?"::concat).findFirst().orElse("");
        }

        /** Answers a path, or a later page of it when {@code path} ends with {@code ?offset=N}. */
        void answers(String path, String body) {
            answers.put(path, body);
        }

        /** Holds version 1 of an artifact with this text and this JSON list of references. */
        void holdsVersion(String group, String artifact, String text, String references) {
            String versions = "/groups/" + group + "/artifacts/" + artifact + "/versions";
            answers(versions, "{\"count\":1,\"versions\":[{\"version\":\"1\",\"globalId\":1,"
                    + "\"artifactType\":\"PROTOBUF\"}]}");
            answers(versions + "/branch=latest", "{\"version\":\"1\",\"globalId\":1}");
            answers(versions + "/1/content", text);
            answers(versions + "/1/references", references);
        }

        List<String> registrations() {
            return requests.stream().filter(request -> !request.startsWith("GET ")).toList();
        }

        ApicurioFederationPeer peer(String group) {
            return ApicurioFederationPeer.builder()
                    .registryUrl("http://127.0.0.1:" + server.getAddress().getPort())
                    .groupId(group)
                    .outboundPolicy(OutboundAllowedCidrs.policy("127.0.0.0/8,::1/128", "test"))
                    .build();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
