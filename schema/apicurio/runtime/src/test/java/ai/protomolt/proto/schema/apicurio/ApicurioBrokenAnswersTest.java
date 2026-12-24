package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.descriptors.DescriptorLoader.DescriptorLoadException;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import ai.protomolt.proto.registry.StoreFederationPeer;
import ai.protomolt.proto.sources.ProtoSourceSet;
import ai.protomolt.proto.sources.publish.PublishOptions;
import ai.protomolt.proto.sources.publish.SchemaPublishException;
import com.microsoft.kiota.ApiException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Answers that a broken Apicurio, or a proxy in front of it, can give for a version, its references
 * or a rule. None of them may read as "there is none", because a mirror would then write over
 * something it never compared.
 */
class ApicurioBrokenAnswersTest {

    private static final String ARTIFACT = "/groups/fed-unit/artifacts/orders";
    private static final String VERSIONS = ARTIFACT + "/versions";
    private static final String LATEST = VERSIONS + "/branch=latest";
    private static final String CONTENT = VERSIONS + "/1/content";
    private static final String REFERENCES = VERSIONS + "/1/references";
    private static final String ARTIFACT_RULE = ARTIFACT + "/rules/COMPATIBILITY";
    private static final String GROUP_RULE = "/groups/fed-unit/rules/COMPATIBILITY";
    private static final String GLOBAL_RULE = "/admin/rules/COMPATIBILITY";
    private static final String FULL_RULE = "{\"ruleType\":\"COMPATIBILITY\",\"config\":\"FULL\"}";
    private static final String ONE_VERSION = "{\"count\":1,\"versions\":[{\"version\":\"1\",\"globalId\":1}]}";
    private static final String ORDER_V1 = "syntax = \"proto3\"; message Order { string id = 1; }";
    private static final String ORDER_V2 =
            "syntax = \"proto3\"; message Order { string id = 1; string note = 2; }";

    private StubApicurio registry;
    private InMemorySchemaRegistryStore local;

    @BeforeEach
    void anArtifactWithOneVersion() throws Exception {
        registry = new StubApicurio();
        registry.holdsVersion("fed-unit", "orders", ORDER_V1, "[]");
        local = new InMemorySchemaRegistryStore();
    }

    @AfterEach
    void close() throws Exception {
        local.close();
        registry.close();
    }

    @ParameterizedTest(name = "GET {0}")
    @ValueSource(strings = {VERSIONS, CONTENT, REFERENCES, ARTIFACT_RULE, GROUP_RULE, GLOBAL_RULE, LATEST})
    void anErrorThatSaysNotFoundOnlyInItsBodyIsAnError(String path) throws Exception {
        registry.answers(path, 500, "{\"status\":404,\"name\":\"ArtifactNotFoundException\"}");

        assertThatNothingIsRegistered();
    }

    @Test
    void thePublisherDoesNotReadSuchAnErrorAsANewArtifact() {
        registry.answers(LATEST, 500, "{\"status\":404,\"name\":\"ArtifactNotFoundException\"}");

        assertThatNothingIsPublished();
    }

    @ParameterizedTest(name = "{1} for GET {0}")
    @CsvSource({
        VERSIONS + ", 206", VERSIONS + ", 203", VERSIONS + ", 201", VERSIONS + ", 300",
        CONTENT + ", 206", REFERENCES + ", 206", ARTIFACT_RULE + ", 206", GROUP_RULE + ", 203",
        GLOBAL_RULE + ", 206", LATEST + ", 206"
    })
    void onlyStatus200IsAnAnswer(String path, int status) throws Exception {
        registry.answers(path, status, bodyOf(path));

        assertThat(assertThatNothingIsRegistered()).contains("HTTP " + status);
    }

    @ParameterizedTest(name = "GET {0}")
    @ValueSource(strings = {VERSIONS, CONTENT, REFERENCES, ARTIFACT_RULE, GROUP_RULE, GLOBAL_RULE, LATEST})
    void aRedirectToSomethingElseIsNotFollowed(String path) throws Exception {
        String other = path.equals(GLOBAL_RULE) ? "/groups/other/rules/COMPATIBILITY"
                : path.replace("/fed-unit/", "/other/");
        registry.answers(other, bodyOf(path));
        registry.redirects(path, StubApicurio.API + other);
        assertThat(assertThatNothingIsRegistered()).contains("redirected").contains(other);

        // Nothing at the other place: that says nothing about the place that was asked for.
        registry.answersNoMore(other);
        assertThat(assertThatNothingIsRegistered()).contains("redirected").contains(other);
    }

    /** A server that moves can write the same path with less percent encoding, and has any base path. */
    @ParameterizedTest(name = "base path {0}")
    @ValueSource(strings = {"/registry" + StubApicurio.API, StubApicurio.API, "/schemas", ""})
    void aRedirectToTheSameThingElsewhereIsFollowed(String base) throws Exception {
        try (StubApicurio moved = new StubApicurio()) {
            // The stub leaves out the usual base path itself.
            String held = base.endsWith(StubApicurio.API) ? "" : base;
            for (String path : List.of(
                    VERSIONS, CONTENT, REFERENCES, LATEST, LATEST + "/content", LATEST + "/references")) {
                String query = path.equals(VERSIONS) ? "?limit=100&offset=0&orderby=%67lobalId" : "";
                registry.redirects(path, moved.url() + base + path + query);
                moved.answers(held + path, bodyOf(path));
            }

            assertThat(registry.peer("fed-unit").history("orders")).singleElement()
                    .extracting(FederatedVersion::schemaText).isEqualTo(ORDER_V1);
            assertThat(moved.requests).hasSize(3);
            assertThat(registry.loader("fed-unit").loadDescriptor("orders").getMessageTypes()).hasSize(1);
            assertThat(publisher().publish(
                    ProtoSourceSet.builder().add("orders", ORDER_V1, "test").build(),
                    PublishOptions.dryRunDefaults()).outcomes()).singleElement()
                    .satisfies(outcome -> assertThat(outcome.action()).hasToString("UNCHANGED"));
        }
    }

    /** What a proxy may write in another way, and may add, without asking for something else. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
        "/versions?orderby=globalId&offset=0&limit=100",
        "/versions?limit=100&offset=0&orderby=globalId&redirected=true&from",
        "/versions?&limit=100&&offset=0&orderby=globalId&",
        "/versions?limit=%31%30%30&%6Fffset=0&orderby=globalId&limit=100",
        "/versions/?limit=100&offset=0&orderby=globalId",
        "/versions?limit=100&offset=0&orderby=globalId#top"
    })
    void aRedirectThatAsksForTheSameInAnotherWayIsFollowed(String target) throws Exception {
        try (StubApicurio moved = new StubApicurio()) {
            registry.redirects(VERSIONS, moved.url() + StubApicurio.API + ARTIFACT + target);
            moved.answers(ARTIFACT + target.substring(0, target.indexOf('?')), ONE_VERSION);

            assertThat(registry.peer("fed-unit").history("orders")).hasSize(1);
        }
    }

    /** In a query, unlike in a path, a plus is a blank. */
    @Test
    void aBlankInAQueryMayBecomeAPlus() throws Exception {
        try (StubApicurio moved = new StubApicurio()) {
            String search = "?artifactType=PROTOBUF&limit=100&offset=0&orderby=artifactId&groupId=";
            moved.answers("/search/artifacts", "{\"count\":1,\"artifacts\":[{\"artifactId\":\"orders\"}]}");

            registry.redirects("/search/artifacts", moved.url() + "/search/artifacts" + search + "my+group");
            assertThat(registry.peer("my group").subjects()).containsExactly("orders");
            assertThatThrownBy(() -> registry.peer("my+group").subjects()).hasMessageContaining("redirected");
            registry.redirects("/search/artifacts", moved.url() + "/search/artifacts" + search + "my%2Bgroup");
            assertThat(registry.peer("my+group").subjects()).containsExactly("orders");
            assertThatThrownBy(() -> registry.peer("my group").subjects()).hasMessageContaining("redirected");
        }
    }

    @Test
    void theBasePathMayBeWrittenInCapitals() {
        String capitals = "/APIS/REGISTRY/V3";
        registry.redirects(capitals + VERSIONS,
                StubApicurio.API + VERSIONS + "?limit=100&offset=0&orderby=globalId");
        registry.answers(capitals + CONTENT, ORDER_V1);
        registry.answers(capitals + REFERENCES, "[]");

        assertThat(ApicurioFederationPeer.builder().registryUrl(registry.url() + capitals).groupId("fed-unit")
                .outboundPolicy(StubApicurio.LOOPBACK).build().history("orders")).hasSize(1);
    }

    /**
     * The slash in the name of an artifact is not the one between two parts of a path. Apicurio
     * answers 404 for a path with two slashes, whatever it holds.
     */
    @ParameterizedTest(name = "{0} is redirected to {1}")
    @CsvSource({"a/b, a/b", "a+b, a%20b", "a b, a+b", "a%62, ab", "orders, orders/"})
    void aRedirectToAnotherNameIsNotFollowed(String artifact, String target) throws Exception {
        String versions = "/groups/fed-unit/artifacts/" + artifact + "/versions";
        try (StubApicurio moved = new StubApicurio()) {
            registry.redirects(versions, moved.url() + StubApicurio.API + "/groups/fed-unit/artifacts/" + target
                    + "/versions?limit=100&offset=0&orderby=globalId");

            assertThatThrownBy(() -> registry.peer("fed-unit").history(artifact))
                    .isInstanceOf(RegistryStoreException.class).hasMessageContaining("redirected to something else");
        }
    }

    @Test
    void aRedirectToALoginPageIsNotFollowed() throws Exception {
        try (StubApicurio login = new StubApicurio()) {
            registry.redirects(VERSIONS, login.url() + "/login");

            assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                    .isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("redirected to something else").hasMessageContaining("/login");
        }
    }

    /** Also not when the page or its order is lost, or is there twice. */
    @ParameterizedTest(name = "query {0}")
    @ValueSource(strings = {
        "?limit=100&offset=100&orderby=globalId",
        "?limit=100&offset=0&orderby=globalId&offset=100",
        "?limit=100&offset=100&orderby=globalId&offset=0",
        "?limit=100&orderby=globalId",
        "?limit=100&offset=0",
        "?limit=100&offset&orderby=globalId",
        ""
    })
    void aRedirectToAnotherPageIsNotFollowed(String query) throws Exception {
        try (StubApicurio moved = new StubApicurio()) {
            registry.redirects(VERSIONS, moved.url() + VERSIONS + query);
            moved.lists(VERSIONS, offset -> "{\"count\":0,\"versions\":[]}");

            assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                    .isInstanceOf(RegistryStoreException.class).hasMessageContaining("redirected");
        }
    }

    /** What Apicurio has a parameter for changes what it answers, here to a part of it or to nothing. */
    @ParameterizedTest(name = "{0} with {1}")
    @CsvSource({
        "/search/artifacts, name=orders", "/search/artifacts, artifactId=orders",
        "/search/artifacts, description=orders", "/search/artifacts, labels=a", "/search/artifacts, globalId=1",
        "/search/artifacts, contentId=1", "/search/artifacts, order=desc",
        VERSIONS + ", order=desc", VERSIONS + ", skipCount=true",
        REFERENCES + ", refType=INBOUND", CONTENT + ", references=DEREFERENCE"
    })
    void aRedirectThatAddsAParameterOfApicurioIsNotFollowed(String path, String added) throws Exception {
        try (StubApicurio moved = new StubApicurio()) {
            String asked = switch (path) {
                case VERSIONS -> "limit=100&offset=0&orderby=globalId&";
                case "/search/artifacts" ->
                        "artifactType=PROTOBUF&groupId=fed-unit&limit=100&offset=0&orderby=artifactId&";
                default -> "";
            };
            registry.answers("/search/artifacts", "{\"count\":1,\"artifacts\":[{\"artifactId\":\"orders\"}]}");
            registry.redirects(path, moved.url() + StubApicurio.API + path + "?" + asked + added);
            moved.answers(path, path.startsWith("/search") ? "{\"count\":0,\"artifacts\":[]}" : bodyOf(path));

            assertThatThrownBy(() -> {
                registry.peer("fed-unit").subjects();
                registry.peer("fed-unit").history("orders");
            }).isInstanceOf(RegistryStoreException.class)
                    .hasMessageContaining("redirected to something else").hasMessageContaining(path);
        }
    }

    /** Apicurio answers 404 for a path with two slashes in a row, wherever they are. */
    @ParameterizedTest(name = "base path {0}")
    @ValueSource(strings = {"/" + StubApicurio.API, StubApicurio.API + "/", "/proxy/" + StubApicurio.API, "/"})
    void aRedirectToAPathWithTwoSlashesInARowIsNotFollowed(String base) throws Exception {
        try (StubApicurio moved = new StubApicurio()) {
            registry.redirects(VERSIONS,
                    moved.url() + base + VERSIONS + "?limit=100&offset=0&orderby=globalId");
            registry.redirects(GROUP_RULE, moved.url() + base + GROUP_RULE);

            assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                    .isInstanceOf(RegistryStoreException.class).hasMessageContaining("redirected to something else");
            assertThatThrownBy(() -> registry.peer("fed-unit").compatibilityMode("orders"))
                    .isInstanceOf(RegistryStoreException.class).hasMessageContaining("redirected to something else");
        }
    }

    @ParameterizedTest(name = "[{index}] references answered with {0}")
    @CsvSource(delimiter = '|', nullValues = "EMPTY", value = {
        "EMPTY",
        "{}",
        "{\"references\":[]}",
        "null",
        "not json",
        "[null]",
        "[{}]",
        "[1]",
        "[{\"groupId\":\"fed-unit\",\"artifactId\":\"base\"}]",
        "[{\"groupId\":\"fed-unit\",\"name\":\"base.proto\"}]"
    })
    void aVersionWhoseReferencesCannotBeReadIsNotOneWithout(String body) {
        registry.answers(REFERENCES, body == null ? "" : body);

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("reading content of 'fed-unit/orders@1'");
        assertThatThePullFails();
        registry.answers(LATEST + "/content", ORDER_V1);
        registry.answers(LATEST + "/references", body == null ? "" : body);
        assertThatThrownBy(() -> registry.loader("fed-unit").loadDescriptor("orders"))
                .isInstanceOf(DescriptorLoadException.class).hasMessageContaining("fed-unit/orders");
    }

    @Test
    void aVersionWithoutTextIsNotAnEmptySchema() {
        registry.answers(CONTENT, "");

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("reading content of 'fed-unit/orders@1'")
                .hasMessageContaining("no text");
        assertThatThePullFails();
        registry.answers(LATEST + "/content", "");
        registry.answers(LATEST + "/references", "[]");
        assertThatThrownBy(() -> registry.loader("fed-unit").loadDescriptor("orders"))
                .isInstanceOf(DescriptorLoadException.class).hasMessageContaining("fed-unit/orders");
    }

    @Test
    void aBrokenAnswerAboutAReferenceIsNotAMissingReference() {
        registry.answers(LATEST + "/content", "syntax = \"proto3\"; import \"base.proto\";");
        registry.answers(LATEST + "/references", "[{\"name\":\"base.proto\",\"groupId\":\"fed-unit\","
                + "\"artifactId\":\"base\",\"version\":\"1\"}]");
        registry.answers("/groups/fed-unit/artifacts/base/versions/1/content", "");

        assertThatThrownBy(() -> registry.loader("fed-unit").loadDescriptor("orders"))
                .isInstanceOf(DescriptorLoadException.class)
                .hasMessageContaining("references of artifact fed-unit/orders");
    }

    @ParameterizedTest(name = "[{index}] latest version answered with {0}")
    @ValueSource(strings = {"", "{}", "{\"globalId\":7}"})
    void aLatestVersionThatCannotBeReadIsNotANewArtifact(String body) throws Exception {
        registry.answers(LATEST, body);

        assertThat(assertThatNothingIsRegistered()).contains("reading latest version");
        assertThatNothingIsPublished();
    }

    @ParameterizedTest(name = "GET {0}")
    @ValueSource(strings = {VERSIONS, CONTENT, REFERENCES, ARTIFACT_RULE, GROUP_RULE, GLOBAL_RULE, LATEST})
    void aBrokenAnswerForOneSubjectLeavesTheOthersAlone(String path) throws Exception {
        registry.holdsVersion("fed-unit", "after", ORDER_V1, "[]");
        // The rule of an artifact comes first, so the broken one does not concern this subject.
        registry.answers("/groups/fed-unit/artifacts/after/rules/COMPATIBILITY", FULL_RULE);
        registry.answers(path, 403, "{\"status\":403}");
        try (InMemorySchemaRegistryStore source = new InMemorySchemaRegistryStore()) {
            for (String subject : List.of("orders", "after")) {
                source.register(subject, ORDER_V1, List.of());
                source.register(subject, ORDER_V2, List.of());
            }

            SyncReport push = SelectiveRegistryFederation.mirrorSelected(
                    StoreFederationPeer.of(source), registry.peer("fed-unit"), List.of("orders", "after"));

            assertThat(push.hasConflicts()).as("the run has failed").isTrue();
            assertThat(push.subjects()).satisfiesExactlyInAnyOrder(
                    orders -> {
                        assertThat(orders.sourceSubject()).isEqualTo("orders");
                        assertThat(orders.conflicts()).singleElement().asString()
                                .contains("'orders'").contains("HTTP 403");
                    },
                    after -> assertThat(after.conflicts()).isEmpty());
            assertThat(registry.registrations()).hasSize(1);
        }
    }

    /** Read as "holds nothing yet", it would announce a new version of the same text. */
    @ParameterizedTest(name = "HTTP {0}, {1}")
    @CsvSource({"500, '{\"status\":500}'", "200, ''", "204, ''"})
    void aLatestTextThatCannotBeReadEndsADryRun(int status, String body) {
        registry.answers(LATEST + "/content", status, body);

        assertThatThrownBy(() -> publisher().publish(
                ProtoSourceSet.builder().add("orders", ORDER_V1, "test").build(), PublishOptions.dryRunDefaults()))
                .isInstanceOf(SchemaPublishException.class).hasMessageContaining("reading latest content");
    }

    @ParameterizedTest(name = "registration answered with {0}")
    @ValueSource(strings = {"{}", "{\"version\":{}}", "{\"version\":{\"globalId\":2}}"})
    void aRegistrationWithoutAVersionIsNotASuccess(String body) {
        registry.registersWith(body);

        assertThatThrownBy(() -> publisher().publish(
                ProtoSourceSet.builder().add("orders", ORDER_V2, "test").build(), PublishOptions.defaults()))
                .isInstanceOf(SchemaPublishException.class).hasMessageContaining("fed-unit/orders");
        assertThatThrownBy(() -> registry.peer("fed-unit").registerTextVersion("orders", ORDER_V2, List.of()))
                .isInstanceOf(RegistryStoreException.class).hasMessageContaining("fed-unit/orders");
    }

    /** Apicurio 3.4.1 refuses an empty text and stores this one. */
    @Test
    void aBlankTextIsWhatTheRegistryHolds() {
        registry.answers(CONTENT, " ");

        assertThat(registry.peer("fed-unit").history("orders")).singleElement()
                .extracting(FederatedVersion::schemaText).isEqualTo(" ");
    }

    @Test
    void aDisabledVersionIsNamedAsTheReason() {
        registry.answers(VERSIONS, "{\"count\":2,\"versions\":[{\"version\":\"1\",\"globalId\":1,\"state\":\"ENABLED\"},"
                + "{\"version\":\"2\",\"globalId\":2,\"state\":\"DISABLED\"}]}");
        ApicurioFederationPeer peer = registry.peer("fed-unit");

        assertThatThrownBy(() -> peer.history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("version 2 of artifact 'fed-unit/orders' is disabled")
                .hasRootCauseInstanceOf(ApiException.class);
        assertThatThePullFails();

        registry.answers(VERSIONS + "/2/content", 500, "{\"status\":500}");
        assertThatThrownBy(() -> peer.history("orders"))
                .as("another failure has another reason").message().doesNotContain("disabled");

        registry.answers(VERSIONS + "/2/content", ORDER_V2);
        registry.answers(VERSIONS + "/2/references", "[]");
        assertThat(peer.history("orders")).as("a registry that still gives the text").hasSize(2);
    }

    @Test
    void anEnabledVersionThatIsMissingIsNotCalledDisabled() {
        registry.answersNoMore(CONTENT);

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .message().contains("fed-unit/orders@1").doesNotContain("disabled");
    }

    private static String bodyOf(String path) {
        return switch (path) {
            case VERSIONS -> ONE_VERSION;
            case CONTENT, LATEST + "/content" -> ORDER_V1;
            case REFERENCES, LATEST + "/references" -> "[]";
            case LATEST -> "{\"version\":\"1\",\"globalId\":1}";
            default -> FULL_RULE;
        };
    }

    /** Mirrors a compatible new version to the registry, and returns what stopped the subject. */
    private String assertThatNothingIsRegistered() throws Exception {
        try (InMemorySchemaRegistryStore source = new InMemorySchemaRegistryStore()) {
            source.register("orders", ORDER_V1, List.of());
            source.register("orders", ORDER_V2, List.of());

            SyncReport push = SelectiveRegistryFederation.mirror(
                    StoreFederationPeer.of(source), registry.peer("fed-unit"),
                    Options.forSubjects(List.of("orders")).withFallbackCompatibilityMode("NONE"));

            assertThat(registry.registrations()).isEmpty();
            assertThat(push.hasConflicts()).isTrue();
            return push.subjects().getFirst().conflicts().getFirst();
        }
    }

    private ApicurioSchemaPublisher publisher() {
        return ApicurioSchemaPublisher.builder()
                .registryUrl(registry.url()).groupId("fed-unit").outboundPolicy(StubApicurio.LOOPBACK).build();
    }

    private void assertThatNothingIsPublished() {
        assertThatThrownBy(() -> publisher().publish(
                ProtoSourceSet.builder().add("orders", ORDER_V1, "test").build(), PublishOptions.defaults()))
                .isInstanceOf(SchemaPublishException.class);
        assertThat(registry.registrations()).isEmpty();
    }

    private void assertThatThePullFails() {
        SyncReport pull = SelectiveRegistryFederation.mirrorSelected(
                registry.peer("fed-unit"), StoreFederationPeer.of(local), List.of("orders"));
        assertThat(pull.errors()).singleElement().asString().contains("fed-unit/orders");
        assertThat(local.subjects()).isEmpty();
    }
}
