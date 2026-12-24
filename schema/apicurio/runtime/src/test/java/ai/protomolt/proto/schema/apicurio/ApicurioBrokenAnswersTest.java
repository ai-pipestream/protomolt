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
import static org.assertj.core.api.Assertions.catchThrowable;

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

        Throwable stopped = assertThatNothingIsRegistered();

        assertThat(stopped).hasMessageContaining("HTTP " + status);
    }

    @ParameterizedTest(name = "GET {0}")
    @ValueSource(strings = {VERSIONS, CONTENT, REFERENCES, ARTIFACT_RULE, GROUP_RULE, GLOBAL_RULE, LATEST})
    void aRedirectToSomethingElseIsNotFollowed(String path) throws Exception {
        String other = path.equals(GLOBAL_RULE) ? "/groups/other/rules/COMPATIBILITY"
                : path.replace("/fed-unit/", "/other/");
        registry.answers(other, bodyOf(path));
        registry.redirects(path, StubApicurio.API + other);
        assertThat(assertThatNothingIsRegistered()).hasMessageContaining("redirected").hasMessageContaining(other);

        // Nothing at the other place: that says nothing about the place that was asked for.
        registry.answersNoMore(other);
        assertThat(assertThatNothingIsRegistered()).hasMessageContaining("redirected").hasMessageContaining(other);
    }

    @Test
    void aRedirectToTheSameThingElsewhereIsFollowed() throws Exception {
        try (StubApicurio moved = new StubApicurio()) {
            moved.holdsVersion("fed-unit", "orders", ORDER_V1, "[]");
            for (String path : List.of(VERSIONS, CONTENT, REFERENCES)) {
                registry.redirects(path, moved.url() + "/registry" + StubApicurio.API + path
                        + (path.equals(VERSIONS) ? "?limit=100&offset=0" : ""));
            }

            assertThat(registry.peer("fed-unit").history("orders")).singleElement()
                    .extracting(FederatedVersion::schemaText).isEqualTo(ORDER_V1);
            assertThat(moved.requests).hasSize(3);
        }
    }

    @Test
    void aRedirectToAnotherPageIsNotFollowed() {
        registry.redirects(VERSIONS, StubApicurio.API + VERSIONS + "?offset=100&limit=100");
        registry.answers(VERSIONS + "?offset=100", "{\"count\":0,\"versions\":[]}");

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class).hasMessageContaining("redirected");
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

        assertThat(assertThatNothingIsRegistered()).hasMessageContaining("reading latest version");
        assertThatNothingIsPublished();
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
            case CONTENT -> ORDER_V1;
            case REFERENCES -> "[]";
            case LATEST -> "{\"version\":\"1\",\"globalId\":1}";
            default -> FULL_RULE;
        };
    }

    /** Mirrors a compatible new version to the registry, and returns what stopped the mirror. */
    private Throwable assertThatNothingIsRegistered() throws Exception {
        try (InMemorySchemaRegistryStore source = new InMemorySchemaRegistryStore()) {
            source.register("orders", ORDER_V1, List.of());
            source.register("orders", ORDER_V2, List.of());
            Throwable[] stopped = new Throwable[1];
            stopped[0] = catchThrowable(() -> {
                SyncReport push = SelectiveRegistryFederation.mirror(
                        StoreFederationPeer.of(source), registry.peer("fed-unit"),
                        Options.forSubjects(List.of("orders")).withFallbackCompatibilityMode("NONE"));
                assertThat(push.subjects()).singleElement().satisfies(outcome ->
                        assertThat(outcome.conflicts()).hasSize(1));
                throw new RegistryStoreException(push.subjects().getFirst().conflicts().getFirst());
            });
            assertThat(registry.registrations()).isEmpty();
            assertThat(stopped[0]).isInstanceOf(RegistryStoreException.class);
            return stopped[0];
        }
    }

    private void assertThatNothingIsPublished() {
        ApicurioSchemaPublisher publisher = ApicurioSchemaPublisher.builder()
                .registryUrl(registry.url()).groupId("fed-unit").outboundPolicy(StubApicurio.LOOPBACK).build();

        assertThatThrownBy(() -> publisher.publish(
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
