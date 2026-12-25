package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import ai.protomolt.proto.registry.StoreFederationPeer;
import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.models.CreateGroup;
import io.apicurio.registry.rest.client.models.CreateRule;
import io.apicurio.registry.rest.client.models.RuleType;
import io.apicurio.registry.rest.client.models.VersionState;
import io.apicurio.registry.rest.client.models.WrappedVersionState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a real Apicurio 3 answers for a rule on the group and for a disabled version. */
@Tag("integration")
@Testcontainers
class ApicurioFederationPeerIntegrationTest {

    @Container
    static final ApicurioRegistryContainer APICURIO = new ApicurioRegistryContainer();

    private static final String ORDER_V1 = "syntax = \"proto3\"; message Order { string id = 1; }";
    private static final String ORDER_V2 = "syntax = \"proto3\"; message Order { int32 id = 1; }";

    private final String group = "peer-" + UUID.randomUUID();
    private RegistryClient client;
    private ApicurioFederationPeer peer;
    private InMemorySchemaRegistryStore local;

    @BeforeEach
    void aGroupWithOneVersion() {
        String url = ApicurioDescriptorLoaderIntegrationTest.configuredRegistryUrl(APICURIO.getUrl());
        client = PolicyKiotaRequestAdapter.createClient(url, new OutboundHttpClient(StubApicurio.LOOPBACK));
        peer = ApicurioFederationPeer.builder()
                .registryUrl(url).groupId(group).outboundPolicy(StubApicurio.LOOPBACK).build();
        local = new InMemorySchemaRegistryStore();
        CreateGroup create = new CreateGroup();
        create.setGroupId(group);
        client.groups().post(create);
        peer.registerTextVersion("orders", ORDER_V1, List.of());
    }

    @AfterEach
    void close() throws Exception {
        local.close();
    }

    @Test
    void aRuleOnTheGroupStopsAnIncompatibleVersion() {
        CreateRule rule = new CreateRule();
        rule.setRuleType(RuleType.COMPATIBILITY);
        rule.setConfig("FULL");
        client.groups().byGroupId(group).rules().post(rule);
        assertThat(peer.compatibilityMode("orders")).contains("FULL");
        local.register("orders", ORDER_V1, List.of());
        local.register("orders", ORDER_V2, List.of());

        SyncReport push = SelectiveRegistryFederation.mirror(StoreFederationPeer.of(local), peer,
                Options.forSubjects(List.of("orders")).withFallbackCompatibilityMode("NONE"));

        assertThat(push.subjects()).singleElement().satisfies(outcome ->
                assertThat(outcome.conflicts()).singleElement().asString()
                        .contains("v2: incompatible with target 'orders'"));
        assertThat(peer.history("orders")).hasSize(1);
    }

    @Test
    void aDisabledVersionIsNamedAsTheReason() {
        peer.registerTextVersion("orders", ORDER_V2, List.of());
        WrappedVersionState disabled = new WrappedVersionState();
        disabled.setState(VersionState.DISABLED);
        client.groups().byGroupId(group).artifacts().byArtifactId("orders")
                .versions().byVersionExpression("2").state().put(disabled);

        assertThatThrownBy(() -> peer.history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("version 2 of artifact '" + group + "/orders' is disabled");
    }
}
