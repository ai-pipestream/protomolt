package ai.protomolt.proto.grpc.workspace;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import io.grpc.protobuf.services.ChannelzService;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ServiceWorkspaceActionsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @TempDir
    Path directory;

    private String serverName;
    private Server server;
    private FileSystemServiceProfileRepository repository;
    private ActionCatalog catalog;
    private String requiredToken;

    @BeforeEach
    void start() throws Exception {
        serverName = "service-workspace-" + UUID.randomUUID();
        HealthStatusManager health = new HealthStatusManager();
        ServerInterceptor auth = new ServerInterceptor() {
            @Override public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers,
                    ServerCallHandler<ReqT, RespT> next) {
                if (requiredToken != null && !requiredToken.equals(headers.get(
                        Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)))) {
                    call.close(Status.UNAUTHENTICATED, new Metadata());
                    return new ServerCall.Listener<>() {};
                }
                return next.startCall(call, headers);
            }
        };
        server = InProcessServerBuilder.forName(serverName)
                .addService(ServerInterceptors.intercept(health.getHealthService(), auth))
                .addService(ServerInterceptors.intercept(ProtoReflectionServiceV1.newInstance(), auth))
                .build()
                .start();
        repository = new FileSystemServiceProfileRepository(directory);
        catalog = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository,
                (target, tls) -> InProcessChannelBuilder.forName(serverName).build());
    }

    @AfterEach
    void stop() {
        if (server != null) {
            server.shutdownNow();
        }
    }

    @Test
    void registerInspectRefreshAndRestartWithoutReturningDescriptorBytes() throws Exception {
        ObjectNode registered = catalog.execute("service-register", registerInput(false));

        assertThat(registered.path("ok").asBoolean()).isTrue();
        assertThat(registered.toString()).doesNotContain("descriptorSetBase64");
        assertThat(registered.path("profile").path("name").asText()).isEqualTo("health-local");
        String fingerprint = registered.path("profile").path("schemaSource")
                .path("descriptorFingerprint").asText();
        assertThat(fingerprint).matches("[0-9a-f]{64}");
        JsonNode serviceClosures = registered.path("profile").path("schemaSource")
                .path("serviceClosureFingerprints");
        assertThat(serviceClosures.path("grpc.health.v1.Health").asText())
                .matches("[0-9a-f]{64}");
        assertThat(serviceClosures.has("grpc.reflection.v1.ServerReflection")).isFalse();
        assertThat(registered.path("services").findValuesAsText("name"))
                .contains("grpc.health.v1.Health", "Check");

        ObjectNode listed = catalog.execute("service-list", MAPPER.createObjectNode());
        assertThat(listed.path("services").get(0).path("name").asText())
                .isEqualTo("health-local");
        assertThat(listed.toString()).doesNotContain("descriptorSet");

        ObjectNode inspected = catalog.execute("service-inspect",
                MAPPER.createObjectNode().put("name", "health-local"));
        JsonNode check = inspected.path("services").get(0).path("methods").get(0);
        assertThat(check.path("fullName").asText()).isEqualTo("grpc.health.v1.Health/Check");
        assertThat(check.path("inputType").asText()).isEqualTo("grpc.health.v1.HealthCheckRequest");
        assertThat(check.path("inputFields").findValuesAsText("jsonName"))
                .contains("service");
        assertThat(inspected.toString()).doesNotContain("descriptorSetBase64");

        ObjectNode refreshed = catalog.execute("service-refresh",
                MAPPER.createObjectNode().put("name", "health-local"));
        assertThat(refreshed.path("ok").asBoolean()).isTrue();
        assertThat(refreshed.path("changed").asBoolean()).isFalse();

        var reopened = new FileSystemServiceProfileRepository(directory);
        assertThat(reopened.find("health-local")).isPresent().get()
                .extracting(profile -> profile.getSchemaSource().getDescriptorFingerprint())
                .isEqualTo(fingerprint);
        assertThat(reopened.findDescriptorArtifact(fingerprint)).isPresent();
    }

    @Test
    void explicitRefreshDiscoversChangedEndpointAndRetainsPreviousArtifact() throws Exception {
        ObjectNode registered = catalog.execute("service-register", registerInput(false));
        String before = registered.path("profile").path("schemaSource")
                .path("descriptorFingerprint").asText();
        server.shutdownNow();
        assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        server = InProcessServerBuilder.forName(serverName)
                .addService(new HealthStatusManager().getHealthService())
                .addService(ChannelzService.newInstance(10))
                .addService(ProtoReflectionServiceV1.newInstance()).build().start();

        ObjectNode name = MAPPER.createObjectNode().put("name", "health-local");
        ObjectNode stored = catalog.execute("service-inspect", name);
        assertThat(stored.path("profile").path("schemaSource")
                .path("descriptorFingerprint").asText()).isEqualTo(before);
        assertThat(stored.path("services").findValuesAsText("name"))
                .doesNotContain("grpc.channelz.v1.Channelz");

        ObjectNode refreshed = catalog.execute("service-refresh", name);
        assertThat(refreshed.path("ok").asBoolean()).isTrue();
        assertThat(refreshed.path("changed").asBoolean()).isTrue();
        String after = repository.find("health-local").orElseThrow()
                .getSchemaSource().getDescriptorFingerprint();
        assertThat(after).isNotEqualTo(before);
        assertThat(repository.findDescriptorArtifact(before)).isPresent();
        assertThat(repository.findDescriptorArtifact(after)).isPresent();
        assertThat(catalog.execute("service-inspect", name).path("services").findValuesAsText("name"))
                .contains("grpc.channelz.v1.Channelz");

        ObjectNode invoke = name.deepCopy().put("method", "grpc.channelz.v1.Channelz/GetTopChannels");
        invoke.putObject("request");
        assertThat(catalog.execute("service-invoke", invoke).path("ok").asBoolean()).isTrue();
        assertThat(new FileSystemServiceProfileRepository(directory).find("health-local")
                .orElseThrow().getSchemaSource().getDescriptorFingerprint()).isEqualTo(after);
    }

    @Test
    void registryBackedInvokeKeepsDescriptorBytesInsideProtoMolt() throws Exception {
        InMemorySchemaRegistryStore registry = new InMemorySchemaRegistryStore();
        ActionCatalog registryCatalog = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository, registry,
                (target, tls) -> channel());
        ObjectNode registered = registryCatalog.execute("service-register", registerInput(false));
        String fingerprint = registered.path("profile").path("schemaSource")
                .path("descriptorFingerprint").asText();

        ObjectNode invocation = MAPPER.createObjectNode();
        invocation.put("name", "health-local");
        invocation.put("method", "grpc.health.v1.Health/Check");
        invocation.putObject("request").put("service", "");
        ObjectNode result = registryCatalog.execute("service-invoke", invocation);

        assertThat(result.path("ok").asBoolean()).isTrue();
        assertThat(result.path("status").asText()).isEqualTo("OK");
        assertThat(result.path("serviceProfile").asText()).isEqualTo("health-local");
        assertThat(result.path("endpoint").asText()).isEqualTo("local");
        assertThat(result.path("descriptorFingerprint").asText()).isEqualTo(fingerprint);
        assertThat(result.toString()).doesNotContain("descriptorSetBase64");
        assertThat(repository.findDescriptorArtifact(fingerprint)).isEmpty();
        assertThat(registry.descriptorSet(fingerprint)).isPresent();
    }

    @Test
    void invokingAnExistingProfileMigratesItsLegacyArtifactIntoTheRegistry() throws Exception {
        ObjectNode registered = catalog.execute("service-register", registerInput(false));
        String fingerprint = registered.path("profile").path("schemaSource")
                .path("descriptorFingerprint").asText();
        InMemorySchemaRegistryStore registry = new InMemorySchemaRegistryStore();
        ActionCatalog migrated = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository, registry,
                (target, tls) -> channel());

        ObjectNode invocation = MAPPER.createObjectNode();
        invocation.put("name", "health-local");
        invocation.put("method", "grpc.health.v1.Health/Check");
        invocation.putObject("request");
        assertThat(migrated.execute("service-invoke", invocation).path("ok").asBoolean()).isTrue();
        assertThat(registry.descriptorSet(fingerprint)).isPresent();
    }

    @Test
    void approvalPolicyStopsInvocationBeforeOpeningAChannel() throws Exception {
        InMemorySchemaRegistryStore registry = new InMemorySchemaRegistryStore();
        ActionCatalog registryCatalog = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository, registry,
                (target, tls) -> channel());
        ObjectNode registration = registerInput(false);
        ObjectNode policy = ((ObjectNode) registration.path("profile"))
                .putArray("methodPolicies").addObject();
        policy.put("method", "grpc.health.v1.Health/Check");
        policy.putArray("operation").add("OPERATION_READ_ONLY")
                .add("OPERATION_APPROVAL_REQUIRED");
        policy.put("approvalRequired", true);
        registryCatalog.execute("service-register", registration);

        ActionCatalog guarded = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository, registry,
                (target, tls) -> {
                    throw new AssertionError("approval-required method must not open a channel");
                });
        ReflectedServiceActions.registerStored(guarded, repository, registry,
                (target, tls) -> {
                    throw new AssertionError("approval-required method must not open a channel");
                });
        ObjectNode invocation = MAPPER.createObjectNode();
        invocation.put("name", "health-local");
        invocation.put("method", "grpc.health.v1.Health/Check");
        invocation.putObject("request");

        assertThatThrownBy(() -> guarded.execute("service-invoke", invocation))
                .isInstanceOf(ActionException.class)
                .extracting(error -> ((ActionException) error).code())
                .isEqualTo("approval-required");
        assertThatThrownBy(() -> guarded.execute("health-local-check", MAPPER.createObjectNode()))
                .isInstanceOf(ActionException.class)
                .extracting(error -> ((ActionException) error).code())
                .isEqualTo("approval-required");
    }

    @Test
    void refusesToUseOpaqueCredentialReferencesWithoutAResolver() throws Exception {
        assertThatThrownBy(() -> catalog.execute("service-register", registerInput(true)))
                .isInstanceOf(ActionException.class)
                .extracting(error -> ((ActionException) error).code())
                .isEqualTo("credential-unavailable");
        assertThat(repository.list()).isEmpty();
    }

    @Test
    void approvedCredentialIsUsedForReflectionInvokeAndReflectedVerb() throws Exception {
        requiredToken = "Bearer test-token";
        var binding = new EnvProfileCredentialResolver.Binding("health-local", "local",
                "localhost", 50051, Transport.TRANSPORT_PLAINTEXT, "env:TEST_TOKEN");
        var resolver = new EnvProfileCredentialResolver(Set.of(binding), ref -> "test-token");
        ActionCatalog authenticated = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository, null,
                (target, tls) -> channel(), resolver);
        ObjectNode registration = registerInput(false);
        ((ObjectNode) registration.path("profile").path("endpoints").get(0))
                .put("credentialRef", "env:TEST_TOKEN");
        ObjectNode registered = authenticated.execute("service-register", registration);
        assertThat(registered.path("ok").asBoolean()).isTrue();
        assertThat(registered.toString()).doesNotContain("test-token");
        ObjectNode invocation = MAPPER.createObjectNode();
        invocation.put("name", "health-local");
        invocation.put("method", "grpc.health.v1.Health/Check");
        invocation.putObject("request");
        assertThat(authenticated.execute("service-invoke", invocation).path("ok").asBoolean())
                .isTrue();
        invocation.putObject("metadata").put("authorization", "Bearer caller-override");
        assertThatThrownBy(() -> authenticated.execute("service-invoke", invocation))
                .isInstanceOfSatisfying(ActionException.class,
                        e -> assertThat(e.code()).isEqualTo("invalid-input"));
        assertThat(authenticated.execute("health-local-check", MAPPER.createObjectNode())
                .path("status").asText()).isEqualTo("SERVING");
        assertThat(authenticated.execute("service-refresh",
                MAPPER.createObjectNode().put("name", "health-local"))
                .path("ok").asBoolean()).isTrue();
    }

    @Test
    void credentialBindingRejectsRetargetBeforeOpeningChannel() throws Exception {
        var binding = new EnvProfileCredentialResolver.Binding("health-local", "local",
                "localhost", 50051, Transport.TRANSPORT_PLAINTEXT, "env:TEST_TOKEN");
        var resolver = new EnvProfileCredentialResolver(Set.of(binding), ref -> "test-token");
        ActionCatalog guarded = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository, null,
                (target, tls) -> { throw new AssertionError("unapproved target must not open"); },
                resolver);
        ObjectNode registration = registerInput(false);
        ObjectNode endpoint = (ObjectNode) registration.path("profile").path("endpoints").get(0);
        endpoint.put("credentialRef", "env:TEST_TOKEN");
        endpoint.put("host", "other.example");
        assertThatThrownBy(() -> guarded.execute("service-register", registration))
                .isInstanceOfSatisfying(ActionException.class,
                        e -> assertThat(e.code()).isEqualTo("credential-unavailable"));
        assertThat(repository.list()).isEmpty();
    }

    @Test
    void validatesCallerProfileBeforeOpeningANetworkConnection() throws Exception {
        ActionCatalog guarded = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository,
                (target, tls) -> {
                    throw new AssertionError("channel must not be opened for an invalid profile");
                });
        ObjectNode input = registerInput(false);
        ((ObjectNode) input.path("profile").path("endpoints").get(0)).remove("transport");

        assertThatThrownBy(() -> guarded.execute("service-register", input))
                .isInstanceOf(ActionException.class)
                .extracting(error -> ((ActionException) error).code())
                .isEqualTo("invalid-input");
        assertThat(repository.list()).isEmpty();
    }

    @Test
    void rejectsReflectionDeadlinesAboveTheServerLimit() throws Exception {
        ObjectNode input = registerInput(false).put("deadlineMs", 60_001);

        assertThatThrownBy(() -> catalog.execute("service-register", input))
                .isInstanceOf(ActionException.class)
                .extracting(error -> ((ActionException) error).code())
                .isEqualTo("invalid-input");
        assertThat(repository.list()).isEmpty();
    }

    @Test
    void unconfiguredWorkspaceKeepsDiscoverableActionsButReturnsUnavailable() {
        ActionCatalog unconfigured = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), null,
                (target, tls) -> channel());

        assertThat(unconfigured.names()).contains("service-register", "service-list",
                "service-inspect", "service-refresh", "service-invoke");
        assertThatThrownBy(() -> unconfigured.execute("service-list", MAPPER.createObjectNode()))
                .isInstanceOf(ActionException.class)
                .extracting(error -> ((ActionException) error).code())
                .isEqualTo("unavailable");
    }

    /**
     * A service that arrived by reflection becomes verbs, and they work.
     *
     * <p>Nothing about the health service is known at build time: its descriptors were read
     * off the wire. Each method is registered as a verb whose contract is the method's own
     * request and response, so the tool schema a caller reads is derived from a message that
     * did not exist in this process a moment ago, and calling the verb calls the service.
     */
    @Test
    void aReflectedServiceBecomesWorkingVerbs() throws Exception {
        // Registering is all it takes: the workspace binds the reflected verbs itself.
        catalog.execute("service-register", registerInput(false));

        assertThat(catalog.names()).contains("health-local-check");

        // The published schema is derived from the reflected request message.
        JsonNode tool = null;
        for (JsonNode entry : catalog.list()) {
            if ("health-local-check".equals(entry.path("name").asText())) {
                tool = entry;
            }
        }
        assertThat(tool).isNotNull();
        assertThat(tool.path("inputSchema").path("properties").has("service")).isTrue();

        // And the verb reaches the service.
        ObjectNode answered = catalog.execute("health-local-check", MAPPER.createObjectNode());
        assertThat(answered.path("status").asText()).isEqualTo("SERVING");
    }

    /**
     * A host that restarts rebuilds its catalog from storage, so the stored profiles'
     * verbs come back without anyone re-registering; a profile whose descriptors are
     * gone is reported by name instead of failing the rest.
     */
    @Test
    void storedProfilesReplayIntoAFreshCatalog() throws Exception {
        catalog.execute("service-register", registerInput(false));

        ActionCatalog restarted = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()), repository,
                (target, tls) -> channel());
        Map<String, String> skipped = ReflectedServiceActions.registerStored(restarted,
                repository, null, (target, tls) -> channel());

        assertThat(skipped).isEmpty();
        assertThat(restarted.names()).contains("health-local-check");
        assertThat(restarted.execute("health-local-check", MAPPER.createObjectNode())
                .path("status").asText()).isEqualTo("SERVING");

        // A profile pointing at a descriptor artifact that no longer exists is skipped
        // by name; the healthy profile's verbs still registered.
        var broken = repository.find("health-local").orElseThrow().toBuilder();
        broken.setName("broken");
        broken.getSchemaSourceBuilder().setDescriptorFingerprint("0".repeat(64));
        repository.save(broken.build());
        ActionCatalog partial = ActionCatalog.defaults(ActionContext.create());
        Map<String, String> report = ReflectedServiceActions.registerStored(partial,
                repository, null, (target, tls) -> channel());
        assertThat(report).containsOnlyKeys("broken");
        assertThat(partial.names()).contains("health-local-check");
    }

    private ObjectNode registerInput(boolean credentialReference) throws Exception {
        ObjectNode input = MAPPER.createObjectNode();
        ObjectNode profile = input.putObject("profile");
        profile.put("name", "health-local");
        profile.put("description", "Test health service");
        ObjectNode endpoint = profile.putArray("endpoints").addObject();
        endpoint.put("name", "local");
        endpoint.put("host", "localhost");
        endpoint.put("port", 50051);
        endpoint.put("transport", "TRANSPORT_PLAINTEXT");
        if (credentialReference) {
            endpoint.put("credentialRef", "env:HEALTH_TOKEN");
        }
        input.put("endpoint", "local");
        input.put("deadlineMs", 5_000);
        return input;
    }

    private ManagedChannel channel() {
        return InProcessChannelBuilder.forName(serverName).build();
    }
}
