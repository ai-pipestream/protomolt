package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A compatibility write that loses a race, for example because its scope was deleted at the same
 * moment, is a conflict the client retries and not a datastore failure.
 */
class ConfigWriteConflictTest {

    private static final String LOST_RACE = "Registry scope 'team-a' no longer exists";

    @ParameterizedTest
    @ValueSource(strings = {
        "/config",
        "/config/orders",
        "/protomolt/scopes/team-a/config",
        "/protomolt/scopes/team-a/config/orders"
    })
    void aConfigWriteThatLosesARaceIsAConflict(String path) throws Exception {
        try (SchemaRegistryServer server = new SchemaRegistryServer(
                SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                racingStore());
                HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> answer = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.start() + path))
                            .header("Content-Type", "application/json")
                            .PUT(HttpRequest.BodyPublishers.ofString("{\"compatibility\":\"FULL\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());

            assertThat(answer.statusCode()).isEqualTo(409);
            assertThat(new ObjectMapper().readTree(answer.body()).path("error_code").asInt())
                    .isEqualTo(40902);
            assertThat(answer.body()).contains(LOST_RACE);
        }
    }

    /** An empty scoped store whose compatibility writes always lose to another writer. */
    private static ScopedSchemaRegistryStore racingStore() {
        EmptyStore empty = new EmptyStore();
        return (ScopedSchemaRegistryStore) Proxy.newProxyInstance(
                ConfigWriteConflictTest.class.getClassLoader(),
                new Class<?>[] {ScopedSchemaRegistryStore.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "setCompatibilityMode", "setGlobalCompatibilityMode" ->
                            throw new ConcurrentRegistrationConflictException(LOST_RACE, null);
                    case "scopeExists" -> true;
                    case "forExistingScope" -> proxy;
                    default -> {
                        try {
                            yield method.invoke(empty, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }
                });
    }
}
