package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.registry.RegistryStoreException;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link ApicurioFederationPeer}: shared outbound policy enforcement and URI
 * credential hygiene.
 */
class ApicurioFederationPeerTest {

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
}
