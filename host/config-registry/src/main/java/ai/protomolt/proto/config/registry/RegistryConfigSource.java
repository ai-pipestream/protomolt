package ai.protomolt.proto.config.registry;

import ai.protomolt.proto.config.ConfigSource;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Optional;

/**
 * The registry plug: config documents read from the git-backed registry
 * over its native HTTP surface. The registry is the writer's entry point — it
 * gates every put (and every get) against the registered type's declared
 * rules — and this source just reads: the served payload is the typed
 * message's bytes, the version is the git commit that last touched the
 * document, and a missing document is emptiness, never an error. GitOps
 * with typed protobuf instead of YAML.
 */
public final class RegistryConfigSource implements ConfigSource {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final URI base;
    private final String apiToken;
    private final OutboundHttpClient http;
    private volatile boolean closed;

    /**
     * Direct callers get no special-use address allowance. Pass an explicit policy
     * to admit a private registry. The hosts build that policy from
     * {@code PROTOMOLT_GRPC_ALLOWED_CIDRS}.
     *
     * @param baseUrl the registry's native route prefix, e.g.
     *        {@code http://registry:8081/protomolt}
     * @param apiToken the registry's shared secret, or null when the
     *        registry runs open
     */
    public RegistryConfigSource(String baseUrl, String apiToken) {
        this(baseUrl, apiToken, OutboundAllowedCidrs.policy(null,
                "the RegistryConfigSource policy argument (hosts use "
                        + OutboundAllowedCidrs.ENVIRONMENT_VARIABLE + ")"));
    }

    /** Uses the host policy for each pull, including DNS resolution and proxy selection. */
    public RegistryConfigSource(String baseUrl, String apiToken, OutboundChannelPolicy policy) {
        if (baseUrl == null || baseUrl.isBlank()) {
            throw new IllegalArgumentException("baseUrl must not be blank");
        }
        this.base = URI.create(baseUrl.endsWith("/")
                ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl);
        this.apiToken = apiToken;
        this.http = new OutboundHttpClient(policy);
    }

    @Override
    public Optional<Fetched> fetch(String subject) throws Exception {
        if (closed) {
            throw new IllegalStateException("registry config source is closed");
        }
        URI uri = URI.create(base + "/configs/" + URLEncoder.encode(subject, StandardCharsets.UTF_8));
        // A redirect must not change the authority supplying trust or access policy documents.
        var request = OutboundHttpClient.Request.builder("GET", uri)
                .followRedirects(false)
                .connectTimeout(Duration.ofSeconds(10))
                .defaultTimeout(Duration.ofSeconds(30));
        if (apiToken != null) {
            request.header("api_token", apiToken);
        }
        OutboundHttpClient.Response response = http.execute(request.build());
        if (response.statusCode() == 404) {
            return Optional.empty();
        }
        if (response.statusCode() != 200) {
            throw new IllegalStateException("the registry answered " + response.statusCode()
                    + " for config '" + subject + "'");
        }
        JsonNode body = JSON.readTree(response.body());
        return Optional.of(new Fetched(
                body.path("version").asText(),
                Base64.getDecoder().decode(body.path("payloadBase64").asText())));
    }

    @Override
    public void close() {
        closed = true;
    }
}
