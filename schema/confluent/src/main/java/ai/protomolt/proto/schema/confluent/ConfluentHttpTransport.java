package ai.protomolt.proto.schema.confluent;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Shared policy-enforcing HTTP transport for {@link ConfluentSchemaPublisher},
 * {@link ConfluentSchemaRegistryLoader}, and {@link ConfluentDescriptorSource}.
 */
final class ConfluentHttpTransport {

    private final URI baseUrl;
    private final OutboundHttpClient httpClient;
    private final Duration connectTimeout;
    private final Duration requestTimeout;
    private final boolean explicitTimeouts;

    ConfluentHttpTransport(URI baseUrl, Duration connectTimeout, Duration requestTimeout,
                           boolean explicitTimeouts, OutboundHttpClient httpClient) {
        String raw = Objects.requireNonNull(baseUrl, "baseUrl").toString();
        this.baseUrl = URI.create(raw.endsWith("/") ? raw.substring(0, raw.length() - 1) : raw);
        this.connectTimeout = Objects.requireNonNull(connectTimeout, "connectTimeout");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        this.explicitTimeouts = explicitTimeouts;
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
    }

    static ConfluentHttpTransport create(URI baseUrl, Duration connectTimeout,
                                         Duration requestTimeout, boolean explicitTimeouts,
                                         OutboundChannelPolicy policy) {
        OutboundChannelPolicy effective = policy == null ? OutboundChannelPolicy.defaults() : policy;
        return new ConfluentHttpTransport(baseUrl, connectTimeout, requestTimeout,
                explicitTimeouts, new OutboundHttpClient(effective));
    }

    URI baseUrl() {
        return baseUrl;
    }

    String safeBaseUrl() {
        return OutboundHttpClient.sanitizeUriText(baseUrl.toString());
    }

    /**
     * Sends {@code method} requests with one retry on {@link IOException}; policy refusals
     * are never retried.
     *
     * <p>Callers use this only for idempotent reads and for register-or-lookup POSTs whose
     * server-side effect is the record a retry would create or read; do not reuse it for
     * arbitrary non-idempotent requests.
     */
    OutboundHttpClient.Response sendIdempotent(String method, String relativePath,
                                               Map<String, String> headers, byte[] body)
            throws IOException {
        OutboundHttpClient.Request request = buildRequest(method, relativePath, headers, body,
                requestTimeout, explicitTimeouts);
        try {
            return httpClient.execute(request);
        } catch (OutboundChannelPolicyException policyRefused) {
            throw policyRefused;
        } catch (IOException first) {
            try {
                return httpClient.execute(request);
            } catch (OutboundChannelPolicyException policyRefused) {
                throw policyRefused;
            } catch (IOException second) {
                second.addSuppressed(first);
                throw second;
            }
        }
    }

    OutboundHttpClient.Response sendProbe(String relativePath, Map<String, String> headers,
                                          Duration probeTimeout) throws IOException {
        return httpClient.execute(
                buildRequest("GET", relativePath, headers, new byte[0], probeTimeout, false));
    }

    OutboundHttpClient.Response sendAbsoluteGet() throws IOException {
        OutboundHttpClient.Request.Builder builder = OutboundHttpClient.Request
                .builder("GET", baseUrl)
                .connectTimeout(connectTimeout)
                .followRedirects(true);
        if (explicitTimeouts) {
            builder.timeout(requestTimeout);
        } else {
            builder.defaultTimeout(requestTimeout);
        }
        return httpClient.execute(builder.build());
    }

    private OutboundHttpClient.Request buildRequest(String method, String relativePath,
                                                    Map<String, String> headers, byte[] body,
                                                    Duration timeout, boolean explicit) {
        URI target = URI.create(baseUrl + relativePath);
        Map<String, List<String>> multiHeaders = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if (entry.getValue() != null) {
                multiHeaders.put(entry.getKey(), List.of(entry.getValue()));
            }
        }
        OutboundHttpClient.Request.Builder builder = OutboundHttpClient.Request
                .builder(method, target)
                .headers(multiHeaders)
                .body(body)
                .connectTimeout(connectTimeout)
                .followRedirects(true);
        if (explicit) {
            builder.timeout(timeout);
        } else {
            builder.defaultTimeout(timeout);
        }
        return builder.build();
    }
}
