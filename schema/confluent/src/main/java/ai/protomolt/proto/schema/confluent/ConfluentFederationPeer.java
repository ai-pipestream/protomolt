package ai.protomolt.proto.schema.confluent;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.FederationPeer;
import ai.protomolt.proto.registry.IncompatibleRegistrationException;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.OperationConflictException;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * {@link FederationPeer} over a Confluent Schema Registry (or wire-compatible endpoint such as
 * Redpanda, Apicurio ccompat, or ProtoMolt {@code SchemaRegistryServer}), routing every HTTP
 * request through {@link OutboundChannelPolicy}.
 *
 * <p>When {@link Builder#nativePathPrefix(String)} is configured against a ProtoMolt registry
 * server, binary {@code FileDescriptorSet} registration and readback are also enabled so exact
 * descriptor bytes survive HTTP synchronization.</p>
 */
public final class ConfluentFederationPeer implements FederationPeer {

    private static final String ACCEPT_JSON =
            "application/vnd.schemaregistry.v1+json, application/json";
    private static final String CONTENT_TYPE_JSON =
            "application/vnd.schemaregistry.v1+json";
    private static final String CONTENT_TYPE_PROTOBUF = "application/x-protobuf";
    private static final String PROTOBUF_TYPE = "PROTOBUF";
    /** ProtoMolt's code for an operation id already used for another registration. */
    private static final int ERROR_OPERATION_CONFLICT = 40901;
    /** ProtoMolt's code for a write that lost a race; the schema itself was not refused. */
    private static final int ERROR_CONCURRENT_WRITE = 40902;

    private final ConfluentHttpTransport transport;
    private final String apiToken;
    private final String nativePathPrefix;
    private final ObjectMapper json = new ObjectMapper();

    private ConfluentFederationPeer(
            ConfluentHttpTransport transport,
            String apiToken,
            String nativePathPrefix) {
        this.transport = Objects.requireNonNull(transport, "transport");
        this.apiToken = apiToken;
        this.nativePathPrefix = normalizeNativePrefix(nativePathPrefix);
    }

    /** Returns a builder for {@link ConfluentFederationPeer}. */
    public static Builder builder(URI baseUrl) {
        return new Builder(baseUrl);
    }

    @Override
    public String target() {
        return "confluent:" + transport.safeBaseUrl();
    }

    @Override
    public boolean supportsBinaryDescriptorSets() {
        return !nativePathPrefix.isEmpty();
    }

    @Override
    public List<String> subjects() {
        OutboundHttpClient.Response response = send(
                "GET", "/subjects", acceptHeaders(ACCEPT_JSON), new byte[0], "listing subjects");
        if (response.statusCode() / 100 != 2) {
            throw httpFailure(response.statusCode(), response.bodyUtf8(), "listing subjects");
        }
        JsonNode array = parseJson(response.bodyUtf8(), "listing subjects");
        List<String> out = new ArrayList<>();
        for (JsonNode item : array) {
            out.add(item.asText());
        }
        Collections.sort(out);
        return List.copyOf(out);
    }

    @Override
    public List<FederatedVersion> history(String subject) {
        RegistrationSupport.requireSubject(subject);
        String versionsPath = "/subjects/" + encode(subject) + "/versions";
        OutboundHttpClient.Response listResp = send(
                "GET", versionsPath, acceptHeaders(ACCEPT_JSON), new byte[0],
                "listing versions of " + subject);
        if (listResp.statusCode() == 404) {
            return List.of();
        }
        if (listResp.statusCode() / 100 != 2) {
            throw httpFailure(
                    listResp.statusCode(), listResp.bodyUtf8(), "listing versions of " + subject);
        }
        JsonNode versionArray = parseJson(listResp.bodyUtf8(), "listing versions of " + subject);
        List<Integer> versionIds = new ArrayList<>();
        for (JsonNode v : versionArray) {
            versionIds.add(v.asInt());
        }
        Collections.sort(versionIds);

        List<FederatedVersion> versions = new ArrayList<>(versionIds.size());
        for (int versionId : versionIds) {
            versions.add(readSingleVersion(subject, versionId));
        }
        return List.copyOf(versions);
    }

    @Override
    public Optional<String> compatibilityMode(String subject) {
        RegistrationSupport.requireSubject(subject);
        Optional<String> subjectMode = fetchCompatibility("/config/" + encode(subject));
        if (subjectMode.isPresent()) {
            return subjectMode;
        }
        return fetchCompatibility("/config");
    }

    @Override
    public RegisteredVersion registerTextVersion(
            String subject,
            String schemaText,
            List<FederatedReference> references) throws RegistryStoreException {
        RegistrationSupport.requireSubject(subject);
        Objects.requireNonNull(schemaText, "schemaText");
        Objects.requireNonNull(references, "references");

        byte[] payload = buildRegisterJson(subject, schemaText, references);
        Optional<Integer> existing = lookupExistingVersion(subject, payload);
        if (existing.isPresent()) {
            return new RegisteredVersion(Integer.toString(existing.get()), false);
        }

        Map<String, String> headers = acceptHeaders(ACCEPT_JSON);
        headers.put("Content-Type", CONTENT_TYPE_JSON);
        String registerPath = "/subjects/" + encode(subject) + "/versions";
        OutboundHttpClient.Response response = send(
                "POST", registerPath, headers, payload, "registering subject " + subject);
        int status = response.statusCode();
        if (status / 100 == 2) {
            int version = resolveRegisteredVersion(subject, payload, response.bodyUtf8());
            return new RegisteredVersion(Integer.toString(version), true);
        }
        if (status == 409) {
            String detail = extractErrorDetail(response.bodyUtf8(), status);
            if (errorCode(response.bodyUtf8(), status) == ERROR_CONCURRENT_WRITE) {
                throw new ConcurrentRegistrationConflictException(detail, null);
            }
            throw new IncompatibleRegistrationException(subject, List.of(detail));
        }
        if (status == 422 || status == 400) {
            throw new InvalidSchemaException(
                    subject, extractErrorDetail(response.bodyUtf8(), status));
        }
        throw httpFailure(status, response.bodyUtf8(), "registering subject " + subject);
    }

    @Override
    public RegisteredVersion registerBinaryVersion(
            String subject,
            DescriptorRegistrationResult.Artifact artifact,
            String operationId) throws RegistryStoreException {
        if (nativePathPrefix.isEmpty()) {
            return FederationPeer.super.registerBinaryVersion(subject, artifact, operationId);
        }
        RegistrationSupport.requireSubject(subject);
        Objects.requireNonNull(artifact, "artifact");
        Map<String, String> headers = acceptHeaders(ACCEPT_JSON);
        headers.put("Content-Type", CONTENT_TYPE_PROTOBUF);
        headers.put("X-Content-Sha256", artifact.descriptorSha256());
        // Query parameters, not headers: a header is ASCII, and two ids that differ only outside
        // it would arrive as one.
        String path = nativePathPrefix + "/subjects/" + encode(subject)
                + "/versions/descriptor-set?file=" + encode(artifact.entryFile());
        if (operationId != null && !operationId.isBlank()) {
            path += "&operation_id=" + encode(operationId.trim());
        }
        OutboundHttpClient.Response response = send(
                "POST", path, headers, artifact.descriptorSet().toByteArray(),
                "registering binary descriptor set for " + subject);
        int status = response.statusCode();
        if (status / 100 == 2) {
            JsonNode body = parseJson(response.bodyUtf8(), "parsing binary registration response");
            JsonNode versionNode = body.path("version");
            int version = versionNode.canConvertToInt() ? versionNode.asInt() : 0;
            if (!versionNode.isIntegralNumber() || version < 1) {
                throw new RegistryStoreException(
                        target() + " accepted the binary descriptor set for '" + subject
                                + "' but its response names no positive version: "
                                + abbreviate(response.bodyUtf8()));
            }
            boolean replayed = body.path("replayed").asBoolean(false);
            return new RegisteredVersion(Integer.toString(version), !replayed);
        }
        if (status == 409) {
            int errCode = errorCode(response.bodyUtf8(), status);
            String detail = extractErrorDetail(response.bodyUtf8(), status);
            if (errCode == ERROR_OPERATION_CONFLICT
                    && operationId != null && !operationId.isBlank()) {
                throw new OperationConflictException(
                        operationId.trim(), subject, artifact.descriptorSha256(), detail);
            }
            if (errCode == ERROR_CONCURRENT_WRITE) {
                throw new ConcurrentRegistrationConflictException(detail, null);
            }
            throw new IncompatibleRegistrationException(subject, List.of(detail));
        }
        if (status == 400 || status == 422) {
            throw new InvalidSchemaException(
                    subject, extractErrorDetail(response.bodyUtf8(), status));
        }
        throw httpFailure(status, response.bodyUtf8(), "registering binary descriptor " + subject);
    }

    private FederatedVersion readSingleVersion(String subject, int versionId) {
        String path = "/subjects/" + encode(subject) + "/versions/" + versionId;
        OutboundHttpClient.Response resp = send(
                "GET", path, acceptHeaders(ACCEPT_JSON), new byte[0],
                "reading " + subject + " v" + versionId);
        if (resp.statusCode() / 100 != 2) {
            throw httpFailure(
                    resp.statusCode(), resp.bodyUtf8(), "reading " + subject + " v" + versionId);
        }
        JsonNode node = parseJson(resp.bodyUtf8(), "reading " + subject + " v" + versionId);
        String schemaType = node.path("schemaType").asText("AVRO");
        if (!PROTOBUF_TYPE.equals(schemaType)) {
            throw new InvalidSchemaException(
                    subject, "subject version " + versionId + " has schemaType " + schemaType);
        }
        List<FederatedReference> refs = new ArrayList<>();
        for (JsonNode ref : node.path("references")) {
            refs.add(new FederatedReference(
                    ref.path("name").asText(),
                    ref.path("subject").asText(),
                    Integer.toString(ref.path("version").asInt())));
        }
        DescriptorRegistrationResult.Artifact binary =
                tryFetchNativeBinaryArtifact(subject, versionId);
        return new FederatedVersion(
                subject,
                Integer.toString(versionId),
                node.path("schema").asText(""),
                refs,
                binary);
    }

    private DescriptorRegistrationResult.Artifact tryFetchNativeBinaryArtifact(
            String subject,
            int versionId) {
        if (nativePathPrefix.isEmpty()) {
            return null;
        }
        String path = nativePathPrefix + "/subjects/" + encode(subject)
                + "/descriptor-set?version=" + versionId;
        OutboundHttpClient.Response resp = send(
                "GET", path, acceptHeaders(CONTENT_TYPE_PROTOBUF), new byte[0],
                "fetching binary descriptor for " + subject + " v" + versionId);
        if (resp.statusCode() / 100 != 2) {
            // The version was just listed, and the native route answers 200 without an entry file
            // for a text version. So every other answer, a 404 from a wrong prefix included, must
            // stop the mirror: reading a binary version as text-only would register the printed
            // text, permanently, in its place.
            throw httpFailure(resp.statusCode(), resp.bodyUtf8(),
                    "fetching binary descriptor for " + subject + " v" + versionId
                            + " under the native path prefix '" + nativePathPrefix + "'");
        }
        String entryFile = resp.firstHeader("X-Entry-File");
        if (entryFile == null || entryFile.isBlank()) {
            return null;
        }
        ByteString bytes = ByteString.copyFrom(resp.body());
        String sha = DescriptorSetArtifacts.sha256(bytes);
        try {
            FileDescriptorSet parsed = FileDescriptorSet.parseFrom(bytes);
            String canonical = DescriptorFingerprints.fingerprint(parsed);
            return new DescriptorRegistrationResult.Artifact(
                    decodeHeaderValue(entryFile.trim()), sha, canonical, bytes);
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Invalid binary descriptor set returned by " + target(), e);
        }
    }

    /** Reverses the server's percent encoding of a response header value. */
    private String decodeHeaderValue(String value) {
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new RegistryStoreException(
                    target() + " sent the malformed header value '" + value + "'", e);
        }
    }

    private Optional<Integer> lookupExistingVersion(String subject, byte[] payload) {
        Map<String, String> headers = acceptHeaders(ACCEPT_JSON);
        headers.put("Content-Type", CONTENT_TYPE_JSON);
        OutboundHttpClient.Response resp = send(
                "POST", "/subjects/" + encode(subject), headers, payload,
                "looking up subject " + subject);
        int status = resp.statusCode();
        if (status / 100 == 2) {
            int version = parseJson(resp.bodyUtf8(), "looking up subject " + subject)
                    .path("version").asInt(-1);
            return version >= 1 ? Optional.of(version) : Optional.empty();
        }
        if (status == 404) {
            return Optional.empty();
        }
        if (status == 422 || status == 400) {
            throw new InvalidSchemaException(
                    subject, extractErrorDetail(resp.bodyUtf8(), status));
        }
        throw httpFailure(status, resp.bodyUtf8(), "looking up subject " + subject);
    }

    private int resolveRegisteredVersion(String subject, byte[] payload, String responseBody) {
        JsonNode node = tryParseJson(responseBody);
        if (node != null && node.hasNonNull("version")) {
            return node.get("version").asInt();
        }
        return lookupExistingVersion(subject, payload)
                .orElseThrow(() -> new RegistryStoreException(
                        "Registered subject '" + subject + "' on " + target()
                                + " could not be resolved by content lookup"));
    }

    private Optional<String> fetchCompatibility(String path) {
        OutboundHttpClient.Response resp = send(
                "GET", path, acceptHeaders(ACCEPT_JSON), new byte[0], "reading config " + path);
        if (resp.statusCode() == 404) {
            return Optional.empty();
        }
        if (resp.statusCode() / 100 != 2) {
            throw httpFailure(resp.statusCode(), resp.bodyUtf8(), "reading config " + path);
        }
        JsonNode node = tryParseJson(resp.bodyUtf8());
        String mode = node == null ? "" : node.path("compatibilityLevel").asText(
                node.path("compatibility").asText(""));
        if (!CompatibilityModes.isValid(mode)) {
            // Fail closed as for a non-2xx answer: falling back to the default mode could
            // mirror into a subject under a weaker rule than the peer enforces.
            throw new RegistryStoreException(
                    target() + " answered " + path + " with no compatibility mode it names: "
                            + abbreviate(resp.bodyUtf8()));
        }
        return Optional.of(mode);
    }

    private byte[] buildRegisterJson(
            String subject,
            String schemaText,
            List<FederatedReference> references) {
        ObjectNode root = json.createObjectNode()
                .put("schema", schemaText)
                .put("schemaType", PROTOBUF_TYPE);
        if (!references.isEmpty()) {
            ArrayNode arr = root.putArray("references");
            for (FederatedReference ref : references) {
                int ver;
                try {
                    ver = Integer.parseInt(ref.versionLabel());
                } catch (NumberFormatException e) {
                    throw new InvalidSchemaException(
                            subject,
                            "Confluent reference version must be an integer; got '"
                                    + ref.versionLabel() + "'",
                            e);
                }
                arr.addObject()
                        .put("name", ref.name())
                        .put("subject", ref.subject())
                        .put("version", ver);
            }
        }
        return root.toString().getBytes(StandardCharsets.UTF_8);
    }

    private Map<String, String> acceptHeaders(String accept) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Accept", accept);
        if (apiToken != null && !apiToken.isBlank()) {
            headers.put("api_token", apiToken);
        }
        return headers;
    }

    private OutboundHttpClient.Response send(
            String method,
            String path,
            Map<String, String> headers,
            byte[] body,
            String description) {
        try {
            return transport.sendIdempotent(method, path, headers, body);
        } catch (OutboundChannelPolicyException policyEx) {
            throw policyEx;
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Confluent registry I/O failure on " + target() + " while " + description, e);
        }
    }

    private RegistryStoreException httpFailure(int status, String body, String description) {
        String detail = body == null || body.isBlank() ? "" : ": " + body;
        return new RegistryStoreException(
                "Confluent registry " + target() + " returned HTTP " + status
                        + " while " + description + detail);
    }

    /** The first 512 characters of {@code body}, for an error message. */
    private static String abbreviate(String body) {
        if (body == null || body.isBlank()) {
            return "(empty body)";
        }
        return body.length() <= 512 ? body : body.substring(0, 512) + "...";
    }

    private JsonNode parseJson(String body, String description) {
        JsonNode parsed = tryParseJson(body);
        if (parsed == null) {
            throw new RegistryStoreException(
                    "Unparseable JSON from " + target() + " while " + description);
        }
        return parsed;
    }

    private JsonNode tryParseJson(String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            return json.readTree(body);
        } catch (IOException e) {
            return null;
        }
    }

    /** The body's {@code error_code}, or {@code status} when it names none. */
    private int errorCode(String body, int status) {
        JsonNode parsed = tryParseJson(body);
        return parsed == null ? status : parsed.path("error_code").asInt(status);
    }

    private String extractErrorDetail(String body, int status) {
        JsonNode parsed = tryParseJson(body);
        if (parsed != null && parsed.hasNonNull("message")) {
            return parsed.get("message").asText();
        }
        return body == null || body.isBlank() ? "HTTP " + status : body;
    }

    private static String normalizeNativePrefix(String prefix) {
        if (prefix == null || prefix.isBlank()) {
            return "";
        }
        String trimmed = prefix.trim();
        if (!trimmed.startsWith("/")) {
            trimmed = "/" + trimmed;
        }
        while (trimmed.length() > 1 && trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return "/".equals(trimmed) ? "" : trimmed;
    }

    private static String encode(String subject) {
        return URLEncoder.encode(subject, StandardCharsets.UTF_8).replace("+", "%20");
    }

    /** Builder for {@link ConfluentFederationPeer}. */
    public static final class Builder {
        private final URI baseUrl;
        private Duration connectTimeout = ConfluentSchemaPublisher.DEFAULT_CONNECT_TIMEOUT;
        private Duration requestTimeout = ConfluentSchemaPublisher.DEFAULT_REQUEST_TIMEOUT;
        private boolean explicitTimeouts;
        private String apiToken;
        private String nativePathPrefix = "";
        private OutboundChannelPolicy outboundPolicy = OutboundChannelPolicy.defaults();
        private OutboundHttpClient outboundHttpClient;

        private Builder(URI baseUrl) {
            this.baseUrl = Objects.requireNonNull(baseUrl, "baseUrl");
        }

        /** Sets explicit connect and per-request timeouts. */
        public Builder timeouts(Duration connectTimeout, Duration requestTimeout) {
            this.connectTimeout = Objects.requireNonNull(connectTimeout, "connectTimeout");
            this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
            this.explicitTimeouts = true;
            return this;
        }

        /** Sets the optional API token sent as {@code api_token}. */
        public Builder apiToken(String apiToken) {
            this.apiToken = apiToken;
            return this;
        }

        /**
         * Enables ProtoMolt native binary {@code FileDescriptorSet} registration and readback
         * under {@code prefix} (for example {@code "/protomolt"}).
         */
        public Builder nativePathPrefix(String prefix) {
            this.nativePathPrefix = Objects.requireNonNull(prefix, "prefix");
            return this;
        }

        /** Sets the shared outbound policy enforced on every request. */
        public Builder outboundPolicy(OutboundChannelPolicy outboundPolicy) {
            this.outboundPolicy = Objects.requireNonNull(outboundPolicy, "outboundPolicy");
            return this;
        }

        Builder outboundHttpClient(OutboundHttpClient outboundHttpClient) {
            this.outboundHttpClient = Objects.requireNonNull(
                    outboundHttpClient, "outboundHttpClient");
            return this;
        }

        /** Builds the policy-guarded {@link ConfluentFederationPeer}. */
        public ConfluentFederationPeer build() {
            ConfluentHttpTransport transport = outboundHttpClient != null
                    ? new ConfluentHttpTransport(
                            baseUrl, connectTimeout, requestTimeout, explicitTimeouts,
                            outboundHttpClient)
                    : ConfluentHttpTransport.create(
                            baseUrl, connectTimeout, requestTimeout, explicitTimeouts,
                            outboundPolicy);
            return new ConfluentFederationPeer(transport, apiToken, nativePathPrefix);
        }
    }
}
