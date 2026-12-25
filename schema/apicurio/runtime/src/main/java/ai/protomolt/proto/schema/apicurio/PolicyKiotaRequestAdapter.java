package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import com.microsoft.kiota.ApiException;
import com.microsoft.kiota.ApiExceptionBuilder;
import com.microsoft.kiota.RequestAdapter;
import com.microsoft.kiota.RequestInformation;
import com.microsoft.kiota.ResponseHeaders;
import com.microsoft.kiota.serialization.Parsable;
import com.microsoft.kiota.serialization.ParsableFactory;
import com.microsoft.kiota.serialization.ParseNode;
import com.microsoft.kiota.serialization.ParseNodeFactory;
import com.microsoft.kiota.serialization.ParseNodeFactoryRegistry;
import com.microsoft.kiota.serialization.SerializationWriterFactory;
import com.microsoft.kiota.serialization.SerializationWriterFactoryRegistry;
import com.microsoft.kiota.serialization.ValuedEnumParser;
import com.microsoft.kiota.store.BackingStoreFactory;
import com.microsoft.kiota.store.BackingStoreFactorySingleton;
import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.models.ArtifactSearchResults;
import io.apicurio.registry.rest.client.models.VersionSearchResults;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.StringTokenizer;
import java.util.UUID;

/**
 * Package-private Kiota {@link RequestAdapter} routing Apicurio Registry v3 SDK traffic through
 * {@link OutboundHttpClient} so every request honors the shared outbound channel policy.
 */
final class PolicyKiotaRequestAdapter implements RequestAdapter {

    private static final String V3_API_SUFFIX = "/apis/registry/v3";
    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30);

    private final OutboundHttpClient httpClient;
    private final ParseNodeFactory parseNodeFactory;
    private final SerializationWriterFactory serializationWriterFactory;
    private volatile String baseUrl;

    PolicyKiotaRequestAdapter(String registryUrl, OutboundHttpClient httpClient) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
        this.parseNodeFactory = ParseNodeFactoryRegistry.defaultInstance;
        this.serializationWriterFactory = SerializationWriterFactoryRegistry.defaultInstance;
        this.baseUrl = normalizeBaseUrl(registryUrl);
    }

    static RegistryClient createClient(String registryUrl, OutboundHttpClient httpClient) {
        return new RegistryClient(new PolicyKiotaRequestAdapter(registryUrl, httpClient));
    }

    static String normalizeBaseUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new IllegalArgumentException("Registry URL is required");
        }
        String trimmed = rawUrl.strip();
        while (trimmed.endsWith("/") && !trimmed.endsWith("://")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if ((lower.startsWith("http://") || lower.startsWith("https://"))
                && !lower.endsWith(V3_API_SUFFIX)) {
            return trimmed + V3_API_SUFFIX;
        }
        return trimmed;
    }

    static OutboundChannelPolicyException findPolicyCause(Throwable error) {
        for (Throwable cur = error; cur != null; cur = cur.getCause()) {
            if (cur instanceof OutboundChannelPolicyException policyEx) {
                return policyEx;
            }
            for (Throwable sup : cur.getSuppressed()) {
                if (sup instanceof OutboundChannelPolicyException supPolicy) {
                    return supPolicy;
                }
            }
        }
        return null;
    }

    @Override
    public void enableBackingStore(BackingStoreFactory backingStoreFactory) {
        if (backingStoreFactory != null) {
            BackingStoreFactorySingleton.instance = backingStoreFactory;
        }
    }

    @Override
    public SerializationWriterFactory getSerializationWriterFactory() {
        return serializationWriterFactory;
    }

    @Override
    public void setBaseUrl(String baseUrl) {
        this.baseUrl = normalizeBaseUrl(baseUrl);
    }

    @Override
    public String getBaseUrl() {
        return baseUrl;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T convertToNativeRequest(RequestInformation requestInfo) {
        return (T) toOutboundRequest(requestInfo);
    }

    @Override
    public <ModelType extends Parsable> ModelType send(
            RequestInformation requestInfo,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings,
            ParsableFactory<ModelType> factory) {
        OutboundHttpClient.Response response = execute(requestInfo, errorMappings);
        if (factory == null || isEmptyPayload(response)) {
            return null;
        }
        ParseNode root = rootParseNode(response);
        ModelType answer = root.getObjectValue(factory);
        if (answer instanceof ArtifactSearchResults || answer instanceof VersionSearchResults) {
            requireReadableCount(root);
        }
        return answer;
    }

    @Override
    public <ModelType extends Parsable> List<ModelType> sendCollection(
            RequestInformation requestInfo,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings,
            ParsableFactory<ModelType> factory) {
        OutboundHttpClient.Response response = execute(requestInfo, errorMappings);
        if (factory == null || isEmptyPayload(response)) {
            return null;
        }
        return rootParseNode(response).getCollectionOfObjectValues(factory);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <ModelType> ModelType sendPrimitive(
            RequestInformation requestInfo,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings,
            Class<ModelType> targetClass) {
        OutboundHttpClient.Response response = execute(requestInfo, errorMappings);
        if (targetClass == null || targetClass == Void.class) {
            return null;
        }
        if (targetClass == InputStream.class) {
            if (response.statusCode() == 204) {
                return null;
            }
            return (ModelType) new ByteArrayInputStream(response.body());
        }
        if (isEmptyPayload(response)) {
            return null;
        }
        if (targetClass == byte[].class) {
            return (ModelType) response.body();
        }
        return readPrimitive(rootParseNode(response), targetClass);
    }

    @Override
    public <ModelType> List<ModelType> sendPrimitiveCollection(
            RequestInformation requestInfo,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings,
            Class<ModelType> targetClass) {
        OutboundHttpClient.Response response = execute(requestInfo, errorMappings);
        if (targetClass == null || isEmptyPayload(response)) {
            return null;
        }
        return rootParseNode(response).getCollectionOfPrimitiveValues(targetClass);
    }

    @Override
    public <ModelType extends Enum<ModelType>> ModelType sendEnum(
            RequestInformation requestInfo,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings,
            ValuedEnumParser<ModelType> enumParser) {
        OutboundHttpClient.Response response = execute(requestInfo, errorMappings);
        if (enumParser == null || isEmptyPayload(response)) {
            return null;
        }
        return rootParseNode(response).getEnumValue(enumParser);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <ModelType extends Enum<ModelType>> List<ModelType> sendEnumCollection(
            RequestInformation requestInfo,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings,
            ValuedEnumParser<ModelType> enumParser) {
        OutboundHttpClient.Response response = execute(requestInfo, errorMappings);
        if (enumParser == null || isEmptyPayload(response)) {
            return null;
        }
        EnumSet<ModelType> set = rootParseNode(response).getEnumSetValue(enumParser);
        return set == null ? List.of() : List.copyOf(set);
    }

    private OutboundHttpClient.Response execute(
            RequestInformation requestInfo,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings) {
        OutboundHttpClient.Request outbound = toOutboundRequest(requestInfo);
        OutboundHttpClient.Response response;
        try {
            response = httpClient.execute(outbound);
        } catch (OutboundChannelPolicyException policyEx) {
            throw policyEx;
        } catch (IOException e) {
            throw new RuntimeException(
                    "Apicurio Registry I/O failure for "
                            + OutboundHttpClient.sanitizeUriText(outbound.uri().toString()),
                    e);
        }
        requireSameResource(outbound.uri(), response.uri(), requestInfo.urlTemplate);
        if (response.statusCode() >= 400) {
            throw toApiException(response, errorMappings);
        }
        if (response.statusCode() != 200 && response.statusCode() != 204) {
            // Apicurio has no other successful status for what is asked here, so a proxy gave this one.
            throw new ApicurioAnswerException("it answered with HTTP " + response.statusCode());
        }
        return response;
    }

    /**
     * Refuses the answer of a redirect to something else, also when that is an error: a "not found"
     * from another group says nothing about this one. A redirect asks for the same thing when its
     * path ends with the same names, and its query has the same values for every parameter that
     * Apicurio has for this call. So the scheme, the host, the base path, the encoding, the order
     * of the query and what a proxy adds for itself may differ. Two slashes in a row may not:
     * Apicurio answers "not found" for such a path, whatever it holds.
     */
    private static void requireSameResource(URI asked, URI answered, String urlTemplate) {
        if (asked.equals(answered)) {
            return;
        }
        String path = asked.getRawPath();
        int api = path.toLowerCase(Locale.ROOT).lastIndexOf(V3_API_SUFFIX);
        List<String> names = pathNames(api < 0 ? path : path.substring(api + V3_API_SUFFIX.length()));
        List<String> target = pathNames(answered.getRawPath());
        int base = target.size() - names.size();
        Map<String, Set<String>> query = queryValues(asked);
        Map<String, Set<String>> targetQuery = queryValues(answered);
        targetQuery.keySet().retainAll(queryParameters(urlTemplate));
        if (base < 0 || target.contains("") || !target.subList(base, target.size()).equals(names)
                || !targetQuery.equals(query)) {
            throw new ApicurioAnswerException("the request was redirected to something else, "
                    + OutboundHttpClient.sanitizeUriText(answered.toString()));
        }
    }

    /** The query parameters Apicurio has for a call, from the end of its template: {@code {?limit*,offset*}}. */
    private static Set<String> queryParameters(String urlTemplate) {
        Set<String> names = new HashSet<>();
        int start = urlTemplate.lastIndexOf("{?");
        if (start >= 0) {
            StringTokenizer listed = new StringTokenizer(urlTemplate.substring(start + 2), ",*}");
            while (listed.hasMoreTokens()) {
                names.add(listed.nextToken());
            }
        }
        return names;
    }

    /**
     * The names in a path, with or without a slash at its end. Decoded one by one, so a slash
     * inside a name stays in it.
     */
    private static List<String> pathNames(String rawPath) {
        List<String> names = new ArrayList<>();
        int end = rawPath.endsWith("/") ? rawPath.length() - 1 : rawPath.length();
        for (int start = 1, next; start <= end; start = next + 1) {
            next = rawPath.indexOf('/', start);
            next = next < 0 ? end : next;
            // The decoder is for queries, where a plus is a blank. In a path it is a plus.
            names.add(URLDecoder.decode(
                    rawPath.substring(start, next).replace("+", "%2B"), StandardCharsets.UTF_8));
        }
        return names;
    }

    private static Map<String, Set<String>> queryValues(URI uri) {
        Map<String, Set<String>> values = new HashMap<>();
        String query = uri.getRawQuery() == null ? "" : uri.getRawQuery();
        for (StringTokenizer raw = new StringTokenizer(query, "&"); raw.hasMoreTokens(); ) {
            String parameter = raw.nextToken();
            int equals = parameter.indexOf('=');
            String name = equals < 0 ? parameter : parameter.substring(0, equals);
            String value = equals < 0 ? "" : parameter.substring(equals + 1);
            values.computeIfAbsent(URLDecoder.decode(name, StandardCharsets.UTF_8), key -> new HashSet<>())
                    .add(URLDecoder.decode(value, StandardCharsets.UTF_8));
        }
        return values;
    }

    /**
     * Refuses a count that is not a whole number. The SDK cuts a fraction off, and reads anything
     * else that is not a number as no count at all.
     */
    private static void requireReadableCount(ParseNode listing) {
        ParseNode count = listing.getChildNode("count");
        if (count == null) {
            return;
        }
        BigDecimal value = count.getBigDecimalValue();
        try {
            if (value != null) {
                value.intValueExact();
                return;
            }
        } catch (ArithmeticException e) {
            throw new ApicurioAnswerException("the count of its list is " + value);
        }
        throw new ApicurioAnswerException("the count of its list is not a number");
    }

    private OutboundHttpClient.Request toOutboundRequest(RequestInformation requestInfo) {
        Objects.requireNonNull(requestInfo, "requestInfo");
        if (baseUrl != null && !requestInfo.pathParameters.containsKey("baseurl")) {
            requestInfo.pathParameters.put("baseurl", baseUrl);
        }
        URI uri;
        try {
            uri = requestInfo.getUri();
        } catch (URISyntaxException e) {
            throw new OutboundChannelPolicyException(
                    "outbound Apicurio URI is malformed: "
                            + OutboundHttpClient.sanitizeUriText(String.valueOf(baseUrl)));
        }
        String method = requestInfo.httpMethod == null ? "GET" : requestInfo.httpMethod.name();
        Map<String, List<String>> headers = new LinkedHashMap<>();
        for (Map.Entry<String, Set<String>> entry : requestInfo.headers.entrySet()) {
            if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                headers.put(entry.getKey(), List.copyOf(entry.getValue()));
            }
        }
        byte[] body;
        if (requestInfo.content == null) {
            body = new byte[0];
        } else {
            try {
                body = requestInfo.content.readAllBytes();
            } catch (IOException e) {
                throw new RuntimeException("Failed to serialize Apicurio request content", e);
            }
        }
        return OutboundHttpClient.Request.builder(method, uri)
                .headers(headers)
                .body(body)
                .connectTimeout(DEFAULT_CONNECT_TIMEOUT)
                .defaultTimeout(DEFAULT_REQUEST_TIMEOUT)
                .followRedirects(true)
                .build();
    }

    private static boolean isEmptyPayload(OutboundHttpClient.Response response) {
        return response.statusCode() == 204 || response.body().length == 0;
    }

    private ParseNode rootParseNode(OutboundHttpClient.Response response) {
        String rawType = response.firstHeader("Content-Type");
        String contentType = cleanContentType(rawType == null ? "application/json" : rawType);
        return parseNodeFactory.getParseNode(contentType, new ByteArrayInputStream(response.body()));
    }

    private static String cleanContentType(String raw) {
        int semi = raw.indexOf(';');
        String mediaType = (semi >= 0 ? raw.substring(0, semi) : raw).strip().toLowerCase(Locale.ROOT);
        if (mediaType.endsWith("+json")) {
            return "application/json";
        }
        return mediaType.isEmpty() ? "application/json" : mediaType;
    }

    private ApiException toApiException(
            OutboundHttpClient.Response response,
            HashMap<String, ParsableFactory<? extends Parsable>> errorMappings) {
        int status = response.statusCode();
        ResponseHeaders headers = new ResponseHeaders();
        for (Map.Entry<String, List<String>> entry : response.headers().entrySet()) {
            for (String value : entry.getValue()) {
                headers.add(entry.getKey(), value);
            }
        }
        ParsableFactory<? extends Parsable> factory = selectErrorFactory(status, errorMappings);
        if (factory != null && response.body().length > 0) {
            try {
                Parsable parsed = rootParseNode(response).getObjectValue(factory);
                if (parsed instanceof ApiException) {
                    return new ApiExceptionBuilder(() -> parsed)
                            .withResponseStatusCode(status)
                            .withResponseHeaders(headers)
                            .build();
                }
            } catch (RuntimeException ignored) {
                // Fall back to a plain status-bearing ApiException when the error body is non-JSON.
            }
        }
        return new ApiExceptionBuilder()
                .withMessage("Apicurio Registry returned HTTP " + status)
                .withResponseStatusCode(status)
                .withResponseHeaders(headers)
                .build();
    }

    private static ParsableFactory<? extends Parsable> selectErrorFactory(
            int status, HashMap<String, ParsableFactory<? extends Parsable>> errorMappings) {
        if (errorMappings == null || errorMappings.isEmpty()) {
            return null;
        }
        String exact = Integer.toString(status);
        if (errorMappings.containsKey(exact)) {
            return errorMappings.get(exact);
        }
        String wildcardClass = (status / 100) + "XX";
        if (errorMappings.containsKey(wildcardClass)) {
            return errorMappings.get(wildcardClass);
        }
        return errorMappings.get("XXX");
    }

    @SuppressWarnings("unchecked")
    private static <T> T readPrimitive(ParseNode node, Class<T> target) {
        if (target == Boolean.class) return (T) node.getBooleanValue();
        if (target == Short.class) return (T) node.getShortValue();
        if (target == Byte.class) return (T) node.getByteValue();
        if (target == Integer.class) return (T) node.getIntegerValue();
        if (target == Long.class) return (T) node.getLongValue();
        if (target == Float.class) return (T) node.getFloatValue();
        if (target == Double.class) return (T) node.getDoubleValue();
        if (target == String.class) return (T) node.getStringValue();
        if (target == UUID.class) return (T) node.getUUIDValue();
        if (target == OffsetDateTime.class) return (T) node.getOffsetDateTimeValue();
        if (target == LocalDate.class) return (T) node.getLocalDateValue();
        if (target == LocalTime.class) return (T) node.getLocalTimeValue();
        throw new IllegalArgumentException("Unsupported Kiota primitive target: " + target.getName());
    }
}
