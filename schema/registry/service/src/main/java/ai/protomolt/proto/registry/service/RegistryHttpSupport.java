package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.ScopeBudgets;
import ai.protomolt.proto.authz.CallerResolver;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Shared HTTP exchange plumbing, caller authentication, scope-budget enforcement, bounded request
 * reading, regex-free URL parsing, and Confluent error/response writers for the registry server.
 */
final class RegistryHttpSupport {

    static final String JSON_CONTENT_TYPE = "application/vnd.schemaregistry.v1+json";
    static final String WORKFLOW_JSON_CONTENT_TYPE = "application/json";
    static final String PROTOBUF_CONTENT_TYPE = "application/x-protobuf";
    static final String TEXT_CONTENT_TYPE = "text/plain; charset=utf-8";

    private static final Logger LOG = LoggerFactory.getLogger(SchemaRegistryServer.class);

    private static final String HEADER_API_TOKEN = "api_token";
    private static final String HEADER_AUTHORIZATION = "authorization";
    private static final String HEADER_CONTENT_LENGTH = "Content-Length";
    private static final String HEADER_CONTENT_TYPE = "Content-Type";
    private static final String HEADER_ALLOW = "Allow";
    private static final String BEARER_PREFIX = "Bearer ";
    private static final int READ_BUFFER_BYTES = 8192;
    private static final HexFormat HEADER_HEX = HexFormat.of().withUpperCase();

    private final SchemaRegistryServerConfig config;
    private final ObjectMapper json;
    private final ScopeBudgets budgets;
    private final CallerResolver resolver;

    /**
     * Raised when an incoming request body exceeds {@link SchemaRegistryServerConfig#maxRequestBytes()}.
     */
    static final class RequestTooLargeException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        RequestTooLargeException(int limit) {
            super("Request body exceeds " + limit + " bytes");
        }
    }

    /**
     * Creates HTTP support bound to the server configuration, JSON codec, budget ledger, and
     * optional caller resolver.
     *
     * @param config   server configuration
     * @param json     shared Jackson mapper
     * @param budgets  shared scope budget ledger
     * @param resolver optional access-policy caller resolver
     */
    RegistryHttpSupport(
            SchemaRegistryServerConfig config,
            ObjectMapper json,
            ScopeBudgets budgets,
            CallerResolver resolver) {
        this.config = config;
        this.json = json;
        this.budgets = budgets;
        this.resolver = resolver;
    }

    /**
     * Returns the shared JSON mapper used for request parsing and response trees.
     *
     * @return Jackson object mapper
     */
    ObjectMapper json() {
        return json;
    }

    /**
     * Authenticates the request against the configured operator token or access-policy resolver.
     * Writes a {@code 401} response and returns {@code null} when authentication is required and
     * fails.
     *
     * @param exchange active HTTP exchange
     * @return authenticated caller, or {@code null} after writing {@code 401}
     * @throws IOException if writing the refusal fails
     */
    Caller authenticate(HttpExchange exchange) throws IOException {
        if (config.apiToken() == null) {
            return Caller.operator();
        }
        Caller caller = callerFor(exchange);
        if (caller == null) {
            writeError(exchange, 401, 401, "Missing or invalid API token 'api_token'");
            return null;
        }
        return caller;
    }

    /**
     * Verifies that {@code caller} holds {@code requiredScope} and stays within configured scope
     * budgets. Writes {@code 403} or {@code 429} and returns {@code false} when refused.
     *
     * @param exchange      active HTTP exchange
     * @param caller        authenticated caller
     * @param requiredScope required scope name, or {@code null} when deferred to action dispatch
     * @param method        uppercase HTTP verb
     * @param rawPath       raw request URI path for diagnostic messages
     * @return {@code true} if the request is permitted to proceed
     * @throws IOException if writing a refusal response fails
     */
    boolean enforceScopeAndBudget(
            HttpExchange exchange,
            Caller caller,
            String requiredScope,
            String method,
            String rawPath) throws IOException {
        if (requiredScope == null) {
            return true;
        }
        if (!caller.holds(requiredScope)) {
            writeError(exchange, 403, 403, "caller '" + caller.name() + "' does not hold '"
                    + requiredScope + "', which " + method + " " + rawPath + " requires");
            return false;
        }
        if (caller.budgets().containsKey(requiredScope)) {
            // The payload size is the declared body length; a chunked request without one skips
            // the payload cap while still spending against the call rate.
            long declared = declaredContentLength(exchange);
            Optional<String> oversize = budgets.refuseOversize(caller, requiredScope, declared);
            if (oversize.isPresent()) {
                writeError(exchange, 413, 413, oversize.get());
                return false;
            }
            Optional<String> exhausted = budgets.refuse(caller, requiredScope, declared);
            if (exhausted.isPresent()) {
                writeError(exchange, 429, 429, exhausted.get());
                return false;
            }
        }
        return true;
    }

    /**
     * Reads and parses a bounded JSON request body, returning {@code null} when the body is empty
     * or malformed JSON.
     *
     * @param exchange active HTTP exchange
     * @return parsed JSON tree, or {@code null}
     * @throws IOException if reading the underlying stream fails
     */
    JsonNode readJsonBody(HttpExchange exchange) throws IOException {
        byte[] body = readBody(exchange);
        if (body.length == 0) {
            return null;
        }
        try {
            return json.readTree(body);
        } catch (IOException e) {
            return null;
        }
    }

    /**
     * Reads a bounded raw binary request body enforcing {@link SchemaRegistryServerConfig#maxRequestBytes()}.
     *
     * @param exchange active HTTP exchange
     * @return raw request payload bytes
     * @throws IOException if reading the request stream fails
     */
    byte[] readBinaryBody(HttpExchange exchange) throws IOException {
        return readBody(exchange);
    }

    /**
     * Logs an unexpected backend failure with a generated correlation identifier and writes a
     * sanitized {@code 500} response that never leaks internal exception text.
     *
     * @param exchange active HTTP exchange
     * @param where    short label naming the failing operation
     * @param error    backend exception
     * @throws IOException if writing the error response fails
     */
    void internalError(HttpExchange exchange, String where, Exception error) throws IOException {
        String correlationId = UUID.randomUUID().toString();
        LOG.error("Internal error ({}), correlation id {}", where, correlationId, error);
        writeError(exchange, 500, 50001,
                "Error in the backend datastore (correlation id " + correlationId + ")");
    }

    /**
     * Writes an HTTP {@code 405 Method Not Allowed} response carrying the {@code Allow} header.
     *
     * @param exchange active HTTP exchange
     * @param allow    comma-separated allowed HTTP methods
     * @throws IOException if writing the response fails
     */
    void methodNotAllowed(HttpExchange exchange, String allow) throws IOException {
        exchange.getResponseHeaders().set(HEADER_ALLOW, allow);
        writeError(exchange, 405, 405, "HTTP 405 Method Not Allowed");
    }

    /**
     * Writes a Confluent {@code 40401} unknown-subject response.
     *
     * @param exchange active HTTP exchange
     * @param subject  requested subject name
     * @throws IOException if writing the response fails
     */
    void subjectNotFound(HttpExchange exchange, String subject) throws IOException {
        writeError(exchange, 404, 40401, "Subject '" + subject + "' not found.");
    }

    /**
     * Writes a Confluent-format {@code {error_code, message}} JSON error response.
     *
     * @param exchange  active HTTP exchange
     * @param status    HTTP status code
     * @param errorCode protocol error code
     * @param message   client-safe diagnostic message
     * @throws IOException if writing the response fails
     */
    void writeError(HttpExchange exchange, int status, int errorCode, String message)
            throws IOException {
        writeJson(exchange, status, json.createObjectNode()
                .put("error_code", errorCode)
                .put("message", message));
    }

    /**
     * Serializes {@code body} as UTF-8 JSON with {@link #JSON_CONTENT_TYPE}.
     *
     * @param exchange active HTTP exchange
     * @param status   HTTP status code
     * @param body     JSON payload node
     * @throws IOException if writing the response fails
     */
    void writeJson(HttpExchange exchange, int status, JsonNode body) throws IOException {
        writeBytes(exchange, status, JSON_CONTENT_TYPE,
                body.toString().getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Writes a raw byte payload with an explicit {@code Content-Type} header.
     *
     * @param exchange    active HTTP exchange
     * @param status      HTTP status code
     * @param contentType response media type
     * @param body        response bytes
     * @throws IOException if writing the response fails
     */
    void writeBytes(HttpExchange exchange, int status, String contentType, byte[] body)
            throws IOException {
        exchange.getResponseHeaders().set(HEADER_CONTENT_TYPE, contentType);
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    /**
     * Splits a raw URL path on {@code '/'} and URL-decodes each non-empty path segment so subjects
     * containing encoded slashes round-trip intact.
     *
     * @param rawPath raw URI path
     * @return decoded non-empty path segments
     */
    static List<String> decodeSegments(String rawPath) {
        List<String> segments = new ArrayList<>();
        for (String segment : splitOn(rawPath, '/')) {
            if (!segment.isEmpty()) {
                segments.add(URLDecoder.decode(segment, StandardCharsets.UTF_8));
            }
        }
        return segments;
    }

    /**
     * Parses URL-decoded query parameters from the request URI; the last value wins when a key
     * repeats.
     *
     * @param exchange active HTTP exchange
     * @return ordered decoded query parameter map
     */
    static Map<String, String> queryParams(HttpExchange exchange) {
        Map<String, String> params = new LinkedHashMap<>();
        String raw = exchange.getRequestURI().getRawQuery();
        if (raw == null) {
            return params;
        }
        for (String pair : splitOn(raw, '&')) {
            int equals = pair.indexOf('=');
            String name = equals < 0 ? pair : pair.substring(0, equals);
            String value = equals < 0 ? "" : pair.substring(equals + 1);
            params.put(URLDecoder.decode(name, StandardCharsets.UTF_8),
                    URLDecoder.decode(value, StandardCharsets.UTF_8));
        }
        return params;
    }

    /**
     * Percent-encodes {@code value} as UTF-8 for a response header. The JDK server writes each
     * header character as one byte, which would mangle anything outside Latin-1. Printable ASCII
     * stays as it is, except {@code %} and {@code +}, so {@link URLDecoder} restores the value.
     *
     * @param value header value
     * @return ASCII form without spaces or control characters
     */
    static String encodeHeaderValue(String value) {
        StringBuilder out = new StringBuilder(value.length());
        for (byte octet : value.getBytes(StandardCharsets.UTF_8)) {
            if (octet > ' ' && octet < 0x7F && octet != '%' && octet != '+') {
                out.append((char) octet);
            } else {
                out.append('%').append(HEADER_HEX.toHexDigits(octet));
            }
        }
        return out.toString();
    }

    /**
     * Regex-free literal single-character splitter matching {@code String.split(sep, 0)} semantics:
     * an empty string yields one empty token, trailing empty tokens are discarded, and leading or
     * interior empty tokens are preserved.
     *
     * @param text      input text to split
     * @param separator delimiter character
     * @return split token list
     */
    static List<String> splitOn(String text, char separator) {
        if (text.isEmpty()) {
            return List.of("");
        }
        List<String> tokens = new ArrayList<>();
        int start = 0;
        int next;
        while ((next = text.indexOf(separator, start)) >= 0) {
            tokens.add(text.substring(start, next));
            start = next + 1;
        }
        tokens.add(text.substring(start));
        int end = tokens.size();
        while (end > 0 && tokens.get(end - 1).isEmpty()) {
            end--;
        }
        return tokens.subList(0, end);
    }

    private Caller callerFor(HttpExchange exchange) {
        String presented = exchange.getRequestHeaders().getFirst(HEADER_API_TOKEN);
        if (presented == null) {
            String authorization = exchange.getRequestHeaders().getFirst(HEADER_AUTHORIZATION);
            if (authorization != null
                    && authorization.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
                presented = authorization.substring(BEARER_PREFIX.length()).trim();
            }
        }
        if (presented == null || presented.isBlank()) {
            return null;
        }
        if (MessageDigest.isEqual(
                config.apiToken().getBytes(StandardCharsets.UTF_8),
                presented.getBytes(StandardCharsets.UTF_8))) {
            return Caller.operator();
        }
        return resolver == null ? null : resolver.resolve(presented).orElse(null);
    }

    private static long declaredContentLength(HttpExchange exchange) {
        String contentLength = exchange.getRequestHeaders().getFirst(HEADER_CONTENT_LENGTH);
        if (contentLength == null) {
            return -1;
        }
        try {
            return Long.parseLong(contentLength.trim());
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private byte[] readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            int read;
            while ((read = in.read(buffer)) != -1) {
                if (out.size() + read > config.maxRequestBytes()) {
                    throw new RequestTooLargeException(config.maxRequestBytes());
                }
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        }
    }
}
