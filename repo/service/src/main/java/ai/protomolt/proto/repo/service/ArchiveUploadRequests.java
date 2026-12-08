package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.descriptors.HttpRouteContract;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionHeader;
import ai.protomolt.proto.repo.archive.v1.WriteAttribution;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import com.sun.net.httpserver.HttpExchange;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Parses and validates HTTP route, method, query parameters, and headers for
 * {@link UploadHttpServer#ARCHIVE_UPLOAD_PATH} into an {@link UploadRenditionHeader}
 * and declared positive byte length.
 */
final class ArchiveUploadRequests {

    private static final String PARAM_ACCOUNT_ID = "account_id";
    private static final String HEADER_ACCOUNT_ID = "x-account-id";
    private static final String PARAM_ARCHIVE = "archive";
    private static final String HEADER_ARCHIVE = "x-archive";
    private static final String PARAM_ENTRY_ID = "entry_id";
    private static final String HEADER_ENTRY_ID = "x-entry-id";
    private static final String PARAM_RENDITION = "rendition";
    private static final String HEADER_RENDITION = "x-rendition";
    private static final String PARAM_SUB_KEY = "sub_key";
    private static final String HEADER_SUB_KEY = "x-sub-key";
    private static final String PARAM_SCHEMA_SUBJECT = "schema_subject";
    private static final String HEADER_SCHEMA_SUBJECT = "x-schema-subject";
    private static final String PARAM_MODULE = "module";
    private static final String HEADER_MODULE = "x-module";
    private static final String PARAM_OPERATION_ID = "operation_id";
    private static final String HEADER_OPERATION_ID = "x-operation-id";
    private static final String PARAM_EXPECTED_VERSION = "expected_version";
    private static final String HEADER_EXPECTED_VERSION = "x-expected-version";
    private static final String PARAM_CONTENT_TYPE = "content_type";
    private static final String HEADER_CONTENT_TYPE = "Content-Type";
    private static final String PARAM_EXPECTED_SHA256 = "expected_sha256";
    private static final String HEADER_CONTENT_SHA256 = "X-Content-Sha256";
    private static final String HEADER_CONTENT_LENGTH = "Content-Length";

    private static final String PARAM_FILENAME = "filename";
    private static final String HEADER_FILENAME = "x-filename";
    private static final String PARAM_TITLE = "title";
    private static final String HEADER_TITLE = "x-title";
    private static final String PARAM_SOURCE_URI = "source_uri";
    private static final String HEADER_SOURCE_URI = "x-source-uri";

    private static final String DEFAULT_RENDITION_NAME = "original";
    private static final String DEFAULT_MEDIA_TYPE = "application/octet-stream";

    /** Validated archive upload header and declared positive request body byte length. */
    record ParsedUpload(UploadRenditionHeader header, long contentLength) {
    }

    private ArchiveUploadRequests() {
    }

    /**
     * Validates the exact route path, HTTP method, identity parameters, and {@code Content-Length},
     * building the streaming {@link UploadRenditionHeader} attributed to {@code caller}.
     * Query parameters take precedence over headers when both are supplied.
     */
    static ParsedUpload parse(HttpExchange exchange, HttpRouteContract route, RepositoryCaller caller) {
        String requestPath = exchange.getRequestURI().getPath();
        if (!route.pathTemplate().equals(requestPath)) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_NOT_FOUND, "unknown route " + requestPath);
        }
        if (!route.allowsMethod(exchange.getRequestMethod())) {
            throw ArchiveUploadResponses.methodNotAllowed(exchange, route.allowHeader());
        }

        Map<String, String> query = parseQuery(exchange.getRequestURI().getRawQuery());
        EntryAddress address = parseAddress(exchange, query);
        RenditionDescriptor descriptor = parseRenditionDescriptor(exchange, query);
        String module = identity(exchange, query, PARAM_MODULE, HEADER_MODULE);
        String operationId = identity(exchange, query, PARAM_OPERATION_ID, HEADER_OPERATION_ID);
        long expectedVersion = parseExpectedVersion(
                identity(exchange, query, PARAM_EXPECTED_VERSION, HEADER_EXPECTED_VERSION));
        String declaredSha = identity(exchange, query, PARAM_EXPECTED_SHA256, HEADER_CONTENT_SHA256);

        long contentLength = contentLength(exchange);
        if (contentLength <= 0) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_LENGTH_REQUIRED,
                    "Content-Length must be positive for an archive upload");
        }
        rejectUnsupportedEntryMetadata(exchange, query);

        WriteAttribution.Builder attribution = WriteAttribution.newBuilder()
                .setActor(caller.principalName());
        if (module != null) {
            attribution.setModule(module);
        }
        UploadRenditionHeader.Builder header = UploadRenditionHeader.newBuilder()
                .setAddress(address)
                .setRendition(descriptor)
                .setSizeBytes(contentLength)
                .setExpectedVersion(expectedVersion)
                .setWrittenBy(attribution.build());
        if (declaredSha != null) {
            header.setExpectedSha256(declaredSha);
        }
        if (operationId != null) {
            header.setOperationId(operationId);
        }
        return new ParsedUpload(header.build(), contentLength);
    }

    private static EntryAddress parseAddress(HttpExchange exchange, Map<String, String> query) {
        String accountId = required(
                identity(exchange, query, PARAM_ACCOUNT_ID, HEADER_ACCOUNT_ID), PARAM_ACCOUNT_ID);
        String archive = required(
                identity(exchange, query, PARAM_ARCHIVE, HEADER_ARCHIVE), PARAM_ARCHIVE);
        String entryId = required(
                identity(exchange, query, PARAM_ENTRY_ID, HEADER_ENTRY_ID), PARAM_ENTRY_ID);
        return EntryAddress.newBuilder()
                .setAccountId(accountId)
                .setArchive(archive)
                .setEntryId(entryId)
                .build();
    }

    private static RenditionDescriptor parseRenditionDescriptor(
            HttpExchange exchange, Map<String, String> query) {
        String rendition = identity(exchange, query, PARAM_RENDITION, HEADER_RENDITION);
        String subKey = identity(exchange, query, PARAM_SUB_KEY, HEADER_SUB_KEY);
        String schemaSubject = identity(exchange, query, PARAM_SCHEMA_SUBJECT, HEADER_SCHEMA_SUBJECT);
        String contentType = firstNonBlank(
                query.get(PARAM_CONTENT_TYPE),
                exchange.getRequestHeaders().getFirst(HEADER_CONTENT_TYPE));
        RenditionDescriptor.Builder builder = RenditionDescriptor.newBuilder()
                .setName(rendition == null ? DEFAULT_RENDITION_NAME : rendition)
                .setMediaType(contentType);
        if (subKey != null) {
            builder.setSubKey(subKey);
        }
        if (schemaSubject != null) {
            builder.setSchemaSubject(schemaSubject);
        }
        return builder.build();
    }

    private static void rejectUnsupportedEntryMetadata(HttpExchange exchange, Map<String, String> query) {
        if (identity(exchange, query, PARAM_FILENAME, HEADER_FILENAME) != null
                || identity(exchange, query, PARAM_TITLE, HEADER_TITLE) != null
                || identity(exchange, query, PARAM_SOURCE_URI, HEADER_SOURCE_URI) != null) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_BAD_REQUEST,
                    "filename, title and source_uri are not supported by v2 archive upload; "
                            + "set entry metadata through PutEntry");
        }
    }

    private static long parseExpectedVersion(String raw) {
        if (raw == null || raw.isBlank()) {
            return 0L;
        }
        try {
            long parsed = Long.parseLong(raw.trim());
            if (parsed < 0) {
                throw new NumberFormatException("negative");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_BAD_REQUEST,
                    "expected_version must be a non-negative integer (got \"" + raw + "\")");
        }
    }

    private static long contentLength(HttpExchange exchange) {
        String header = exchange.getRequestHeaders().getFirst(HEADER_CONTENT_LENGTH);
        if (header == null || header.isBlank()) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_LENGTH_REQUIRED,
                    "Content-Length header is required"
                            + " (chunked uploads are not accepted: the store streams with a known length)");
        }
        try {
            long length = Long.parseLong(header.trim());
            if (length < 0) {
                throw new NumberFormatException("negative");
            }
            return length;
        } catch (NumberFormatException e) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_LENGTH_REQUIRED,
                    "Content-Length must be a non-negative byte count (got \"" + header + "\")");
        }
    }

    /** Query parameter wins over the header; either may be absent. */
    private static String identity(
            HttpExchange exchange, Map<String, String> query, String queryName, String headerName) {
        String value = query.get(queryName);
        if (value == null || value.isBlank()) {
            value = exchange.getRequestHeaders().getFirst(headerName);
        }
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static String required(String value, String name) {
        if (value == null) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_BAD_REQUEST,
                    name + " is required (query parameter or header)");
        }
        return value;
    }

    private static String firstNonBlank(String primary, String secondary) {
        if (primary != null && !primary.isBlank()) {
            return primary.trim();
        }
        if (secondary != null && !secondary.isBlank()) {
            return secondary.trim();
        }
        return DEFAULT_MEDIA_TYPE;
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> out = new HashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return out;
        }
        int from = 0;
        while (from <= rawQuery.length()) {
            int amp = rawQuery.indexOf('&', from);
            String pair = amp < 0 ? rawQuery.substring(from) : rawQuery.substring(from, amp);
            int eq = pair.indexOf('=');
            if (eq > 0) {
                out.put(
                        URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8),
                        URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
            }
            if (amp < 0) {
                break;
            }
            from = amp + 1;
        }
        return out;
    }
}
