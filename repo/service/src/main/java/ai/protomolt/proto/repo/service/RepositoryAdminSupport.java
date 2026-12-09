package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryResponse;
import ai.protomolt.proto.repo.admin.v1.IntakeGrantScope;
import ai.protomolt.proto.repo.admin.v1.ListedOperationOutcome;
import ai.protomolt.proto.repo.admin.v1.ListedWriterCredential;
import ai.protomolt.proto.repo.admin.v1.ListedWriterGrant;
import ai.protomolt.proto.repo.admin.v1.OperationOutcomeFilter;
import ai.protomolt.proto.repo.admin.v1.StepGrantScope;
import ai.protomolt.proto.repo.admin.v1.WriterCredentialRef;
import ai.protomolt.proto.repo.admin.v1.WriterGrantSpec;
import ai.protomolt.proto.repo.catalog.CatalogAdministration;
import ai.protomolt.proto.repo.catalog.CatalogDataLoss;
import ai.protomolt.proto.repo.catalog.CatalogException;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeCursor;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeFilter;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.AdminCredentialPageToken;
import ai.protomolt.proto.repo.v2.AdminGrantPageToken;
import ai.protomolt.proto.repo.v2.AdminOutcomePageToken;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.StepWriterScope;
import ai.protomolt.proto.repo.v2.WriterCredential;
import ai.protomolt.proto.repo.v2.WriterGrant;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Duration;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Zero-regex input hygiene, binary protobuf cursor codecs, message conversions, and sanitized
 * catalog error translation for {@link RepositoryAdminGrpcService}. Untrusted request values are
 * never echoed in validation or storage error messages so accidental credential paste-ins cannot
 * leak into responses or logs.
 */
final class RepositoryAdminSupport {

    static final int DEFAULT_PAGE_SIZE = 50;
    private static final int TOKEN_VERSION = 1;
    private static final int MAX_PAGE_TOKEN_LENGTH = 8192;
    private static final int MAX_ID_LENGTH = 200;
    private static final int MAX_ISSUER_LENGTH = 128;
    private static final int MAX_TYPE_URL_LENGTH = 4096;
    private static final Instant MIN_POSTGRES_INSTANT = Instant.parse("-4713-11-24T00:00:00Z");
    private static final Instant MAX_POSTGRES_INSTANT =
            Instant.parse("+294276-12-31T23:59:59.999999Z");

    private static final Logger LOG = LoggerFactory.getLogger(RepositoryAdminSupport.class);

    private RepositoryAdminSupport() {}

    static void requireKnownFields(Message message) {
        if (!known(message)) {
            throw invalidArgument("Request contains unknown protobuf fields");
        }
    }

    static int effectivePageSize(int requested) {
        if (requested == 0) {
            return DEFAULT_PAGE_SIZE;
        }
        if (requested < 0 || requested > CatalogAdministration.MAX_ADMIN_PAGE_SIZE) {
            throw invalidArgument(
                    "page_size must be between 1 and " + CatalogAdministration.MAX_ADMIN_PAGE_SIZE);
        }
        return requested;
    }

    static String requireAccountId(String accountId) {
        return requireCleanText(accountId, "account_id", MAX_ID_LENGTH, false);
    }

    static String requireGrantId(String grantId) {
        return requireCleanText(grantId, "grant_id", MAX_ID_LENGTH, false);
    }

    static String requireIssuer(String issuer) {
        return requireCleanText(issuer, "issuer", MAX_ISSUER_LENGTH, true);
    }

    static String requirePrincipal(String principal) {
        return requireCleanText(principal, "principal", MAX_ID_LENGTH, true);
    }

    static UUID parseCanonicalUuid(String raw, String fieldName) {
        if (raw == null || raw.length() != 36) {
            throw invalidArgument("Field " + fieldName + " must be a canonical 36-character UUID");
        }
        for (int i = 0; i < 36; i++) {
            char c = raw.charAt(i);
            boolean hyphenPos = i == 8 || i == 13 || i == 18 || i == 23;
            if (hyphenPos) {
                if (c != '-') {
                    throw invalidArgument("Field " + fieldName + " must be a canonical UUID");
                }
            } else if (!isHexDigit(c)) {
                throw invalidArgument("Field " + fieldName + " must be a canonical UUID");
            }
        }
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException invalid) {
            throw invalidArgument("Field " + fieldName + " must be a canonical UUID");
        }
    }

    static Optional<String> decodeGrantCursor(String pageToken, String accountId) {
        if (pageToken == null || pageToken.isEmpty()) {
            return Optional.empty();
        }
        AdminGrantPageToken parsed;
        try {
            parsed = AdminGrantPageToken.parseFrom(decodeBase64Url(pageToken));
        } catch (InvalidProtocolBufferException invalid) {
            throw invalidArgument("Malformed page_token");
        }
        if (parsed.getVersion() != TOKEN_VERSION
                || !parsed.getUnknownFields().asMap().isEmpty()
                || !parsed.getAccountId().equals(accountId)
                || parsed.getAfterGrantId().isEmpty()) {
            throw invalidArgument("Invalid page_token for grant listing");
        }
        requireUnicodeWithoutNul(parsed.getAfterGrantId(), "page_token");
        return Optional.of(parsed.getAfterGrantId());
    }

    static String encodeGrantCursor(String accountId, String afterGrantId) {
        AdminGrantPageToken token = AdminGrantPageToken.newBuilder()
                .setVersion(TOKEN_VERSION)
                .setAccountId(accountId)
                .setAfterGrantId(afterGrantId)
                .build();
        return encodeBase64Url(token.toByteArray());
    }

    static Optional<UUID> decodeCredentialCursor(String pageToken, String issuer) {
        if (pageToken == null || pageToken.isEmpty()) {
            return Optional.empty();
        }
        AdminCredentialPageToken parsed;
        try {
            parsed = AdminCredentialPageToken.parseFrom(decodeBase64Url(pageToken));
        } catch (InvalidProtocolBufferException invalid) {
            throw invalidArgument("Malformed page_token");
        }
        if (parsed.getVersion() != TOKEN_VERSION
                || !parsed.getUnknownFields().asMap().isEmpty()
                || !parsed.getIssuer().equals(issuer)
                || parsed.getAfterCredentialId().isEmpty()) {
            throw invalidArgument("Invalid page_token for credential listing");
        }
        return Optional.of(parseCanonicalUuid(parsed.getAfterCredentialId(), "page_token"));
    }

    static String encodeCredentialCursor(String issuer, UUID afterCredentialId) {
        AdminCredentialPageToken token = AdminCredentialPageToken.newBuilder()
                .setVersion(TOKEN_VERSION)
                .setIssuer(issuer)
                .setAfterCredentialId(afterCredentialId.toString())
                .build();
        return encodeBase64Url(token.toByteArray());
    }

    static OutcomeFilter toCatalogOutcomeFilter(OperationOutcomeFilter wireFilter) {
        return switch (wireFilter) {
            case OPERATION_OUTCOME_FILTER_UNSPECIFIED, OPERATION_OUTCOME_FILTER_ALL ->
                    OutcomeFilter.ALL;
            case OPERATION_OUTCOME_FILTER_REJECTED -> OutcomeFilter.REJECTED;
            case OPERATION_OUTCOME_FILTER_SUCCEEDED -> OutcomeFilter.SUCCEEDED;
            case UNRECOGNIZED -> throw invalidArgument("Unknown operation outcome filter");
        };
    }

    static int normalizedFilterOrdinal(OperationOutcomeFilter wireFilter) {
        return wireFilter == OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_UNSPECIFIED
                ? OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_ALL_VALUE
                : wireFilter.getNumber();
    }

    static Optional<OutcomeCursor> decodeOutcomeCursor(
            String pageToken, String accountId, int normalizedFilter) {
        if (pageToken == null || pageToken.isEmpty()) {
            return Optional.empty();
        }
        AdminOutcomePageToken parsed;
        try {
            parsed = AdminOutcomePageToken.parseFrom(decodeBase64Url(pageToken));
        } catch (InvalidProtocolBufferException invalid) {
            throw invalidArgument("Malformed page_token");
        }
        if (parsed.getVersion() != TOKEN_VERSION
                || !parsed.getUnknownFields().asMap().isEmpty()
                || !parsed.getAccountId().equals(accountId)
                || parsed.getFilter() != normalizedFilter
                || !parsed.hasAfterRecordedAt()
                || parsed.getAfterOperationId().isEmpty()) {
            throw invalidArgument("Invalid page_token for operation outcome listing");
        }
        Timestamp ts = parsed.getAfterRecordedAt();
        if (!Timestamps.isValid(ts) || ts.getNanos() % 1000 != 0) {
            throw invalidArgument("Invalid page_token timestamp precision");
        }
        Instant recordedAt = Instant.ofEpochSecond(ts.getSeconds(), ts.getNanos());
        if (recordedAt.isBefore(MIN_POSTGRES_INSTANT) || recordedAt.isAfter(MAX_POSTGRES_INSTANT)) {
            throw invalidArgument("Invalid page_token timestamp range");
        }
        requireUnicodeWithoutNul(parsed.getAfterOperationId(), "page_token");
        return Optional.of(new OutcomeCursor(recordedAt, parsed.getAfterOperationId()));
    }

    static String encodeOutcomeCursor(
            String accountId, int normalizedFilter, OutcomeCursor cursor) {
        AdminOutcomePageToken token = AdminOutcomePageToken.newBuilder()
                .setVersion(TOKEN_VERSION)
                .setAccountId(accountId)
                .setFilter(normalizedFilter)
                .setAfterRecordedAt(toProtoTimestamp(cursor.recordedAt()))
                .setAfterOperationId(cursor.operationId())
                .build();
        return encodeBase64Url(token.toByteArray());
    }

    static WriterGrant toCatalogGrant(WriterGrantSpec spec) {
        if (spec == null || !spec.hasCredential()) {
            throw invalidArgument("grant and grant.credential are required");
        }
        String grantId = requireGrantId(spec.getGrantId());
        String accountId = requireAccountId(spec.getAccountId());
        String issuer = requireIssuer(spec.getCredential().getIssuer());
        UUID credentialUuid =
                parseCanonicalUuid(spec.getCredential().getCredentialId(), "grant.credential.credential_id");
        WriterGrant.Builder builder = WriterGrant.newBuilder()
                .setGrantId(grantId)
                .setAccountId(accountId)
                .setCredential(WriterCredential.newBuilder()
                        .setIssuer(issuer)
                        .setCredentialId(credentialUuid.toString()))
                .setAllowCreate(spec.getAllowCreate());
        switch (spec.getScopeCase()) {
            case INTAKE -> {
                if (spec.getOpaqueTypeUrlsCount() > 0) {
                    throw invalidArgument("Intake writer grants cannot authorize opaque_type_urls");
                }
                IntakeGrantScope intake = spec.getIntake();
                IntakeOrigin.Builder origin = IntakeOrigin.newBuilder()
                        .setDatasourceId(requireCleanText(
                                intake.getDatasourceId(), "grant.intake.datasource_id", MAX_ID_LENGTH, false));
                if (intake.hasConnectorId()) {
                    origin.setConnectorId(requireCleanText(
                            intake.getConnectorId(), "grant.intake.connector_id", MAX_ID_LENGTH, false));
                }
                builder.setIntake(origin);
            }
            case STEP -> {
                StepGrantScope step = spec.getStep();
                StepWriterScope.Builder stepScope = StepWriterScope.newBuilder()
                        .setModuleId(requireCleanText(
                                step.getModuleId(), "grant.step.module_id", MAX_ID_LENGTH, false));
                if (step.hasNodeId()) {
                    stepScope.setNodeId(requireCleanText(
                            step.getNodeId(), "grant.step.node_id", MAX_ID_LENGTH, false));
                }
                builder.setStep(stepScope);
                Set<String> seenTypes = new HashSet<>();
                for (String typeUrl : spec.getOpaqueTypeUrlsList()) {
                    String checked = requireCleanText(
                            typeUrl, "grant.opaque_type_urls", MAX_TYPE_URL_LENGTH, true);
                    if (!seenTypes.add(checked)) {
                        throw invalidArgument("Duplicate entry in grant.opaque_type_urls");
                    }
                    builder.addOpaqueTypeUrls(checked);
                }
            }
            case SCOPE_NOT_SET -> throw invalidArgument("Writer grant must specify intake or step scope");
        }
        return builder.build();
    }

    static ListedWriterGrant toListedGrant(CatalogRecords.Grant stored) {
        WriterGrant raw = stored.grant();
        WriterGrantSpec.Builder spec = WriterGrantSpec.newBuilder()
                .setGrantId(raw.getGrantId())
                .setAccountId(raw.getAccountId())
                .setCredential(WriterCredentialRef.newBuilder()
                        .setIssuer(raw.getCredential().getIssuer())
                        .setCredentialId(raw.getCredential().getCredentialId()))
                .setAllowCreate(raw.getAllowCreate())
                .addAllOpaqueTypeUrls(raw.getOpaqueTypeUrlsList());
        if (raw.hasIntake()) {
            IntakeGrantScope.Builder intake = IntakeGrantScope.newBuilder()
                    .setDatasourceId(raw.getIntake().getDatasourceId());
            if (raw.getIntake().hasConnectorId()) {
                intake.setConnectorId(raw.getIntake().getConnectorId());
            }
            spec.setIntake(intake);
        } else if (raw.hasStep()) {
            StepGrantScope.Builder step = StepGrantScope.newBuilder()
                    .setModuleId(raw.getStep().getModuleId());
            if (raw.getStep().hasNodeId()) {
                step.setNodeId(raw.getStep().getNodeId());
            }
            spec.setStep(step);
        }
        return ListedWriterGrant.newBuilder()
                .setGrant(spec)
                .setSnapshotSha256(stored.snapshotSha256())
                .setRevoked(stored.revoked())
                .build();
    }

    static ListedWriterCredential toListedCredential(
            String issuer, UUID credentialId, CatalogRecords.Credential credential) {
        return ListedWriterCredential.newBuilder()
                .setIssuer(issuer)
                .setCredentialId(credentialId.toString())
                .setGeneration(credential.generation())
                .setPrincipal(credential.principal())
                .setRevoked(credential.revoked())
                .build();
    }

    static ListedOperationOutcome toListedOutcome(
            String accountId, CatalogRecords.ListedOutcome row) {
        CatalogRecords.Outcome stored = row.outcome();
        RecordedOutcome recorded = stored.outcome();
        ListedOperationOutcome.Builder builder = ListedOperationOutcome.newBuilder()
                .setAccountId(accountId)
                .setOperationId(row.cursor().operationId())
                .setIntentSha256(stored.intentSha256())
                .setOutcome(recorded)
                .setRecordedAt(toProtoTimestamp(row.cursor().recordedAt()));
        if (recorded.hasAccession()) {
            Accession acc = recorded.getAccession();
            builder.setTargetAddress(acc.getAddress())
                    .setTargetCreate(acc.getPreviousRevision() == 0);
        } else if (recorded.hasUnchanged()) {
            builder.setTargetAddress(recorded.getUnchanged().getAddress())
                    .setTargetCreate(false);
        } else {
            stored.rejectionAccess().ifPresent(access -> builder
                    .setTargetAddress(access.address())
                    .setTargetCreate(access.create()));
        }
        return builder.build();
    }

    static GetOutboxSummaryResponse toOutboxSummaryResponse(
            String accountId, CatalogRecords.OutboxSummary summary) {
        java.time.Duration lag = summary.pendingAge();
        GetOutboxSummaryResponse.Builder builder = GetOutboxSummaryResponse.newBuilder()
                .setAccountId(accountId)
                .setPendingCount(summary.pendingCount())
                .setObservedAt(toProtoTimestamp(summary.observedAt()))
                .setRelayLag(Duration.newBuilder()
                        .setSeconds(lag.getSeconds())
                        .setNanos(lag.getNano()));
        summary.oldestPendingAt().ifPresent(oldest -> builder.setOldestPendingAt(toProtoTimestamp(oldest)));
        return builder.build();
    }

    static StatusRuntimeException mapFailure(Throwable failure, String duplicateMessage) {
        if (failure instanceof StatusRuntimeException statusRuntime) {
            return statusRuntime;
        }
        if (failure instanceof CatalogDataLoss) {
            return Status.DATA_LOSS
                    .withDescription("Stored catalog record failed integrity verification")
                    .asRuntimeException();
        }
        if (failure instanceof IllegalArgumentException) {
            return Status.INVALID_ARGUMENT
                    .withDescription("Invalid repository administration request")
                    .asRuntimeException();
        }
        if (failure instanceof CatalogException catalogFailure) {
            if (catalogFailure.unavailable()) {
                return Status.UNAVAILABLE
                        .withDescription("Repository catalog is unavailable")
                        .asRuntimeException();
            }
            String sqlState = findSqlState(catalogFailure);
            if ("23505".equals(sqlState)) {
                return Status.ALREADY_EXISTS.withDescription(duplicateMessage).asRuntimeException();
            }
            if ("P0001".equals(sqlState)) {
                return Status.FAILED_PRECONDITION
                        .withDescription("Catalog state transition refused")
                        .asRuntimeException();
            }
            if ("22001".equals(sqlState) || "23514".equals(sqlState)) {
                return Status.INVALID_ARGUMENT
                        .withDescription("Request violates catalog constraints")
                        .asRuntimeException();
            }
        }
        LOG.error("Repository administration catalog call failed ({})", failure.getClass().getSimpleName());
        return Status.INTERNAL
                .withDescription("Repository catalog operation failed")
                .asRuntimeException();
    }

    static StatusRuntimeException invalidArgument(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }

    private static Timestamp toProtoTimestamp(Instant instant) {
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }

    private static String requireCleanText(
            String value, String fieldName, int maxLength, boolean forbidControlChars) {
        if (value == null || value.isEmpty() || value.length() > maxLength || value.isBlank()) {
            throw invalidArgument("Field " + fieldName + " must be nonblank and within length bounds");
        }
        requireUnicodeWithoutNul(value, fieldName);
        if (forbidControlChars) {
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c <= 0x1F || (c >= 0x7F && c <= 0x9F)) {
                    throw invalidArgument("Field " + fieldName + " must not contain control characters");
                }
            }
        }
        String lower = value.stripLeading().toLowerCase(Locale.ROOT);
        if (lower.startsWith("bearer ") || lower.startsWith("basic ")) {
            throw invalidArgument(
                    "Field " + fieldName + " must not contain authorization header material");
        }
        return value;
    }

    private static void requireUnicodeWithoutNul(String value, String fieldName) {
        if (value.indexOf('\0') >= 0) {
            throw invalidArgument("Field " + fieldName + " must not contain NUL");
        }
        for (int i = 0; i < value.length(); ) {
            int cp = value.codePointAt(i);
            if (cp >= Character.MIN_SURROGATE && cp <= Character.MAX_SURROGATE) {
                throw invalidArgument("Field " + fieldName + " must contain well-formed Unicode");
            }
            i += Character.charCount(cp);
        }
    }

    private static byte[] decodeBase64Url(String raw) {
        if (raw.length() > MAX_PAGE_TOKEN_LENGTH) {
            throw invalidArgument("page_token exceeds maximum length");
        }
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            boolean valid = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '-'
                    || c == '_';
            if (!valid) {
                throw invalidArgument("Malformed page_token");
            }
        }
        final byte[] decoded;
        try {
            decoded = Base64.getUrlDecoder().decode(raw);
        } catch (IllegalArgumentException badBase64) {
            throw invalidArgument("Malformed page_token");
        }
        if (decoded.length == 0 || !encodeBase64Url(decoded).equals(raw)) {
            throw invalidArgument("Malformed page_token");
        }
        return decoded;
    }

    private static String encodeBase64Url(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static boolean isHexDigit(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    }

    private static boolean known(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            return false;
        }
        for (var entry : message.getAllFields().entrySet()) {
            if (entry.getKey().getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            Object value = entry.getValue();
            if (value instanceof Message nested && !known(nested)) {
                return false;
            } else if (value instanceof List<?> list) {
                for (Object element : list) {
                    if (element instanceof Message nested && !known(nested)) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private static String findSqlState(Throwable failure) {
        for (Throwable cursor = failure; cursor != null; cursor = cursor.getCause()) {
            if (cursor instanceof SQLException sqlException) {
                return sqlException.getSQLState();
            }
        }
        return null;
    }
}
