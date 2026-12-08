package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryRequest;
import ai.protomolt.proto.repo.admin.v1.OperationOutcomeFilter;
import ai.protomolt.proto.repo.catalog.CatalogDataLoss;
import ai.protomolt.proto.repo.catalog.CatalogException;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeCursor;
import ai.protomolt.proto.repo.v2.AdminGrantPageToken;
import ai.protomolt.proto.repo.v2.AdminOutcomePageToken;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Unit checks for {@link RepositoryAdminSupport}: cursor encoding and scope binding, strict
 * canonical UUID checks, secret-hygiene refusal without echoing untrusted values, unknown field
 * rejection, and sanitized catalog exception translation.
 */
class RepositoryAdminSupportTest {

    @Test
    void grantCredentialAndOutcomeCursorsRoundTripAndRejectScopeOrFilterTampering() {
        String grantToken = RepositoryAdminSupport.encodeGrantCursor("acct-a", "grant-42");
        assertThat(RepositoryAdminSupport.decodeGrantCursor(grantToken, "acct-a"))
                .contains("grant-42");
        assertInvalidArgument(() -> RepositoryAdminSupport.decodeGrantCursor(grantToken, "acct-b"));

        UUID credId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        String credToken = RepositoryAdminSupport.encodeCredentialCursor("issuer-a", credId);
        assertThat(RepositoryAdminSupport.decodeCredentialCursor(credToken, "issuer-a"))
                .contains(credId);
        assertInvalidArgument(
                () -> RepositoryAdminSupport.decodeCredentialCursor(credToken, "issuer-b"));

        Instant recordedAt = Instant.ofEpochSecond(1_760_000_000L, 654_000);
        OutcomeCursor cursor = new OutcomeCursor(recordedAt, "op-77");
        int filterAll = RepositoryAdminSupport.normalizedFilterOrdinal(
                OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_UNSPECIFIED);
        int filterRejected = RepositoryAdminSupport.normalizedFilterOrdinal(
                OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_REJECTED);
        String outcomeToken =
                RepositoryAdminSupport.encodeOutcomeCursor("acct-a", filterRejected, cursor);
        assertThat(RepositoryAdminSupport.decodeOutcomeCursor(
                        outcomeToken, "acct-a", filterRejected))
                .contains(cursor);
        assertInvalidArgument(
                () -> RepositoryAdminSupport.decodeOutcomeCursor(outcomeToken, "acct-b", filterRejected));
        assertInvalidArgument(
                () -> RepositoryAdminSupport.decodeOutcomeCursor(outcomeToken, "acct-a", filterAll));

        // Sub-microsecond timestamps and unknown token versions are rejected.
        String subMicroToken = Base64.getUrlEncoder().withoutPadding().encodeToString(
                AdminOutcomePageToken.newBuilder()
                        .setVersion(1)
                        .setAccountId("acct-a")
                        .setFilter(filterAll)
                        .setAfterRecordedAt(
                                Timestamp.newBuilder().setSeconds(1_760_000_000L).setNanos(123))
                        .setAfterOperationId("op-1")
                        .build()
                        .toByteArray());
        assertInvalidArgument(
                () -> RepositoryAdminSupport.decodeOutcomeCursor(subMicroToken, "acct-a", filterAll));

        String wrongVersionToken = Base64.getUrlEncoder().withoutPadding().encodeToString(
                AdminGrantPageToken.newBuilder()
                        .setVersion(99)
                        .setAccountId("acct-a")
                        .setAfterGrantId("g-1")
                        .build()
                        .toByteArray());
        assertInvalidArgument(
                () -> RepositoryAdminSupport.decodeGrantCursor(wrongVersionToken, "acct-a"));
    }

    @Test
    void secretHygieneAndIdentifierChecksNeverEchoUntrustedValues() {
        String syntheticSecret = "super-secret-bearer-material-98765";
        for (Runnable probe : List.<Runnable>of(
                () -> RepositoryAdminSupport.requirePrincipal("Bearer " + syntheticSecret),
                () -> RepositoryAdminSupport.requireIssuer("Basic " + syntheticSecret),
                () -> RepositoryAdminSupport.requireIssuer("issuer\u0007" + syntheticSecret),
                () -> RepositoryAdminSupport.parseCanonicalUuid(syntheticSecret, "credential_id"),
                () -> RepositoryAdminSupport.parseCanonicalUuid("1-1-1-1-1", "credential_id"),
                () -> RepositoryAdminSupport.decodeGrantCursor(syntheticSecret, "acct-a"))) {
            assertThatThrownBy(probe::run)
                    .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                        assertThat(failure.getStatus().getCode())
                                .isEqualTo(Status.Code.INVALID_ARGUMENT);
                        assertThat(failure.getStatus().getDescription())
                                .doesNotContain(syntheticSecret);
                    });
        }
    }

    @Test
    void unknownProtobufFieldsAreRefused() {
        GetOutboxSummaryRequest withUnknown = GetOutboxSummaryRequest.newBuilder()
                .setAccountId("acct-a")
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(777, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
                        .build())
                .build();
        assertInvalidArgument(() -> RepositoryAdminSupport.requireKnownFields(withUnknown));
    }

    @Test
    void catalogFailuresMapToSanitizedStatusesWithoutLeakingDatabaseDetails() {
        String sensitiveSqlDetail = "jdbc:postgresql://db.internal:5432/repo?password=topsecret";
        assertThat(RepositoryAdminSupport.mapFailure(
                        new CatalogDataLoss(sensitiveSqlDetail), "dup").getStatus())
                .satisfies(status -> {
                    assertThat(status.getCode()).isEqualTo(Status.Code.DATA_LOSS);
                    assertThat(status.getDescription()).doesNotContain("topsecret", "jdbc:");
                });

        CatalogException unavailable = new CatalogException(
                "query failed", new SQLTransientConnectionException(sensitiveSqlDetail, "08001"), true);
        assertThat(RepositoryAdminSupport.mapFailure(unavailable, "dup").getStatus())
                .satisfies(status -> {
                    assertThat(status.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
                    assertThat(status.getDescription()).doesNotContain("topsecret", "jdbc:");
                });

        CatalogException duplicate = new CatalogException(
                "insert failed", new SQLException(sensitiveSqlDetail, "23505"), false);
        assertThat(RepositoryAdminSupport.mapFailure(duplicate, "Grant already exists").getStatus())
                .satisfies(status -> {
                    assertThat(status.getCode()).isEqualTo(Status.Code.ALREADY_EXISTS);
                    assertThat(status.getDescription()).isEqualTo("Grant already exists");
                });

        CatalogException trigger = new CatalogException(
                "rotate failed", new SQLException(sensitiveSqlDetail, "P0001"), false);
        assertThat(RepositoryAdminSupport.mapFailure(trigger, "dup").getStatus().getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
    }

    private static void assertInvalidArgument(Runnable call) {
        assertThatThrownBy(call::run)
                .isInstanceOfSatisfying(
                        StatusRuntimeException.class,
                        failure -> assertThat(failure.getStatus().getCode())
                                .isEqualTo(Status.Code.INVALID_ARGUMENT));
    }
}
