package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Commit;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeFilter;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.*;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UnknownFieldSet;
import java.sql.DriverManager;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import static org.assertj.core.api.Assertions.*;

/** Administrative catalog reads through real PostgreSQL, without a network admin surface. */
@Testcontainers
class CatalogAdminQueriesIT {
    @Container static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine");
    private static final String INTENT = "0".repeat(64);
    private static final Timestamp TIME = Timestamp.newBuilder().setSeconds(1_800_000_000L).setNanos(123456789).build();
    private static final UnknownFieldSet UNKNOWN = UnknownFieldSet.newBuilder().addField(900,
            UnknownFieldSet.Field.newBuilder().addVarint(42).build()).build();

    @Test void grantPagesAreAccountScopedAndPreserveSnapshotsAndRevocation() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            var expected = new ArrayList<CatalogRecords.Grant>();
            for (String id : List.of("grant-Z", "grant-é", "grant-\uE000", "grant-😀"))
                expected.add(catalog.installGrant(grant("acct", id)));
            catalog.installGrant(grant("other", "foreign"));
            catalog.revokeGrant("grant-é");
            var first = catalog.listGrants("acct", Optional.empty(), 2);
            assertThat(first).extracting(g -> g.grant().getGrantId()).containsExactly("grant-Z", "grant-é");
            assertThat(first.get(1).revoked()).isTrue();
            assertThat(first.getFirst().snapshot()).isEqualTo(expected.getFirst().snapshot());
            assertThat(first.getFirst().grant().getUnknownFields()).isEqualTo(UNKNOWN);
            // A new row before the cursor does not repeat or displace the next page.
            catalog.installGrant(grant("acct", "grant-A"));
            var second = catalog.listGrants("acct", Optional.of("grant-é"), 2);
            assertThat(second).extracting(g -> g.grant().getGrantId()).containsExactly("grant-\uE000", "grant-😀");
            assertThat(catalog.listGrants("acct", Optional.of("grant-😀"), 2)).isEmpty();
            assertThat(catalog.listGrants("missing", Optional.empty(), 2)).isEmpty();
        }
    }

    @Test void credentialPagesUseUnsignedUuidOrderAndKeepIssuerScope() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            UUID lower = UUID.fromString("7fffffff-ffff-ffff-ffff-ffffffffffff");
            UUID upper = UUID.fromString("80000000-0000-0000-0000-000000000000");
            catalog.registerCredential("issuer", upper, "second");
            catalog.registerCredential("issuer", lower, "first");
            catalog.registerCredential("other", lower, "foreign");
            catalog.rotateCredential("issuer", lower);
            catalog.revokeCredential("issuer", upper);
            var first = catalog.listCredentials("issuer", Optional.empty(), 1);
            assertThat(first).containsExactly(new CatalogRecords.ListedCredential(lower,
                    new CatalogRecords.Credential(2, "first", false)));
            assertThat(catalog.listCredentials("issuer", Optional.of(lower), 1)).containsExactly(
                    new CatalogRecords.ListedCredential(upper, new CatalogRecords.Credential(1, "second", true)));
            assertThat(catalog.listCredentials("issuer", Optional.of(upper), 1)).isEmpty();
        }
    }

    @Test void outcomePagesKeepTimestampTiesAndFilterBeforeApplyingLimit() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            reject(catalog, "acct", "reject-é", TIME);
            reject(catalog, "acct", "reject-Z", TIME);
            reject(catalog, "acct", "older", TIME.toBuilder().setSeconds(TIME.getSeconds() - 1).build());
            reject(catalog, "other", "foreign", TIME);
            commit(catalog, "acct", "created", "success", TIME.toBuilder().setSeconds(TIME.getSeconds() + 1).build());
            var unchanged = RecordedOutcome.newBuilder().setUnchanged(Accession.newBuilder()
                    .setAddress(address("acct", "created")).setRevision(1)).setRecordedAt(TIME).build();
            assertThat(catalog.recordUnchanged(address("acct", "created"), "unchanged", INTENT, 1,
                    unchanged, List.of(), Optional.empty())).isInstanceOf(CatalogRecords.Committed.class);

            var first = catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED, Optional.empty(), 1);
            assertThat(first).extracting(o -> o.cursor().operationId()).containsExactly("reject-Z");
            assertThat(first.getFirst().outcome()).isEqualTo(catalog.outcome("acct", "reject-Z").orElseThrow());
            assertThat(first.getFirst().outcome().outcome().getUnknownFields()).isEqualTo(UNKNOWN);
            var next = catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED,
                    Optional.of(first.getFirst().cursor()), 1);
            assertThat(next).extracting(o -> o.cursor().operationId()).containsExactly("reject-é");
            var last = catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED,
                    Optional.of(next.getFirst().cursor()), 1);
            assertThat(last).extracting(o -> o.cursor().operationId()).containsExactly("older");
            assertThat(catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED,
                    Optional.of(last.getFirst().cursor()), 1)).isEmpty();
            assertThat(catalog.listRecentOutcomes("acct", OutcomeFilter.SUCCEEDED, Optional.empty(), 10))
                    .extracting(o -> o.cursor().operationId()).containsExactly("success", "unchanged");
            assertThat(catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.empty(), 10))
                    .extracting(o -> o.cursor().operationId())
                    .containsExactly("success", "reject-Z", "reject-é", "unchanged", "older");
        }
    }

    @Test void outboxSummaryIncludesPurgesAndExcludesOtherAccountsAndRelayedEvents() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            String first = commit(catalog, "acct", "one", "op-one", TIME);
            commit(catalog, "other", "two", "op-two", TIME);
            var summary = catalog.outboxSummary("acct");
            assertThat(summary.pendingCount()).isEqualTo(1);
            assertThat(summary.oldestPendingAt()).isPresent();
            assertThat(summary.pendingAge()).isGreaterThanOrEqualTo(java.time.Duration.ZERO);
            catalog.markAttempt(first);
            assertThat(catalog.outboxSummary("acct").pendingCount()).isEqualTo(1);
            catalog.markRelayed(first);
            var empty = catalog.outboxSummary("acct");
            assertThat(empty.pendingCount()).isZero();
            assertThat(empty.oldestPendingAt()).isEmpty();
            assertThat(empty.pendingAge()).isZero();
            String purge = UUID.randomUUID().toString();
            assertThat(catalog.markPurged(PurgeDocumentRequest.newBuilder().setAddress(address("acct", "one"))
                    .setPurgeId(purge).build(), TIME)).isPresent();
            assertThat(catalog.outboxSummary("acct").pendingCount()).isEqualTo(1);
            catalog.completePurge("acct", purge, TIME);
            assertThat(catalog.outboxSummary("acct").pendingCount()).isEqualTo(2);
            assertThat(catalog.outboxSummary("other").pendingCount()).isEqualTo(1);
            assertThat(catalog.outboxSummary("absent").pendingCount()).isZero();
        }
    }

    @Test void malformedStoredOutcomesAndGrantsAreNotHiddenByListings() throws Exception {
        var config = database();
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password())) {
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_operation_outcomes(account_id,operation_id,intent_sha256,outcome,recorded_at)
                    VALUES ('acct','corrupt',?,decode('ff','hex'),current_timestamp)""")) {
                insert.setString(1, INTENT);
                insert.executeUpdate();
            }
            assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.empty(), 10))
                    .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("does not decode");
            connection.createStatement().execute("""
                    INSERT INTO catalog_writer_grants(grant_id,account_id,issuer,credential_id,
                        snapshot,snapshot_sha256,created_at)
                    VALUES ('bad','acct','issuer','00000000-0000-0000-0000-000000000001',
                        decode('ff','hex'),encode(sha256(decode('ff','hex')),'hex'),current_timestamp)""");
            assertThatThrownBy(() -> catalog.listGrants("acct", Optional.empty(), 10))
                    .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("does not decode");
        }
    }

    @Test void emptyScopesAndUnboundedPageSizesAreRefused() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            for (int limit : new int[]{-1, 0, Catalog.MAX_ADMIN_PAGE_SIZE + 1}) {
                assertThatThrownBy(() -> catalog.listGrants("acct", Optional.empty(), limit))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> catalog.listCredentials("issuer", Optional.empty(), limit))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.empty(), limit))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> catalog.listGrants(" ", Optional.empty(), 1)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.listCredentials("", Optional.empty(), 1)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.listRecentOutcomes("", OutcomeFilter.ALL, Optional.empty(), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.outboxSummary("\t")).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test void additiveMigrationPreservesExistingOutcomeBytesAndReopens() throws Exception {
        var config = database();
        Flyway.configure().dataSource(config.jdbcUrl(), config.username(), config.password())
                .locations("classpath:db/repo-catalog").table(CatalogBaseline.HISTORY_TABLE).target("4").load().migrate();
        var outcome = rejection(TIME);
        try (var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password());
                var insert = connection.prepareStatement("""
                    INSERT INTO catalog_operation_outcomes(account_id,operation_id,intent_sha256,outcome,recorded_at)
                    VALUES ('acct','old',?,?,?)""")) {
            insert.setString(1, INTENT);
            insert.setBytes(2, outcome.toByteArray());
            insert.setTimestamp(3, java.sql.Timestamp.from(Instant.ofEpochSecond(TIME.getSeconds(), TIME.getNanos())));
            insert.executeUpdate();
        }
        for (int reopen = 0; reopen < 2; reopen++) {
            try (var catalog = new PostgresCatalog(config)) {
                assertThat(catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED, Optional.empty(), 1)
                        .getFirst().outcome().outcome().toByteString()).isEqualTo(outcome.toByteString());
            }
        }
    }

    private static WriterGrant grant(String account, String id) {
        return WriterGrant.newBuilder().setGrantId(id).setAccountId(account)
                .setCredential(WriterCredential.newBuilder().setIssuer("issuer").setCredentialId(UUID.randomUUID().toString()))
                .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds")).setAllowCreate(true)
                .setUnknownFields(UNKNOWN).build();
    }

    private static RecordedOutcome rejection(Timestamp time) {
        return RecordedOutcome.newBuilder().setRejection(SaveRejection.getDefaultInstance())
                .setRecordedAt(time).setUnknownFields(UNKNOWN).build();
    }

    private static void reject(Catalog catalog, String account, String operation, Timestamp time) {
        assertThat(catalog.recordRejection(account, operation, INTENT, rejection(time), List.of(), Optional.empty(),
                address(account, "rejected"), true)).isInstanceOf(CatalogRecords.Recorded.class);
    }

    private static NodeAddress address(String account, String document) {
        return NodeAddress.newBuilder().setAccountId(account).setGraphId("intake:" + account)
                .setGraphAddressId("ds").setDocId(document).build();
    }

    private static String commit(Catalog catalog, String account, String document, String operation, Timestamp time) {
        var address = address(account, document);
        var manifest = StoredManifest.newBuilder().setAddress(address).setRevision(1).setOperationId(operation)
                .setIntentSha256(INTENT).setCommittedAt(time)
                .setOwnership(ai.protomolt.proto.repo.v1.OwnershipContext.newBuilder()
                        .setAccountId(account).setDatasourceId("ds")).build();
        var outcome = RecordedOutcome.newBuilder().setAccession(Accession.newBuilder().setAddress(address).setRevision(1))
                .setRecordedAt(time).build();
        var event = DocumentEvent.newBuilder().setEventId(UUID.randomUUID().toString()).setAddress(address).setRevision(1).build();
        assertThat(catalog.commit(new Commit(address, operation, INTENT, ExpectedRevision.newBuilder().setNone(true).build(),
                manifest, outcome, event, List.of(), List.of(), Map.of(), List.of(), Optional.empty(),
                Optional.of(DocumentLookup.getDefaultInstance())))).isInstanceOf(CatalogRecords.Committed.class);
        return event.getEventId();
    }

    private static CatalogConfig database() throws Exception {
        String name = "admin_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
            connection.createStatement().execute("CREATE DATABASE " + name);
        }
        String url = "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/" + name;
        return new CatalogConfig(url, POSTGRES.getUsername(), POSTGRES.getPassword(), 2);
    }
}
