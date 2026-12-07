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
    @Container static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");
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
            UUID min = UUID.fromString("00000000-0000-0000-0000-000000000001");
            UUID lower = UUID.fromString("7fffffff-ffff-ffff-ffff-ffffffffffff");
            UUID upper = UUID.fromString("80000000-0000-0000-0000-000000000000");
            UUID max = UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff");
            catalog.registerCredential("issuer", upper, "third");
            catalog.registerCredential("issuer", min, "first");
            catalog.registerCredential("issuer", max, "fourth");
            catalog.registerCredential("issuer", lower, "second");
            catalog.registerCredential("other", lower, "foreign");
            catalog.rotateCredential("issuer", lower);
            catalog.revokeCredential("issuer", upper);
            var first = catalog.listCredentials("issuer", Optional.empty(), 2);
            assertThat(first).containsExactly(
                    new CatalogRecords.ListedCredential(min, new CatalogRecords.Credential(1, "first", false)),
                    new CatalogRecords.ListedCredential(lower, new CatalogRecords.Credential(2, "second", false)));
            var second = catalog.listCredentials("issuer", Optional.of(lower), 2);
            assertThat(second).containsExactly(
                    new CatalogRecords.ListedCredential(upper, new CatalogRecords.Credential(1, "third", true)),
                    new CatalogRecords.ListedCredential(max, new CatalogRecords.Credential(1, "fourth", false)));
            assertThat(catalog.listCredentials("issuer", Optional.of(max), 2)).isEmpty();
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

    @Test void deepOutcomePagesSeekAcrossTimestampTiesForEveryFilter() throws Exception {
        var config = database();
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password())) {
            commit(catalog, "acct", "doc", "original", TIME);
            try (var seed = connection.prepareStatement("""
                    INSERT INTO catalog_operation_outcomes(account_id, operation_id, intent_sha256, recorded_at,
                        document_id, revision, outcome)
                    SELECT 'acct', lpad(i::text, 6, '0'), o.intent_sha256,
                        timestamptz '2000-01-01 00:00:00+00' + ((i - 1) / 50000) * interval '1 second',
                        CASE WHEN i % 17 = 0 THEN o.document_id END,
                        CASE WHEN i % 17 = 0 THEN o.revision END,
                        CASE WHEN i % 17 = 0 THEN o.outcome ELSE ? END
                    FROM generate_series(1, 150000) i CROSS JOIN catalog_operation_outcomes o
                    WHERE o.account_id = 'acct' AND o.operation_id = 'original'""")) {
                seed.setBytes(1, rejection(TIME).toByteArray());
                seed.executeUpdate();
            }
            try (var analyze = connection.createStatement()) {
                analyze.execute("ANALYZE catalog_operation_outcomes");
            }
            Instant time = Instant.parse("2000-01-01T00:00:01Z");
            var cursor = new CatalogRecords.OutcomeCursor(time, "099993");
            int limit = 8;
            for (var filter : OutcomeFilter.values()) {
                var page = catalog.listRecentOutcomes("acct", filter, Optional.of(cursor), limit);
                List<String> expected = switch (filter) {
                    case ALL -> List.of("099994", "099995", "099996", "099997", "099998", "099999", "100000", "000001");
                    case REJECTED -> List.of("099995", "099996", "099997", "099998", "099999", "100000", "000001", "000002");
                    case SUCCEEDED -> List.of("099994", "000017", "000034", "000051", "000068", "000085", "000102", "000119");
                };
                assertThat(page).extracting(row -> row.cursor().operationId()).containsExactlyElementsOf(expected);

                // Both boundaries must be index conditions, even deep inside a 50,000-row tie.
                var indexConditions = new ArrayList<String>();
                try (var explain = connection.prepareStatement("EXPLAIN (ANALYZE, TIMING OFF) "
                        + PostgresCatalogAdminQueries.outcomePageSql(filter, true))) {
                    explain.setString(1, "acct");
                    explain.setString(2, time.toString());
                    explain.setString(3, cursor.operationId());
                    explain.setInt(4, limit);
                    explain.setString(5, time.toString());
                    explain.setInt(6, limit);
                    explain.setInt(7, limit);
                    try (var rows = explain.executeQuery()) {
                        while (rows.next()) {
                            String line = rows.getString(1);
                            if (line.contains("Index Cond:")) indexConditions.add(line);
                            String removed = "Rows Removed by Filter: ";
                            if (line.stripLeading().startsWith(removed)) {
                                long discarded = Long.parseLong(line.strip().substring(removed.length()));
                                assertThat(discarded).as("%s rows discarded by a filter", filter).isLessThanOrEqualTo(limit);
                            }
                        }
                    }
                }
                assertThat(indexConditions).as("%s tie seek", filter)
                        .anyMatch(line -> line.contains("recorded_at =") && line.contains("operation_id") && line.contains(">"));
                assertThat(indexConditions).as("%s older seek", filter).anyMatch(line -> line.contains("recorded_at <"));
            }
        }
    }

    @Test void returnedCursorsPageAcrossBothFinitePostgresTimestampLimits() throws Exception {
        var config = database();
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password());
                var insert = connection.prepareStatement("""
                        INSERT INTO catalog_operation_outcomes(account_id, operation_id, intent_sha256, outcome, recorded_at)
                        VALUES ('acct', ?, ?, ?, ?::timestamptz)""")) {
            for (String time : List.of("294276-12-31 23:59:59.999999+00", "4714-11-24 00:00:00+00 BC")) {
                for (String id : List.of("a", "b")) {
                    insert.setString(1, time + id);
                    insert.setString(2, INTENT);
                    insert.setBytes(3, rejection(TIME).toByteArray());
                    insert.setString(4, time);
                    insert.executeUpdate();
                }
            }
            Optional<CatalogRecords.OutcomeCursor> after = Optional.empty();
            for (Instant time : List.of(Instant.parse("+294276-12-31T23:59:59.999999Z"),
                    Instant.parse("-4713-11-24T00:00:00Z"))) {
                for (String suffix : List.of("a", "b")) {
                    var page = catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED, after, 1);
                    assertThat(page).hasSize(1);
                    var cursor = page.getFirst().cursor();
                    assertThat(cursor.recordedAt()).isEqualTo(time);
                    assertThat(cursor.operationId()).endsWith(suffix);
                    after = Optional.of(cursor);
                }
            }
            assertThat(catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED, after, 1)).isEmpty();
            for (String infinity : List.of("infinity", "-infinity")) {
                insert.setString(1, infinity);
                insert.setString(4, infinity);
                insert.executeUpdate();
                Optional<CatalogRecords.OutcomeCursor> previous = infinity.equals("infinity") ? Optional.empty() : after;
                assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED, previous, 1))
                        .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("finite");
            }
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

    @Test void malformedTextIsRefusedBeforeOpeningAnAdministrativeRead() throws Exception {
        var catalog = new PostgresCatalog(database());
        catalog.close();
        CatalogAdministration administration = catalog;
        for (String malformed : List.of("\uD800", "\uDC00", "a\uD800b", "a\uDC00b")) {
            assertThatThrownBy(() -> administration.listCredentials(malformed, Optional.empty(), 1))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("well-formed Unicode");
            assertThatThrownBy(() -> administration.outboxSummary(malformed))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("well-formed Unicode");
            assertThatThrownBy(() -> administration.listGrants(malformed, Optional.empty(), 1))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("well-formed Unicode");
            assertThatThrownBy(() -> administration.listGrants("acct", Optional.of(malformed), 1))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("well-formed Unicode");
            assertThatThrownBy(() -> administration.listRecentOutcomes(malformed, OutcomeFilter.ALL, Optional.empty(), 1))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("well-formed Unicode");
            assertThatThrownBy(() -> new CatalogRecords.OutcomeCursor(Instant.EPOCH, malformed))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("well-formed Unicode");
        }
    }

    @Test void supplementaryCharactersRoundTripInScopesAndContinuationKeys() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            CatalogAdministration administration = catalog;
            String scope = "north-😀";
            UUID id = UUID.randomUUID();
            catalog.registerCredential(scope, id, "operator");
            assertThat(administration.listCredentials(scope, Optional.empty(), 1))
                    .extracting(CatalogRecords.ListedCredential::credentialId).containsExactly(id);
            assertThat(administration.listCredentials("north-?", Optional.empty(), 1)).isEmpty();

            reject(catalog, scope, "op-😀", TIME);
            reject(catalog, scope, "op-😁", TIME);
            var first = administration.listRecentOutcomes(scope, OutcomeFilter.REJECTED, Optional.empty(), 1);
            assertThat(first).extracting(row -> row.cursor().operationId()).containsExactly("op-😀");
            var second = administration.listRecentOutcomes(scope, OutcomeFilter.REJECTED,
                    Optional.of(first.getFirst().cursor()), 1);
            assertThat(second).extracting(row -> row.cursor().operationId()).containsExactly("op-😁");
        }
    }

    @Test void storedWhitespaceKeysContinueGrantAndOutcomePages() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            var keys = List.of("\t", "a", "\u2003", "😀");
            for (String key : keys) {
                catalog.installGrant(grant("acct", key));
                reject(catalog, "acct", key, TIME);
            }

            Optional<String> afterGrant = Optional.empty();
            Optional<CatalogRecords.OutcomeCursor> afterOutcome = Optional.empty();
            for (String expected : keys) {
                var grants = catalog.listGrants("acct", afterGrant, 1);
                assertThat(grants).extracting(row -> row.grant().getGrantId()).containsExactly(expected);
                afterGrant = Optional.of(grants.getFirst().grant().getGrantId());

                var outcomes = catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, afterOutcome, 1);
                assertThat(outcomes).extracting(row -> row.cursor().operationId()).containsExactly(expected);
                afterOutcome = Optional.of(outcomes.getFirst().cursor());
            }
            assertThat(catalog.listGrants("acct", afterGrant, 1)).isEmpty();
            assertThat(catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, afterOutcome, 1)).isEmpty();
        }
    }

    @Test void emptyScopesAndUnboundedPageSizesAreRefused() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            for (int limit : new int[]{Integer.MIN_VALUE, -1, 0, CatalogAdministration.MAX_ADMIN_PAGE_SIZE + 1, Integer.MAX_VALUE}) {
                assertThatThrownBy(() -> catalog.listGrants("acct", Optional.empty(), limit))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> catalog.listCredentials("issuer", Optional.empty(), limit))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.empty(), limit))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            for (String blank : new String[]{"", " ", "\t", "\u2003"}) {
                assertThatThrownBy(() -> catalog.listGrants(blank, Optional.empty(), 1))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> catalog.listCredentials(blank, Optional.empty(), 1))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> catalog.listRecentOutcomes(blank, OutcomeFilter.ALL, Optional.empty(), 1))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> catalog.outboxSummary(blank))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> catalog.listGrants("acct", Optional.of(""), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new CatalogRecords.OutcomeCursor(Instant.EPOCH, ""))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.listGrants(null, Optional.empty(), 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> catalog.listGrants("acct", null, 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> catalog.listCredentials(null, Optional.empty(), 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> catalog.listCredentials("issuer", null, 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> catalog.listRecentOutcomes(null, OutcomeFilter.ALL, Optional.empty(), 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", null, Optional.empty(), 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, null, 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> catalog.outboxSummary(null))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> new CatalogRecords.OutcomeCursor(null, "op"))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> new CatalogRecords.OutcomeCursor(Instant.now(), null))
                    .isInstanceOf(NullPointerException.class);

            assertThatThrownBy(() -> catalog.listGrants("acct\0", Optional.empty(), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.listGrants("acct", Optional.of("grant\0"), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.listCredentials("issuer\0", Optional.empty(), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.listRecentOutcomes("acct\0", OutcomeFilter.ALL, Optional.empty(), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.outboxSummary("acct\0"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new CatalogRecords.OutcomeCursor(Instant.now(), "op\0"))
                    .isInstanceOf(IllegalArgumentException.class);

            for (Instant outOfRange : new Instant[]{
                    Instant.MIN,
                    Instant.MAX,
                    Instant.EPOCH.plusNanos(1),
                    PostgresCatalogAdminQueries.MIN_CURSOR_INSTANT.minusNanos(1),
                    PostgresCatalogAdminQueries.MAX_CURSOR_INSTANT.plusNanos(1),
                    Instant.ofEpochSecond(10_000_000_000_000L)}) {
                var badCursor = new CatalogRecords.OutcomeCursor(outOfRange, "op");
                assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.of(badCursor), 1))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            for (Instant boundary : new Instant[]{
                    PostgresCatalogAdminQueries.MIN_CURSOR_INSTANT,
                    PostgresCatalogAdminQueries.MAX_CURSOR_INSTANT}) {
                var validBoundary = new CatalogRecords.OutcomeCursor(boundary, "op");
                assertThat(catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.of(validBoundary), 1))
                        .isEmpty();
            }
            var cred = new CatalogRecords.Credential(1, "p", false);
            assertThatThrownBy(() -> new CatalogRecords.ListedCredential(null, cred))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> new CatalogRecords.ListedCredential(UUID.randomUUID(), null))
                    .isInstanceOf(NullPointerException.class);
            var outcome = new CatalogRecords.Outcome(INTENT, rejection(TIME), Optional.empty());
            var cursor = new CatalogRecords.OutcomeCursor(Instant.now(), "op");
            assertThatThrownBy(() -> new CatalogRecords.ListedOutcome(null, cursor))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> new CatalogRecords.ListedOutcome(outcome, null))
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @Test void boundaryPageSizesEmptyResultsAndOutboxSummaryInvariants() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            assertThat(catalog.listGrants("empty", Optional.empty(), 1)).isEmpty();
            assertThat(catalog.listGrants("empty", Optional.empty(), CatalogAdministration.MAX_ADMIN_PAGE_SIZE)).isEmpty();
            assertThat(catalog.listCredentials("empty", Optional.empty(), 1)).isEmpty();
            assertThat(catalog.listCredentials("empty", Optional.empty(), CatalogAdministration.MAX_ADMIN_PAGE_SIZE)).isEmpty();
            for (OutcomeFilter filter : OutcomeFilter.values()) {
                assertThat(catalog.listRecentOutcomes("empty", filter, Optional.empty(), 1)).isEmpty();
                assertThat(catalog.listRecentOutcomes("empty", filter, Optional.empty(), CatalogAdministration.MAX_ADMIN_PAGE_SIZE))
                        .isEmpty();
            }
            var emptySummary = catalog.outboxSummary("empty");
            assertThat(emptySummary.pendingCount()).isZero();
            assertThat(emptySummary.oldestPendingAt()).isEmpty();
            assertThat(emptySummary.pendingAge()).isZero();

            var now = Instant.ofEpochSecond(1_800_000_000L);
            var futureSummary = new CatalogRecords.OutboxSummary(1, Optional.of(now.plusSeconds(30)), now);
            assertThat(futureSummary.pendingAge()).isZero();
            assertThatThrownBy(() -> new CatalogRecords.OutboxSummary(-1, Optional.empty(), now))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new CatalogRecords.OutboxSummary(0, Optional.of(now), now))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new CatalogRecords.OutboxSummary(1, Optional.empty(), now))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test void mismatchedGrantSnapshotIdentityFailsWithCatalogDataLoss() throws Exception {
        var config = database();
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password())) {
            byte[] wrongAccountGrant = grant("other", "g-1").toByteArray();
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_writer_grants(grant_id,account_id,issuer,credential_id,
                        snapshot,snapshot_sha256,created_at)
                    VALUES ('g-1','acct','issuer','00000000-0000-0000-0000-000000000001',
                        ?,encode(sha256(?),'hex'),current_timestamp)""")) {
                insert.setBytes(1, wrongAccountGrant);
                insert.setBytes(2, wrongAccountGrant);
                insert.executeUpdate();
            }
            assertThatThrownBy(() -> catalog.listGrants("acct", Optional.empty(), 10))
                    .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("identity");

            byte[] wrongIdGrant = grant("acct2", "g-other").toByteArray();
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_writer_grants(grant_id,account_id,issuer,credential_id,
                        snapshot,snapshot_sha256,created_at)
                    VALUES ('g-2','acct2','issuer','00000000-0000-0000-0000-000000000001',
                        ?,encode(sha256(?),'hex'),current_timestamp)""")) {
                insert.setBytes(1, wrongIdGrant);
                insert.setBytes(2, wrongIdGrant);
                insert.executeUpdate();
            }
            assertThatThrownBy(() -> catalog.listGrants("acct2", Optional.empty(), 10))
                    .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("identity");

            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_operation_outcomes(account_id,operation_id,intent_sha256,outcome,recorded_at)
                    VALUES ('acct3','empty-result',?,?,current_timestamp)""")) {
                insert.setString(1, INTENT);
                insert.setBytes(2, RecordedOutcome.getDefaultInstance().toByteArray());
                insert.executeUpdate();
            }
            assertThatThrownBy(() -> catalog.listRecentOutcomes("acct3", OutcomeFilter.ALL, Optional.empty(), 10))
                    .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("disagrees");

            var orphanAccession = RecordedOutcome.newBuilder()
                    .setAccession(Accession.newBuilder().setAddress(address("acct4", "doc")).setRevision(1))
                    .setRecordedAt(TIME).build();
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_operation_outcomes(account_id,operation_id,intent_sha256,outcome,recorded_at)
                    VALUES ('acct4','accession-without-doc-id',?,?,current_timestamp)""")) {
                insert.setString(1, INTENT);
                insert.setBytes(2, orphanAccession.toByteArray());
                insert.executeUpdate();
            }
            assertThatThrownBy(() -> catalog.listRecentOutcomes("acct4", OutcomeFilter.REJECTED, Optional.empty(), 10))
                    .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("disagrees");
        }
    }

    @Test void writesRefuseOutcomesThatDisagreeWithTheLedgerIdentity() throws Exception {
        try (var catalog = new PostgresCatalog(database())) {
            var target = address("acct", "target");
            var wrongAccession = Accession.newBuilder().setAddress(address("acct", "other")).setRevision(1).build();
            var request = newCommit(target, "op", TIME, wrongAccession);
            assertThatThrownBy(() -> catalog.commit(request)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("address");
            assertThatThrownBy(() -> catalog.recordRejection("acct", "op", INTENT, rejection(TIME), List.of(),
                    Optional.empty(), address("other", "target"), true)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("account");
            assertThat(catalog.outcome("acct", "op")).isEmpty();
            assertThat(catalog.outboxSummary("acct").pendingCount()).isZero();
        }
    }

    @Test void outcomeListingChecksStoredAddressAndRevisionForBothSuccessArms() throws Exception {
        var config = database();
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password());
                var insert = connection.prepareStatement("""
                        INSERT INTO catalog_operation_outcomes(account_id, operation_id, intent_sha256, outcome,
                            recorded_at, document_id, revision)
                        SELECT account_id, 'mismatch', intent_sha256, ?, recorded_at, document_id, revision
                        FROM catalog_operation_outcomes WHERE account_id = ? AND operation_id = 'original'""")) {
            for (boolean unchanged : List.of(false, true)) {
                for (boolean wrongDocument : List.of(false, true)) {
                    String account = "acct-" + unchanged + "-" + wrongDocument;
                    commit(catalog, account, "doc", "original", TIME);
                    var accession = Accession.newBuilder().setAddress(address(account, wrongDocument ? "other" : "doc"))
                            .setRevision(wrongDocument ? 1 : 2);
                    var outcome = RecordedOutcome.newBuilder().setRecordedAt(TIME);
                    if (unchanged) outcome.setUnchanged(accession);
                    else outcome.setAccession(accession);
                    insert.setBytes(1, outcome.build().toByteArray());
                    insert.setString(2, account);
                    assertThat(insert.executeUpdate()).isEqualTo(1);
                    assertThatThrownBy(() -> catalog.listRecentOutcomes(account, OutcomeFilter.SUCCEEDED, Optional.empty(), 1))
                            .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("identity");
                }
            }
        }
    }

    @Test void rejectionListingChecksTheAccountOfRetainedAccessContext() throws Exception {
        var config = database();
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password());
                var insert = connection.prepareStatement("""
                        INSERT INTO catalog_operation_outcomes(account_id, operation_id, intent_sha256, outcome,
                            recorded_at, rejection_address, rejection_create)
                        VALUES ('acct', 'mismatch', ?, ?, current_timestamp, ?, true)""")) {
            insert.setString(1, INTENT);
            insert.setBytes(2, rejection(TIME).toByteArray());
            insert.setBytes(3, address("other", "doc").toByteArray());
            insert.executeUpdate();
            assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.REJECTED, Optional.empty(), 1))
                    .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("identity");
        }
    }

    @Test void grantListingVerifiesBothCredentialAuthorityColumns() throws Exception {
        var config = database();
        UUID authorityId = UUID.fromString("00000000-0000-0000-0000-000000000001");
        var authority = WriterCredential.newBuilder().setIssuer("issuer").setCredentialId(authorityId.toString()).build();
        var mismatches = List.of(authority.toBuilder().setIssuer("other").build(),
                authority.toBuilder().setCredentialId("00000000-0000-0000-0000-000000000002").build(),
                authority.toBuilder().setCredentialId("invalid-uuid").build());
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password());
                var insert = connection.prepareStatement("""
                        INSERT INTO catalog_writer_grants(grant_id, account_id, issuer, credential_id,
                            snapshot, snapshot_sha256, created_at)
                        VALUES (?, ?, ?, ?, ?, encode(sha256(?), 'hex'), current_timestamp)""")) {
            for (var credential : mismatches) {
                String account = UUID.randomUUID().toString();
                String id = "grant-" + account;
                byte[] snapshot = grant(account, id).toBuilder().setCredential(credential).build().toByteArray();
                insert.setString(1, id);
                insert.setString(2, account);
                insert.setString(3, authority.getIssuer());
                insert.setObject(4, authorityId);
                insert.setBytes(5, snapshot);
                insert.setBytes(6, snapshot);
                insert.executeUpdate();
                assertThatThrownBy(() -> catalog.listGrants(account, Optional.empty(), 1))
                        .isInstanceOf(CatalogDataLoss.class);
            }
        }
    }

    @Test void closedCatalogSurfacesCatalogExceptionRatherThanEmptyAdminResults() throws Exception {
        var catalog = new PostgresCatalog(database());
        catalog.close();
        assertThatThrownBy(() -> catalog.listGrants("acct", Optional.empty(), 1))
                .isInstanceOf(CatalogException.class);
        assertThatThrownBy(() -> catalog.listCredentials("issuer", Optional.empty(), 1))
                .isInstanceOf(CatalogException.class);
        assertThatThrownBy(() -> catalog.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.empty(), 1))
                .isInstanceOf(CatalogException.class);
        assertThatThrownBy(() -> catalog.outboxSummary("acct"))
                .isInstanceOf(CatalogException.class);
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
        var request = newCommit(address, operation, time, Accession.newBuilder().setAddress(address).setRevision(1).build());
        assertThat(catalog.commit(request)).isInstanceOf(CatalogRecords.Committed.class);
        return request.event().getEventId();
    }

    private static Commit newCommit(NodeAddress address, String operation, Timestamp time, Accession accession) {
        var manifest = StoredManifest.newBuilder().setAddress(address).setRevision(1).setOperationId(operation)
                .setIntentSha256(INTENT).setCommittedAt(time)
                .setOwnership(ai.protomolt.proto.repo.v1.OwnershipContext.newBuilder()
                        .setAccountId(address.getAccountId()).setDatasourceId("ds")).build();
        var outcome = RecordedOutcome.newBuilder().setAccession(accession)
                .setRecordedAt(time).build();
        var event = DocumentEvent.newBuilder().setEventId(UUID.randomUUID().toString()).setAddress(address).setRevision(1).build();
        return new Commit(address, operation, INTENT, ExpectedRevision.newBuilder().setNone(true).build(),
                manifest, outcome, event, List.of(), List.of(), Map.of(), List.of(), Optional.empty(),
                Optional.of(DocumentLookup.getDefaultInstance()));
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
