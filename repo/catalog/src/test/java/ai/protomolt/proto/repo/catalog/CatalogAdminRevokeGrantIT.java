package ai.protomolt.proto.repo.catalog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.WriterCredential;
import ai.protomolt.proto.repo.v2.WriterGrant;
import java.sql.DriverManager;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Verifies account-scoped {@link CatalogAdministration#revokeGrant(String, String)} against real
 * PostgreSQL: cross-account isolation, idempotency, absent-grant empty return, and corrupt
 * snapshot detection.
 */
@Testcontainers
class CatalogAdminRevokeGrantIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Test
    void revokesOnlyWithinOwningAccountAndStaysIdempotent() throws Exception {
        CatalogConfig config = database("revoke_grant_scope");
        try (var catalog = new PostgresCatalog(config)) {
            CatalogRecords.Grant inAcctA = catalog.installGrant(grant("acct-a", "grant-shared-name"));
            catalog.installGrant(grant("acct-b", "grant-only-b"));

            // Attempting to revoke acct-b's grant under acct-a returns empty and leaves acct-b active.
            assertThat(catalog.revokeGrant("acct-a", "grant-only-b")).isEmpty();
            assertThat(catalog.listGrants("acct-b", Optional.empty(), 10))
                    .singleElement()
                    .satisfies(found -> assertThat(found.revoked()).isFalse());

            // Revoking acct-a's own grant flips revoked=true and preserves exact snapshot digest.
            Optional<CatalogRecords.Grant> revoked =
                    catalog.revokeGrant("acct-a", "grant-shared-name");
            assertThat(revoked).isPresent();
            assertThat(revoked.get().revoked()).isTrue();
            assertThat(revoked.get().snapshotSha256()).isEqualTo(inAcctA.snapshotSha256());

            // Repeating the revocation is idempotent.
            Optional<CatalogRecords.Grant> repeated =
                    catalog.revokeGrant("acct-a", "grant-shared-name");
            assertThat(repeated).contains(revoked.get());

            // Absent grant returns empty.
            assertThat(catalog.revokeGrant("acct-a", "grant-missing")).isEmpty();
        }
    }

    @Test
    void corruptGrantSnapshotFailsAccountScopedRevokeWithDataLoss() throws Exception {
        CatalogConfig config = database("revoke_grant_corrupt");
        try (var catalog = new PostgresCatalog(config);
                var connection = DriverManager.getConnection(
                        config.jdbcUrl(), config.username(), config.password())) {
            connection.createStatement().execute("""
                    INSERT INTO catalog_writer_grants(grant_id, account_id, issuer, credential_id,
                        snapshot, snapshot_sha256, created_at)
                    VALUES ('bad-grant', 'acct-a', 'issuer', '00000000-0000-0000-0000-000000000001',
                        decode('ff', 'hex'), encode(sha256(decode('ff', 'hex')), 'hex'), current_timestamp)""");
            assertThatThrownBy(() -> catalog.revokeGrant("acct-a", "bad-grant"))
                    .isInstanceOf(CatalogDataLoss.class)
                    .hasMessageContaining("does not decode");
        }
    }

    @Test
    void rejectsBlankOrMalformedScopesBeforeDatabaseAccess() throws Exception {
        var catalog = new PostgresCatalog(database("revoke_grant_closed"));
        catalog.close();
        for (String bad : List.of("", "   ", "a\0b", "a\uD800b")) {
            assertThatThrownBy(() -> catalog.revokeGrant(bad, "grant-1"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> catalog.revokeGrant("acct-a", bad))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static WriterGrant grant(String accountId, String grantId) {
        return WriterGrant.newBuilder()
                .setGrantId(grantId)
                .setAccountId(accountId)
                .setCredential(WriterCredential.newBuilder()
                        .setIssuer("issuer-1")
                        .setCredentialId(UUID.randomUUID().toString()))
                .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-1"))
                .setAllowCreate(true)
                .build();
    }

    private static CatalogConfig database(String name) throws Exception {
        try (var connection = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
            connection.createStatement().execute("CREATE DATABASE " + name);
        }
        String url = POSTGRES.getJdbcUrl().replaceFirst("/[^/?]+(\\?|$)", "/" + name + "$1");
        return new CatalogConfig(url, POSTGRES.getUsername(), POSTGRES.getPassword(), 2);
    }
}
