package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Grant;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ListedCredential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ListedOutcome;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeCursor;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeFilter;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutboxSummary;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Read access to catalog authority, operation and outbox records for an administrative host.
 * The host authorizes its caller before using these methods. Each page observes a fresh
 * transaction. A page containing exactly the requested number of rows can require an
 * empty follow-up call to finish the listing.
 *
 * <p>Text scopes and cursors must contain well-formed Unicode and cannot contain NUL.
 * Account and issuer scopes must be nonblank. A text cursor must be nonempty and is
 * used verbatim, including any whitespace. Invalid arguments are rejected before database access.
 * Catalog failures propagate as {@link CatalogException}.
 */
public interface CatalogAdministration {
    /** Upper bound on the number of rows returned by one listing call. */
    int MAX_ADMIN_PAGE_SIZE = 1000;

    /**
     * Lists active and revoked grants for an account in unsigned UTF-8 grant ID order.
     *
     * @param accountId account that owns the grants
     * @param afterGrantId exclusive grant ID cursor, absent for the first page
     * @param limit page size between 1 and {@link #MAX_ADMIN_PAGE_SIZE} inclusive
     * @return verified grants with their exact stored snapshots
     * @throws CatalogDataLoss if a selected snapshot fails decoding, digest or row identity checks
     */
    List<Grant> listGrants(String accountId, Optional<String> afterGrantId, int limit);

    /**
     * Permanently revokes a writer grant owned by {@code accountId} and returns its verified
     * stored snapshot. A grant absent from {@code accountId} (including one owned by another
     * account) is left untouched and returns {@link Optional#empty()}.
     *
     * @param accountId account that owns the grant
     * @param grantId identifier of the grant to revoke
     * @return the revoked grant snapshot, or empty when {@code accountId} holds no such grant
     * @throws CatalogDataLoss if the stored grant snapshot fails decoding, digest or identity checks
     *
     * <p>The default fallback for non-{@code PostgresCatalog} implementations is best-effort
     * and non-atomic: it scans with {@link #listGrants} and revokes through the unscoped
     * {@code Catalog.revokeGrant}, so concurrent or cross-account changes can interleave with
     * the scan. Prefer an explicit account-scoped per-implementation override.
     */
    default Optional<Grant> revokeGrant(String accountId, String grantId) {
        if (this instanceof PostgresCatalog postgres) {
            return PostgresCatalogAdminQueries.revokeGrant(postgres, accountId, grantId);
        }
        if (!(this instanceof Catalog catalog)) {
            throw new UnsupportedOperationException("Account-scoped grant revocation requires a Catalog");
        }
        Optional<String> cursor = Optional.empty();
        while (true) {
            List<Grant> page = listGrants(accountId, cursor, MAX_ADMIN_PAGE_SIZE);
            for (Grant entry : page) {
                String currentId = entry.grant().getGrantId();
                int cmp = CatalogRecords.compareUtf8(currentId, grantId);
                if (cmp == 0) {
                    if (!entry.revoked()) {
                        catalog.revokeGrant(grantId);
                    }
                    return Optional.of(new Grant(entry.grant(), entry.snapshot(), entry.snapshotSha256(), true));
                }
                if (cmp > 0) {
                    return Optional.empty();
                }
            }
            if (page.size() < MAX_ADMIN_PAGE_SIZE) {
                return Optional.empty();
            }
            cursor = Optional.of(page.getLast().grant().getGrantId());
        }
    }

    /**
     * Lists credential authority rows for an issuer in unsigned 128-bit UUID order.
     *
     * @param issuer issuer of the credentials
     * @param afterCredentialId exclusive credential UUID cursor, empty for the first page
     * @param limit page size between 1 and {@link #MAX_ADMIN_PAGE_SIZE} inclusive
     * @return credential IDs, generations, principals and revocation states
     */
    List<ListedCredential> listCredentials(String issuer, Optional<UUID> afterCredentialId, int limit);

    /**
     * Lists recorded outcomes for an account by descending database timestamp, then by
     * ascending unsigned UTF-8 operation ID. Pass the returned cursor with its full time precision.
     *
     * @param accountId account that owns the recorded operations
     * @param filter selection of rejected operations, successes or both
     * @param after exclusive continuation position, empty for the first page
     * @param limit page size between 1 and {@link #MAX_ADMIN_PAGE_SIZE} inclusive
     * @return stored outcomes paired with their continuation positions
     * @throws CatalogDataLoss if a selected outcome is malformed or disagrees with its stored identity
     * @throws IllegalArgumentException if the cursor time exceeds the database range or precision
     */
    List<ListedOutcome> listRecentOutcomes(String accountId, OutcomeFilter filter, Optional<OutcomeCursor> after,
            int limit);

    /**
     * Summarizes pending outbox rows including revision-zero purge events.
     *
     * @param accountId account that owns the events
     * @return pending count, oldest pending timestamp and database observation time from one statement
     */
    OutboxSummary outboxSummary(String accountId);
}
