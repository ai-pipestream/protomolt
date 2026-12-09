package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.grpc.validate.ValidatingServerInterceptor;
import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryRequest;
import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryResponse;
import ai.protomolt.proto.repo.admin.v1.InstallWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.InstallWriterGrantResponse;
import ai.protomolt.proto.repo.admin.v1.ListRecentOperationOutcomesRequest;
import ai.protomolt.proto.repo.admin.v1.ListRecentOperationOutcomesResponse;
import ai.protomolt.proto.repo.admin.v1.ListWriterCredentialsRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterCredentialsResponse;
import ai.protomolt.proto.repo.admin.v1.ListWriterGrantsRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterGrantsResponse;
import ai.protomolt.proto.repo.admin.v1.RegisterWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RegisterWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.RepositoryAdminServiceGrpc;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterGrantResponse;
import ai.protomolt.proto.repo.admin.v1.RotateWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RotateWriterCredentialResponse;
import ai.protomolt.proto.repo.catalog.Catalog;
import ai.protomolt.proto.repo.catalog.CatalogAdministration;
import ai.protomolt.proto.repo.catalog.CatalogDataLoss;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeCursor;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeFilter;
import ai.protomolt.proto.repo.v2.WriterGrant;
import io.grpc.BindableService;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Administrator-gated gRPC implementation of {@code RepositoryAdminService} over {@link Catalog}
 * and {@link CatalogAdministration}.
 *
 * <p>Mounted behind {@link RepositoryAdminAuthorizer#serverInterceptor()} (outermost) and
 * {@link ValidatingServerInterceptor} so unprivileged callers are denied before request payload
 * inspection and malformed requests are rejected before database access.
 */
final class RepositoryAdminGrpcService
        extends RepositoryAdminServiceGrpc.RepositoryAdminServiceImplBase {

    private final Supplier<? extends Catalog> catalogSupplier;
    private final Supplier<? extends CatalogAdministration> adminCatalogSupplier;
    private final RepositoryAdminAuthorizer authorizer;

    <C extends Catalog & CatalogAdministration> RepositoryAdminGrpcService(
            Supplier<C> catalogSupplier, RepositoryAdminAuthorizer authorizer) {
        Objects.requireNonNull(catalogSupplier, "catalogSupplier");
        this.catalogSupplier = catalogSupplier;
        this.adminCatalogSupplier = catalogSupplier;
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer");
    }

    static <C extends Catalog & CatalogAdministration> BindableService bindableService(
            Supplier<C> catalogSupplier, RepoCallerBindings callerBindings) {
        var authorizer = new RepositoryAdminAuthorizer(callerBindings);
        var service = new RepositoryAdminGrpcService(catalogSupplier, authorizer);
        return () -> ServerInterceptors.intercept(
                service,
                ValidatingServerInterceptor.create(),
                authorizer.serverInterceptor());
    }

    @Override
    public void listWriterGrants(
            ListWriterGrantsRequest request,
            StreamObserver<ListWriterGrantsResponse> observer) {
        respond(observer, "Writer grant listing failed", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireAccountAdmin(request.getAccountId());
            String accountId = RepositoryAdminSupport.requireAccountId(request.getAccountId());
            int pageSize = RepositoryAdminSupport.effectivePageSize(request.getPageSize());
            Optional<String> afterGrantId =
                    RepositoryAdminSupport.decodeGrantCursor(request.getPageToken(), accountId);
            int queryLimit = queryLimitFor(pageSize);
            List<CatalogRecords.Grant> rows =
                    adminCatalog().listGrants(accountId, afterGrantId, queryLimit);
            List<CatalogRecords.Grant> page = trimPage(rows, pageSize);
            ListWriterGrantsResponse.Builder response = ListWriterGrantsResponse.newBuilder();
            for (CatalogRecords.Grant row : page) {
                response.addGrants(RepositoryAdminSupport.toListedGrant(row));
            }
            if (hasNextPage(rows.size(), pageSize, queryLimit)) {
                String lastGrantId = page.getLast().grant().getGrantId();
                response.setNextPageToken(
                        RepositoryAdminSupport.encodeGrantCursor(accountId, lastGrantId));
            }
            return response.build();
        });
    }

    @Override
    public void installWriterGrant(
            InstallWriterGrantRequest request,
            StreamObserver<InstallWriterGrantResponse> observer) {
        respond(observer, "Writer grant already exists", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            if (!request.hasGrant()) {
                throw RepositoryAdminSupport.invalidArgument("grant is required");
            }
            authorizer.requireAccountAdmin(request.getGrant().getAccountId());
            WriterGrant grant = RepositoryAdminSupport.toCatalogGrant(request.getGrant());
            CatalogRecords.Grant installed = catalog().installGrant(grant);
            return InstallWriterGrantResponse.newBuilder()
                    .setGrant(RepositoryAdminSupport.toListedGrant(installed))
                    .build();
        });
    }

    @Override
    public void revokeWriterGrant(
            RevokeWriterGrantRequest request,
            StreamObserver<RevokeWriterGrantResponse> observer) {
        respond(observer, "Writer grant revocation failed", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireAccountAdmin(request.getAccountId());
            String accountId = RepositoryAdminSupport.requireAccountId(request.getAccountId());
            String grantId = RepositoryAdminSupport.requireGrantId(request.getGrantId());
            CatalogRecords.Grant revoked = adminCatalog()
                    .revokeGrant(accountId, grantId)
                    .orElseThrow(() -> Status.NOT_FOUND
                            .withDescription("Writer grant not found in account")
                            .asRuntimeException());
            return RevokeWriterGrantResponse.newBuilder()
                    .setGrant(RepositoryAdminSupport.toListedGrant(revoked))
                    .build();
        });
    }

    @Override
    public void listWriterCredentials(
            ListWriterCredentialsRequest request,
            StreamObserver<ListWriterCredentialsResponse> observer) {
        respond(observer, "Writer credential listing failed", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireIssuerAdmin(request.getIssuer());
            String issuer = RepositoryAdminSupport.requireIssuer(request.getIssuer());
            int pageSize = RepositoryAdminSupport.effectivePageSize(request.getPageSize());
            Optional<UUID> afterId =
                    RepositoryAdminSupport.decodeCredentialCursor(request.getPageToken(), issuer);
            int queryLimit = queryLimitFor(pageSize);
            List<CatalogRecords.ListedCredential> rows =
                    adminCatalog().listCredentials(issuer, afterId, queryLimit);
            List<CatalogRecords.ListedCredential> page = trimPage(rows, pageSize);
            ListWriterCredentialsResponse.Builder response =
                    ListWriterCredentialsResponse.newBuilder();
            for (CatalogRecords.ListedCredential row : page) {
                response.addCredentials(RepositoryAdminSupport.toListedCredential(
                        issuer, row.credentialId(), row.credential()));
            }
            if (hasNextPage(rows.size(), pageSize, queryLimit)) {
                UUID lastId = page.getLast().credentialId();
                response.setNextPageToken(
                        RepositoryAdminSupport.encodeCredentialCursor(issuer, lastId));
            }
            return response.build();
        });
    }

    @Override
    public void registerWriterCredential(
            RegisterWriterCredentialRequest request,
            StreamObserver<RegisterWriterCredentialResponse> observer) {
        respond(observer, "Writer credential already exists", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireIssuerAdmin(request.getIssuer());
            String issuer = RepositoryAdminSupport.requireIssuer(request.getIssuer());
            UUID credentialId =
                    RepositoryAdminSupport.parseCanonicalUuid(request.getCredentialId(), "credential_id");
            String principal = RepositoryAdminSupport.requirePrincipal(request.getPrincipal());
            Catalog store = catalog();
            store.registerCredential(issuer, credentialId, principal);
            CatalogRecords.Credential stored = store.credential(issuer, credentialId)
                    .orElseThrow(() -> new CatalogDataLoss(
                            "Registered writer credential unreadable after write"));
            return RegisterWriterCredentialResponse.newBuilder()
                    .setCredential(RepositoryAdminSupport.toListedCredential(issuer, credentialId, stored))
                    .build();
        });
    }

    @Override
    public void rotateWriterCredential(
            RotateWriterCredentialRequest request,
            StreamObserver<RotateWriterCredentialResponse> observer) {
        respond(observer, "Writer credential rotation failed", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireIssuerAdmin(request.getIssuer());
            String issuer = RepositoryAdminSupport.requireIssuer(request.getIssuer());
            UUID credentialId =
                    RepositoryAdminSupport.parseCanonicalUuid(request.getCredentialId(), "credential_id");
            Catalog store = catalog();
            CatalogRecords.Credential existing = store.credential(issuer, credentialId)
                    .orElseThrow(() -> Status.NOT_FOUND
                            .withDescription("Writer credential not found")
                            .asRuntimeException());
            if (existing.revoked()) {
                throw Status.FAILED_PRECONDITION
                        .withDescription("Revoked writer credential cannot be rotated")
                        .asRuntimeException();
            }
            store.rotateCredential(issuer, credentialId);
            CatalogRecords.Credential rotated = store.credential(issuer, credentialId)
                    .orElseThrow(() -> new CatalogDataLoss(
                            "Rotated writer credential unreadable after write"));
            return RotateWriterCredentialResponse.newBuilder()
                    .setCredential(RepositoryAdminSupport.toListedCredential(issuer, credentialId, rotated))
                    .build();
        });
    }

    @Override
    public void revokeWriterCredential(
            RevokeWriterCredentialRequest request,
            StreamObserver<RevokeWriterCredentialResponse> observer) {
        respond(observer, "Writer credential revocation failed", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireIssuerAdmin(request.getIssuer());
            String issuer = RepositoryAdminSupport.requireIssuer(request.getIssuer());
            UUID credentialId =
                    RepositoryAdminSupport.parseCanonicalUuid(request.getCredentialId(), "credential_id");
            Catalog store = catalog();
            CatalogRecords.Credential existing = store.credential(issuer, credentialId)
                    .orElseThrow(() -> Status.NOT_FOUND
                            .withDescription("Writer credential not found")
                            .asRuntimeException());
            if (!existing.revoked()) {
                store.revokeCredential(issuer, credentialId);
            }
            CatalogRecords.Credential revoked = store.credential(issuer, credentialId)
                    .orElseThrow(() -> new CatalogDataLoss(
                            "Revoked writer credential unreadable after write"));
            return RevokeWriterCredentialResponse.newBuilder()
                    .setCredential(RepositoryAdminSupport.toListedCredential(issuer, credentialId, revoked))
                    .build();
        });
    }

    @Override
    public void listRecentOperationOutcomes(
            ListRecentOperationOutcomesRequest request,
            StreamObserver<ListRecentOperationOutcomesResponse> observer) {
        respond(observer, "Operation outcome listing failed", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireAccountAdmin(request.getAccountId());
            String accountId = RepositoryAdminSupport.requireAccountId(request.getAccountId());
            OutcomeFilter filter = RepositoryAdminSupport.toCatalogOutcomeFilter(request.getFilter());
            int normalizedFilter = RepositoryAdminSupport.normalizedFilterOrdinal(request.getFilter());
            int pageSize = RepositoryAdminSupport.effectivePageSize(request.getPageSize());
            Optional<OutcomeCursor> after = RepositoryAdminSupport.decodeOutcomeCursor(
                    request.getPageToken(), accountId, normalizedFilter);
            int queryLimit = queryLimitFor(pageSize);
            List<CatalogRecords.ListedOutcome> rows =
                    adminCatalog().listRecentOutcomes(accountId, filter, after, queryLimit);
            List<CatalogRecords.ListedOutcome> page = trimPage(rows, pageSize);
            ListRecentOperationOutcomesResponse.Builder response =
                    ListRecentOperationOutcomesResponse.newBuilder();
            for (CatalogRecords.ListedOutcome row : page) {
                response.addOutcomes(RepositoryAdminSupport.toListedOutcome(accountId, row));
            }
            if (hasNextPage(rows.size(), pageSize, queryLimit)) {
                OutcomeCursor lastCursor = page.getLast().cursor();
                response.setNextPageToken(RepositoryAdminSupport.encodeOutcomeCursor(
                        accountId, normalizedFilter, lastCursor));
            }
            return response.build();
        });
    }

    @Override
    public void getOutboxSummary(
            GetOutboxSummaryRequest request,
            StreamObserver<GetOutboxSummaryResponse> observer) {
        respond(observer, "Outbox summary query failed", () -> {
            RepositoryAdminSupport.requireKnownFields(request);
            authorizer.requireAccountAdmin(request.getAccountId());
            String accountId = RepositoryAdminSupport.requireAccountId(request.getAccountId());
            CatalogRecords.OutboxSummary summary = adminCatalog().outboxSummary(accountId);
            return RepositoryAdminSupport.toOutboxSummaryResponse(accountId, summary);
        });
    }

    private Catalog catalog() {
        return Objects.requireNonNull(catalogSupplier.get(), "catalog");
    }

    private CatalogAdministration adminCatalog() {
        return Objects.requireNonNull(adminCatalogSupplier.get(), "adminCatalog");
    }

    private static int queryLimitFor(int pageSize) {
        return pageSize < CatalogAdministration.MAX_ADMIN_PAGE_SIZE ? pageSize + 1 : pageSize;
    }

    private static <T> List<T> trimPage(List<T> rows, int pageSize) {
        return rows.size() > pageSize ? rows.subList(0, pageSize) : rows;
    }

    private static boolean hasNextPage(int fetchedCount, int pageSize, int queryLimit) {
        if (queryLimit > pageSize) {
            return fetchedCount > pageSize;
        }
        return fetchedCount == pageSize;
    }

    private static <T> void respond(
            StreamObserver<T> observer, String duplicateMessage, Supplier<T> action) {
        final T response;
        try {
            response = action.get();
        } catch (Throwable failure) {
            observer.onError(RepositoryAdminSupport.mapFailure(failure, duplicateMessage));
            return;
        }
        observer.onNext(response);
        observer.onCompleted();
    }
}
