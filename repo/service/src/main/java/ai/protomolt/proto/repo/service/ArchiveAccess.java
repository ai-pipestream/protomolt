package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.archive.v1.ArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveStatsRequest;
import ai.protomolt.proto.repo.archive.v1.GetEntryManifestRequest;
import ai.protomolt.proto.repo.archive.v1.GetEntryRequest;
import ai.protomolt.proto.repo.archive.v1.ListArchivesRequest;
import ai.protomolt.proto.repo.archive.v1.ListEntriesRequest;
import ai.protomolt.proto.repo.archive.v1.ListVersionsRequest;
import ai.protomolt.proto.repo.archive.v1.ReadRenditionRequest;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Objects;

/** Account authorization and status mapping for the archive repository. */
final class ArchiveAccess {

    private ArchiveAccess() {
    }

    static void requireProcessAuthority(RepositoryCaller caller) {
        Objects.requireNonNull(caller, "caller");
        if (!caller.processAuthority()) {
            throw new RepositoryException(
                    RepositoryException.Code.PERMISSION_DENIED,
                    "Repository account policy is not configured for this principal");
        }
    }

    /**
     * The console-session door into {@code ArchiveMutationService} (docs/design/archive.md,
     * section 7). Process authority may do anything. A scoped caller may {@code DeleteEntry}
     * and read back a receipt with {@code GetArchiveMutation}, in an account it is bound to;
     * the tombstone itself is still committed by {@code DocumentService.DeleteDocument} as that
     * caller, so document ACLs and writer authority apply as they do on the direct path.
     * {@code DeleteRendition} and {@code PruneVersions} remain process authority only.
     */
    static boolean consoleSessionMutation(Object message) {
        if (message instanceof ArchiveMutationRequest request) {
            return request.getMutationCase() == ArchiveMutationRequest.MutationCase.DELETE_ENTRY;
        }
        return message instanceof GetArchiveMutationRequest;
    }

    static void requireMutationAuthority(RepositoryCaller caller, Object request) {
        Objects.requireNonNull(caller, "caller");
        if (caller.processAuthority()) {
            return;
        }
        String refusal = scopedMutationRefusal(caller, request);
        if (refusal != null) {
            throw new RepositoryException(RepositoryException.Code.PERMISSION_DENIED, refusal);
        }
    }

    /**
     * Why a scoped caller may not make this {@code ArchiveMutationService} call, or null when
     * it may. One rule for the gRPC interceptor and the in-process SPI, so a request with an
     * empty or missing account id is refused on both doors instead of reaching the archive on
     * one of them.
     */
    static String scopedMutationRefusal(RepositoryCaller caller, Object request) {
        if (!consoleSessionMutation(request)) {
            return "Repository account policy is not configured for this principal";
        }
        return scopedAccountRefusal(caller, extractAccountId(request));
    }

    /**
     * The one account rule for a scoped caller, on reads and mutations alike: the caller
     * must be bound to the named account, and a null or blank account id names none.
     *
     * @return the refusal to report, or null when the caller may use the account
     */
    static String scopedAccountRefusal(RepositoryCaller caller, String accountId) {
        if (caller.accountIds().isEmpty()) {
            return "The caller is bound to no account";
        }
        if (accountId == null || accountId.trim().isEmpty() || !caller.accountIds().contains(accountId)) {
            return "The caller is not bound to account '" + (accountId == null ? "" : accountId) + "'";
        }
        return null;
    }

    static void requireAccountAccess(RepositoryCaller caller, String accountId) {
        Objects.requireNonNull(caller, "caller");
        if (caller.processAuthority()) {
            return;
        }
        String refusal = scopedAccountRefusal(caller, accountId);
        if (refusal != null) {
            throw new RepositoryException(RepositoryException.Code.PERMISSION_DENIED, refusal);
        }
    }

    static RepositoryException toRepositoryException(StatusRuntimeException failure) {
        String description = failure.getStatus().getDescription();
        String message = description == null || description.isBlank()
                ? failure.getStatus().getCode().name()
                : description;
        RepositoryException.Code code = switch (failure.getStatus().getCode()) {
            case INVALID_ARGUMENT -> RepositoryException.Code.INVALID_ARGUMENT;
            case NOT_FOUND -> RepositoryException.Code.NOT_FOUND;
            case ALREADY_EXISTS, ABORTED -> RepositoryException.Code.CONFLICT;
            case PERMISSION_DENIED, UNAUTHENTICATED -> RepositoryException.Code.PERMISSION_DENIED;
            case FAILED_PRECONDITION -> RepositoryException.Code.FAILED_PRECONDITION;
            case RESOURCE_EXHAUSTED -> RepositoryException.Code.RESOURCE_EXHAUSTED;
            case CANCELLED -> RepositoryException.Code.CANCELLED;
            case UNIMPLEMENTED -> RepositoryException.Code.UNSUPPORTED;
            case DATA_LOSS -> RepositoryException.Code.DATA_LOSS;
            default -> RepositoryException.Code.UNAVAILABLE;
        };
        return new RepositoryException(code, message, failure);
    }

    static Status toGrpcStatus(RepositoryException failure) {
        Status base = switch (failure.code()) {
            case INVALID_ARGUMENT -> Status.INVALID_ARGUMENT;
            case NOT_FOUND -> Status.NOT_FOUND;
            case CONFLICT -> Status.ABORTED;
            case PERMISSION_DENIED -> Status.PERMISSION_DENIED;
            case FAILED_PRECONDITION -> Status.FAILED_PRECONDITION;
            case RESOURCE_EXHAUSTED -> Status.RESOURCE_EXHAUSTED;
            case CANCELLED -> Status.CANCELLED;
            case UNSUPPORTED -> Status.UNIMPLEMENTED;
            case DATA_LOSS -> Status.DATA_LOSS;
            default -> Status.UNAVAILABLE;
        };
        return base.withDescription(failure.getMessage());
    }

    static String extractAccountId(Object message) {
        if (message instanceof GetArchiveRequest req) {
            return req.getAccountId();
        }
        if (message instanceof ListArchivesRequest req) {
            return req.getAccountId();
        }
        if (message instanceof GetArchiveStatsRequest req) {
            return req.getAccountId();
        }
        if (message instanceof ListEntriesRequest req) {
            return req.getAccountId();
        }
        if (message instanceof GetEntryRequest req) {
            return req.getAddress().getAccountId();
        }
        if (message instanceof GetEntryManifestRequest req) {
            return req.getAddress().getAccountId();
        }
        if (message instanceof ListVersionsRequest req) {
            return req.getAddress().getAccountId();
        }
        if (message instanceof ReadRenditionRequest req) {
            return req.getAddress().getAccountId();
        }
        if (message instanceof ArchiveMutationRequest req) {
            return switch (req.getMutationCase()) {
                case DELETE_ENTRY -> req.getDeleteEntry().getAddress().getAccountId();
                case DELETE_RENDITION -> req.getDeleteRendition().getAddress().getAccountId();
                case PRUNE_VERSIONS -> req.getPruneVersions().getAddress().getAccountId();
                case MUTATION_NOT_SET -> null;
            };
        }
        if (message instanceof GetArchiveMutationRequest req) {
            return req.getAccountId();
        }
        return null;
    }
}
