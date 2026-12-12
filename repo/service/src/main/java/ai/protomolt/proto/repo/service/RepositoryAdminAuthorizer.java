package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.authz.AccountBinding;
import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.grpc.CallerContexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.util.Objects;
import java.util.Optional;

/**
 * Enforces explicit administrative authorization on {@code RepositoryAdminService} across both
 * native gRPC and the Connect gateway.
 *
 * <p>Process authority ({@code PROTOMOLT_API_TOKEN} or trusted in-JVM embedding without a
 * narrowing context) is authorized for every account and credential issuer. Scoped callers must:
 * <ul>
 *   <li>not authenticate through a machine-to-machine writer credential binding (other than the
 *       host's own {@link RepoBindingWriters#ISSUER} synthesized for console intake writers),</li>
 *   <li>resolve to an {@link AccountBinding} bound to at least one account, and</li>
 *   <li>explicitly hold the target account in {@code admin_account_ids} for account-scoped RPCs
 *       or the target issuer in {@code admin_credential_issuers} for credential-scoped RPCs.</li>
 * </ul>
 * Standard reader tokens, intake writer tokens, and machine-to-machine credentials are refused
 * with {@code PERMISSION_DENIED}.
 */
final class RepositoryAdminAuthorizer {

    static final String UNBOUND_ACCOUNT_MESSAGE = "The caller is bound to no account";
    static final String WRITER_CREDENTIAL_DENIED_MESSAGE =
            "Writer credentials cannot invoke repository administration";
    static final String ADMIN_AUTHORITY_REQUIRED_MESSAGE =
            "The caller holds no repository administration authority";
    static final String ACCOUNT_ADMIN_DENIED_MESSAGE =
            "The caller is not an administrator of the requested account";
    static final String ISSUER_ADMIN_DENIED_MESSAGE =
            "The caller is not authorized to administer credentials for the requested issuer";

    private final RepoCallerBindings callerBindings;

    RepositoryAdminAuthorizer(RepoCallerBindings callerBindings) {
        this.callerBindings = Objects.requireNonNull(callerBindings, "callerBindings");
    }

    /**
     * Outermost service interceptor rejecting non-administrative scoped callers before request
     * payload validation or handler dispatch runs.
     */
    ServerInterceptor serverInterceptor() {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call,
                    Metadata headers,
                    ServerCallHandler<ReqT, RespT> next) {
                Status refusal = doorRefusal();
                if (refusal != null) {
                    call.close(refusal, new Metadata());
                    return new ServerCall.Listener<>() {};
                }
                return next.startCall(call, headers);
            }
        };
    }

    /** Requires administrative authority over {@code accountId}. */
    void requireAccountAdmin(String accountId) {
        Caller caller = CallerContexts.current();
        if (caller.unrestricted()) {
            return;
        }
        AccountBinding binding = requireEligibleBinding(caller);
        if (accountId == null
                || accountId.isBlank()
                || !binding.getAccountIdsList().contains(accountId)) {
            throw Status.PERMISSION_DENIED
                    .withDescription("The caller is not bound to the requested account")
                    .asRuntimeException();
        }
        if (!binding.getAdminAccountIdsList().contains(accountId)) {
            throw Status.PERMISSION_DENIED
                    .withDescription(ACCOUNT_ADMIN_DENIED_MESSAGE)
                    .asRuntimeException();
        }
    }

    /** Requires administrative authority over credential {@code issuer}. */
    void requireIssuerAdmin(String issuer) {
        Caller caller = CallerContexts.current();
        if (caller.unrestricted()) {
            return;
        }
        AccountBinding binding = requireEligibleBinding(caller);
        if (issuer == null
                || issuer.isBlank()
                || !binding.getAdminCredentialIssuersList().contains(issuer)) {
            throw Status.PERMISSION_DENIED
                    .withDescription(ISSUER_ADMIN_DENIED_MESSAGE)
                    .asRuntimeException();
        }
    }

    private Status doorRefusal() {
        Caller caller = CallerContexts.current();
        if (caller.unrestricted()) {
            return null;
        }
        AuthenticatedCaller auth = currentAuthentication(caller);
        if (isExternalWriterCredential(auth)) {
            return Status.PERMISSION_DENIED.withDescription(WRITER_CREDENTIAL_DENIED_MESSAGE);
        }
        Optional<AccountBinding> binding = callerBindings.accountBindingOf(auth);
        if (binding.isEmpty() || binding.get().getAccountIdsCount() == 0) {
            return Status.PERMISSION_DENIED.withDescription(UNBOUND_ACCOUNT_MESSAGE);
        }
        if (binding.get().getAdminAccountIdsCount() == 0
                && binding.get().getAdminCredentialIssuersCount() == 0) {
            return Status.PERMISSION_DENIED.withDescription(ADMIN_AUTHORITY_REQUIRED_MESSAGE);
        }
        return null;
    }

    private AccountBinding requireEligibleBinding(Caller caller) {
        AuthenticatedCaller auth = currentAuthentication(caller);
        if (isExternalWriterCredential(auth)) {
            throw Status.PERMISSION_DENIED
                    .withDescription(WRITER_CREDENTIAL_DENIED_MESSAGE)
                    .asRuntimeException();
        }
        Optional<AccountBinding> binding = callerBindings.accountBindingOf(auth);
        if (binding.isEmpty() || binding.get().getAccountIdsCount() == 0) {
            throw Status.PERMISSION_DENIED
                    .withDescription(UNBOUND_ACCOUNT_MESSAGE)
                    .asRuntimeException();
        }
        if (binding.get().getAdminAccountIdsCount() == 0
                && binding.get().getAdminCredentialIssuersCount() == 0) {
            throw Status.PERMISSION_DENIED
                    .withDescription(ADMIN_AUTHORITY_REQUIRED_MESSAGE)
                    .asRuntimeException();
        }
        return binding.get();
    }

    private static AuthenticatedCaller currentAuthentication(Caller caller) {
        return CallerContexts.authentication().orElseGet(() -> AuthenticatedCaller.unbound(caller));
    }

    private static boolean isExternalWriterCredential(AuthenticatedCaller auth) {
        return auth.binding()
                .filter(b -> !RepoBindingWriters.ISSUER.equals(b.issuer()))
                .isPresent();
    }
}
