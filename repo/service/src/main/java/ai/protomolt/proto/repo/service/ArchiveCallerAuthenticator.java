package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.RequestCallerResolver;
import ai.protomolt.proto.authz.RequestHeaders;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import com.sun.net.httpserver.HttpExchange;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Resolves and authenticates the caller for {@link UploadHttpServer#ARCHIVE_UPLOAD_PATH},
 * either delegating to the host's unified {@link RequestCallerResolver} and caller binding
 * or enforcing the operator token in constant time.
 */
final class ArchiveCallerAuthenticator {

    private static final String HEADER_API_TOKEN = "api_token";
    private static final String HEADER_AUTHORIZATION = "Authorization";
    private static final String BEARER_PREFIX = "Bearer ";
    private static final String MISSING_CREDENTIAL_MESSAGE = "missing or invalid credential 'api_token'";

    /** The resolved repository caller and optional underlying {@link AuthenticatedCaller} principal. */
    record ResolvedCaller(RepositoryCaller caller, AuthenticatedCaller authenticated) {
    }

    private final byte[] expectedToken;
    private final Supplier<RepositoryCaller> callers;
    private final RequestCallerResolver requestCallers;
    private final Function<AuthenticatedCaller, RepositoryCaller> bindCaller;

    private ArchiveCallerAuthenticator(
            byte[] expectedToken,
            Supplier<RepositoryCaller> callers,
            RequestCallerResolver requestCallers,
            Function<AuthenticatedCaller, RepositoryCaller> bindCaller) {
        this.expectedToken = expectedToken;
        this.callers = callers;
        this.requestCallers = requestCallers;
        this.bindCaller = bindCaller;
    }

    /**
     * Authenticates requests against the operator API token in constant time and resolves the
     * acting {@link RepositoryCaller} from {@code callers} (or {@link Caller#operator()} when null).
     */
    static ArchiveCallerAuthenticator operatorToken(String validatedToken, Supplier<RepositoryCaller> callers) {
        Objects.requireNonNull(validatedToken, "validatedToken");
        return new ArchiveCallerAuthenticator(
                validatedToken.getBytes(StandardCharsets.UTF_8),
                callers,
                null,
                null);
    }

    /**
     * Authenticates requests through {@code requestCallers} and binds each authenticated principal
     * to its {@link RepositoryCaller} via {@code bindCaller}.
     */
    static ArchiveCallerAuthenticator requestResolver(
            RequestCallerResolver requestCallers,
            Function<AuthenticatedCaller, RepositoryCaller> bindCaller) {
        return new ArchiveCallerAuthenticator(
                null,
                null,
                Objects.requireNonNull(requestCallers, "requestCallers"),
                Objects.requireNonNull(bindCaller, "bindCaller"));
    }

    /**
     * Authenticates {@code exchange} and returns the bound caller, raising
     * {@link ArchiveUploadResponses.HttpError} with 401 on missing/invalid credentials or
     * 503 when the credential store is unavailable.
     */
    ResolvedCaller authenticate(HttpExchange exchange) {
        if (requestCallers != null) {
            Optional<AuthenticatedCaller> resolved;
            try {
                resolved = requestCallers.resolve(RequestHeaders.of(exchange.getRequestHeaders()));
            } catch (IllegalStateException outage) {
                throw new ArchiveUploadResponses.HttpError(
                        ArchiveUploadResponses.HTTP_UNAVAILABLE, outage.getMessage());
            }
            if (resolved.isEmpty()) {
                throw new ArchiveUploadResponses.HttpError(
                        ArchiveUploadResponses.HTTP_UNAUTHORIZED, MISSING_CREDENTIAL_MESSAGE);
            }
            AuthenticatedCaller authenticated = resolved.get();
            RepositoryCaller caller = Objects.requireNonNull(bindCaller.apply(authenticated), "caller");
            return new ResolvedCaller(caller, authenticated);
        }
        requireOperatorCredential(exchange);
        RepositoryCaller caller = callers != null
                ? Objects.requireNonNull(callers.get(), "caller")
                : new RepositoryCaller(Caller.operator().name(), true);
        return new ResolvedCaller(caller, null);
    }

    /**
     * Refuses a request that does not present the configured operator credential. Compared in
     * constant time so a wrong credential leaks nothing about partial matches, and the refusal
     * never echoes the presented value.
     */
    private void requireOperatorCredential(HttpExchange exchange) {
        String presented = exchange.getRequestHeaders().getFirst(HEADER_API_TOKEN);
        if (presented == null) {
            String authorization = exchange.getRequestHeaders().getFirst(HEADER_AUTHORIZATION);
            if (authorization != null
                    && authorization.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
                presented = authorization.substring(BEARER_PREFIX.length()).trim();
            }
        }
        if (presented == null
                || presented.isBlank()
                || !MessageDigest.isEqual(presented.getBytes(StandardCharsets.UTF_8), expectedToken)) {
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_UNAUTHORIZED, MISSING_CREDENTIAL_MESSAGE);
        }
    }
}
