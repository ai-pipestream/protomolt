package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.grpc.invoke.ChannelFactory;
import ai.protomolt.proto.grpc.invoke.UpstreamStatus;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.repo.accession.external.ExternalProviderGateway;
import ai.protomolt.proto.repo.external.v1.ExecuteExternalOperationRequest;
import ai.protomolt.proto.repo.external.v1.ExecuteExternalOperationResponse;
import ai.protomolt.proto.repo.external.v1.ExternalProviderRefusal;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationProviderServiceGrpc;
import ai.protomolt.proto.repo.external.v1.QueryExternalOperationStatusRequest;
import ai.protomolt.proto.repo.external.v1.QueryExternalOperationStatusResponse;
import com.google.protobuf.Duration;
import io.grpc.CallCredentials;
import io.grpc.ChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * Production outbound gRPC {@link ExternalProviderGateway} calling external
 * providers over {@code ExternalPublicationProviderService}.
 *
 * <p>Resolves endpoint transport TLS, custom {@code trust_ref} and
 * {@code client_certificate_ref} mTLS bundles, and dynamic bearer
 * {@link CallCredentials} through {@link ProfileCredentialResolver}, enforces
 * {@link OutboundChannelPolicy} target/CIDR/deadline/concurrency bounds, and
 * strips upstream descriptions and trailers via {@link UpstreamStatus} whenever
 * outbound credentials were presented so echoed secrets never enter ledgers,
 * diagnostics, or logs.
 */
final class GrpcExternalProviderGateway implements ExternalProviderGateway {

    static final long DEFAULT_DEADLINE_MS = 15_000L;

    private static final String EXECUTE_METHOD_NAME =
            ExternalPublicationProviderServiceGrpc.SERVICE_NAME + "/ExecuteExternalOperation";
    private static final String QUERY_STATUS_METHOD_NAME =
            ExternalPublicationProviderServiceGrpc.SERVICE_NAME + "/QueryExternalOperationStatus";
    private static final String OUTBOUND_DNS_REFUSAL_PREFIX =
            OutboundChannelPolicy.ALL_ADDRESSES_REFUSED_PREFIX;

    private final ChannelFactory channels;
    private final ProfileCredentialResolver credentials;

    GrpcExternalProviderGateway(
            OutboundChannelPolicy outboundPolicy,
            ProfileCredentialResolver credentials) {
        this(ChannelFactory.standard(Objects.requireNonNull(outboundPolicy, "outboundPolicy")),
                credentials);
    }

    GrpcExternalProviderGateway(
            ChannelFactory channels,
            ProfileCredentialResolver credentials) {
        this.channels = Objects.requireNonNull(channels, "channels");
        this.credentials = Objects.requireNonNull(credentials, "credentials");
    }

    @Override
    public ProviderCallResult execute(ProviderCallRequest request) {
        Objects.requireNonNull(request, "request");
        OutboundAuthContext auth = request.auth();
        PreparedEndpoint prepared;
        try {
            prepared = prepareEndpoint(auth, EXECUTE_METHOD_NAME);
        } catch (PreDispatchRefusal refusal) {
            return new ProviderCallResult.Refused(refusal.code, refusal.message);
        }

        ManagedChannel channel;
        try {
            channel = openChannel(prepared);
        } catch (OutboundChannelPolicyException policyRefused) {
            String code = policyRefused.channelLimitExhausted()
                    ? "OUTBOUND_CHANNEL_LIMIT_EXHAUSTED"
                    : "OUTBOUND_POLICY_REFUSED";
            return new ProviderCallResult.Refused(code, policyRefused.getMessage());
        }

        try {
            var stub = configureStub(
                    ExternalPublicationProviderServiceGrpc.newBlockingStub(channel),
                    prepared,
                    auth);
            ExecuteExternalOperationResponse response = stub.executeExternalOperation(
                    ExecuteExternalOperationRequest.newBuilder()
                            .setOperationId(request.operationId())
                            .setIntentSha256(request.intentSha256())
                            .setIntent(request.intent())
                            .setBinding(auth.binding())
                            .setCredentialBindingSha256(auth.credentialBindingSha256())
                            .build());
            return switch (response.getResultCase()) {
                case EVIDENCE -> new ProviderCallResult.Receipt(response.getEvidence());
                case REFUSED -> toRefusedResult(response.getRefused());
                case RESULT_NOT_SET -> new ProviderCallResult.Unresolved(
                        "PROVIDER_EMPTY_RESPONSE",
                        "Provider returned an empty ExecuteExternalOperationResponse");
            };
        } catch (StatusRuntimeException failure) {
            if (isOutboundDnsPolicyRefusal(failure.getStatus())) {
                return new ProviderCallResult.Refused(
                        "OUTBOUND_POLICY_REFUSED", failure.getStatus().getDescription());
            }
            Status safe =
                    UpstreamStatus.reply(failure.getStatus(), prepared.credentials().credentialed());
            return ProviderCallResult.fromCallFailure(safe.asRuntimeException());
        } finally {
            shutdownQuietly(channel);
        }
    }

    @Override
    public ProviderStatusResult queryStatus(ProviderStatusQuery query) {
        Objects.requireNonNull(query, "query");
        OutboundAuthContext auth = query.auth();
        PreparedEndpoint prepared;
        try {
            prepared = prepareEndpoint(auth, QUERY_STATUS_METHOD_NAME);
        } catch (PreDispatchRefusal refusal) {
            throw Status.FAILED_PRECONDITION
                    .withDescription(refusal.message)
                    .asRuntimeException();
        }

        ManagedChannel channel;
        try {
            channel = openChannel(prepared);
        } catch (OutboundChannelPolicyException policyRefused) {
            if (policyRefused.channelLimitExhausted()) {
                return new ProviderStatusResult.Unavailable(
                        "OUTBOUND_CHANNEL_LIMIT_EXHAUSTED", policyRefused.getMessage());
            }
            throw Status.FAILED_PRECONDITION
                    .withDescription(policyRefused.getMessage())
                    .withCause(policyRefused)
                    .asRuntimeException();
        }

        try {
            var stub = configureStub(
                    ExternalPublicationProviderServiceGrpc.newBlockingStub(channel),
                    prepared,
                    auth);
            QueryExternalOperationStatusResponse response = stub.queryExternalOperationStatus(
                    QueryExternalOperationStatusRequest.newBuilder()
                            .setOperationId(query.operationId())
                            .setIntentSha256(query.intentSha256())
                            .setIntent(query.intent())
                            .setBinding(auth.binding())
                            .setCredentialBindingSha256(auth.credentialBindingSha256())
                            .setIncludeServingObservation(query.includeServingObservation())
                            .build());
            return switch (response.getStatusCase()) {
                case EVIDENCE -> new ProviderStatusResult.Receipt(response.getEvidence());
                case NO_RECORDED_OUTCOME -> new ProviderStatusResult.NoRecordedOutcome(
                        nonBlankOrFallback(
                                response.getNoRecordedOutcome().getDiagnosticMessage(),
                                "No recorded provider outcome"));
                case STATUS_NOT_SET -> new ProviderStatusResult.Unavailable(
                        "PROVIDER_EMPTY_STATUS",
                        "Provider returned an empty QueryExternalOperationStatusResponse");
            };
        } catch (StatusRuntimeException failure) {
            if (isOutboundDnsPolicyRefusal(failure.getStatus())) {
                throw Status.FAILED_PRECONDITION
                        .withDescription(failure.getStatus().getDescription())
                        .asRuntimeException();
            }
            Status safe =
                    UpstreamStatus.reply(failure.getStatus(), prepared.credentials().credentialed());
            Status.Code code = safe.getCode();
            if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                String detail = safe.getDescription() == null
                        ? code.name()
                        : safe.getDescription();
                return new ProviderStatusResult.Unavailable(
                        "STATUS_ENDPOINT_" + code.name(), detail);
            }
            throw safe.asRuntimeException();
        } finally {
            shutdownQuietly(channel);
        }
    }

    private PreparedEndpoint prepareEndpoint(OutboundAuthContext auth, String methodFullName)
            throws PreDispatchRefusal {
        ServiceProfile profile = auth.serviceProfile();
        ServiceEndpoint endpoint = auth.serviceEndpoint();
        boolean tls = endpoint.getTransport() == Transport.TRANSPORT_TLS;
        boolean hasCustomTls = !endpoint.getTrustRef().isBlank()
                || !endpoint.getClientCertificateRef().isBlank();
        if (hasCustomTls && !tls) {
            throw new PreDispatchRefusal(
                    "UNSUPPORTED_TRANSPORT",
                    "Custom trust and client-certificate references require TLS transport");
        }
        ChannelCredentials tlsCredentials = null;
        if (hasCustomTls) {
            try {
                tlsCredentials = credentials.channelCredentials(profile, endpoint);
            } catch (ActionException tlsFailure) {
                throw new PreDispatchRefusal(
                        "TLS_CREDENTIAL_UNAVAILABLE",
                        "Profile TLS material could not be resolved for profile '"
                                + profile.getName() + "'");
            }
            if (tlsCredentials == null) {
                throw new PreDispatchRefusal(
                        "TLS_CREDENTIAL_UNAVAILABLE",
                        "Profile TLS material could not be resolved for profile '"
                                + profile.getName() + "'");
            }
        }
        CallCredentials callCredentials = null;
        if (!endpoint.getCredentialRef().isBlank()) {
            try {
                Metadata initial = credentials.headers(profile, endpoint);
                if (initial == null) {
                    throw new PreDispatchRefusal(
                            "CREDENTIAL_UNAVAILABLE",
                            "Profile credential could not be resolved for profile '"
                                    + profile.getName() + "'");
                }
            } catch (ActionException credFailure) {
                throw new PreDispatchRefusal(
                        "CREDENTIAL_UNAVAILABLE",
                        "Profile credential could not be resolved for profile '"
                                + profile.getName() + "'");
            }
            callCredentials = new EndpointCallCredentials(profile, endpoint, credentials);
        }
        long deadlineMs = resolveDeadlineMillis(profile, methodFullName);
        boolean credentialed = callCredentials != null
                || tlsCredentials != null
                || !auth.resolvedHeaders().keys().isEmpty();
        return new PreparedEndpoint(
                formatTarget(endpoint),
                deadlineMs,
                new OutboundCredentials(tls, tlsCredentials, callCredentials, credentialed));
    }

    private ManagedChannel openChannel(PreparedEndpoint prepared) {
        channels.validateDeadline(prepared.deadlineMs());
        OutboundCredentials creds = prepared.credentials();
        return creds.tlsCredentials() == null
                ? channels.open(prepared.target(), creds.tls())
                : channels.open(prepared.target(), creds.tlsCredentials());
    }

    private static ExternalPublicationProviderServiceGrpc
                    .ExternalPublicationProviderServiceBlockingStub
            configureStub(
                    ExternalPublicationProviderServiceGrpc
                                    .ExternalPublicationProviderServiceBlockingStub
                            stub,
                    PreparedEndpoint prepared,
                    OutboundAuthContext auth) {
        var configured = stub.withDeadlineAfter(prepared.deadlineMs(), TimeUnit.MILLISECONDS);
        if (prepared.credentials().callCredentials() != null) {
            return configured.withCallCredentials(prepared.credentials().callCredentials());
        }
        if (!auth.resolvedHeaders().keys().isEmpty()) {
            Metadata copy = new Metadata();
            copy.merge(auth.resolvedHeaders());
            return configured.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(copy));
        }
        return configured;
    }

    /**
     * Resolves the per-call deadline for a provider method. A configured {@code MethodPolicy}
     * deadline above {@link #DEFAULT_DEADLINE_MS} is intentionally clamped to that bound so one
     * slow provider cannot hold a dispatch worker past the gateway budget; only shorter
     * configured deadlines take effect. Operators needing longer provider calls must raise the
     * gateway bound itself, not the per-method policy.
     */
    private static long resolveDeadlineMillis(ServiceProfile profile, String methodFullName)
            throws PreDispatchRefusal {
        for (MethodPolicy candidate : profile.getMethodPoliciesList()) {
            if (!candidate.getMethod().equals(methodFullName)) {
                continue;
            }
            if (candidate.getApprovalRequired()
                    || candidate.getOperationList().contains(Operation.OPERATION_APPROVAL_REQUIRED)) {
                throw new PreDispatchRefusal(
                        "METHOD_APPROVAL_REQUIRED",
                        "Method '" + methodFullName + "' requires interactive approval in profile '"
                                + profile.getName() + "'");
            }
            Duration configured = candidate.getDeadline();
            if (configured.equals(Duration.getDefaultInstance())) {
                return DEFAULT_DEADLINE_MS;
            }
            long configuredMs = Math.max(
                    1L,
                    java.time.Duration.ofSeconds(configured.getSeconds(), configured.getNanos())
                            .toMillis());
            return Math.min(DEFAULT_DEADLINE_MS, configuredMs);
        }
        return DEFAULT_DEADLINE_MS;
    }

    private static ProviderCallResult.Refused toRefusedResult(ExternalProviderRefusal refused) {
        String code = isSafeDiagnosticCode(refused.getDiagnosticCode())
                ? refused.getDiagnosticCode()
                : "PROVIDER_REFUSED";
        String message = nonBlankOrFallback(refused.getDiagnosticMessage(), code);
        return new ProviderCallResult.Refused(code, message);
    }

    private static boolean isSafeDiagnosticCode(String code) {
        if (code == null || code.isEmpty() || code.length() > 128) {
            return false;
        }
        for (int i = 0; i < code.length(); i++) {
            char c = code.charAt(i);
            boolean ok = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '.'
                    || c == '_'
                    || c == ':'
                    || c == '-';
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    private static String nonBlankOrFallback(String value, String fallback) {
        return (value == null || value.isBlank()) ? fallback : value;
    }

    private static boolean isOutboundDnsPolicyRefusal(Status status) {
        return status.getCode() == Status.Code.UNAVAILABLE
                && status.getDescription() != null
                && status.getDescription().startsWith(OUTBOUND_DNS_REFUSAL_PREFIX);
    }

    private static String formatTarget(ServiceEndpoint endpoint) {
        String host = endpoint.getHost();
        if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
            host = "[" + host + "]";
        }
        return host + ":" + endpoint.getPort();
    }

    private static void shutdownQuietly(ManagedChannel channel) {
        channel.shutdownNow();
        try {
            channel.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private record OutboundCredentials(
            boolean tls,
            ChannelCredentials tlsCredentials,
            CallCredentials callCredentials,
            boolean credentialed) {
    }

    private record PreparedEndpoint(
            String target,
            long deadlineMs,
            OutboundCredentials credentials) {
    }

    private static final class PreDispatchRefusal extends Exception {
        final String code;
        final String message;

        PreDispatchRefusal(String code, String message) {
            super(message);
            this.code = code;
            this.message = message;
        }
    }

    private static final class EndpointCallCredentials extends CallCredentials {
        private final ServiceProfile profile;
        private final ServiceEndpoint endpoint;
        private final ProfileCredentialResolver resolver;

        EndpointCallCredentials(
                ServiceProfile profile,
                ServiceEndpoint endpoint,
                ProfileCredentialResolver resolver) {
            this.profile = profile;
            this.endpoint = endpoint;
            this.resolver = resolver;
        }

        @Override
        public void applyRequestMetadata(
                RequestInfo requestInfo, Executor appExecutor, MetadataApplier applier) {
            final Metadata headers;
            try {
                headers = resolver.headers(profile, endpoint);
                if (headers == null) {
                    applier.fail(Status.UNAUTHENTICATED.withDescription(
                            "profile credential could not be resolved"));
                    return;
                }
            } catch (ActionException | RuntimeException unavailable) {
                applier.fail(Status.UNAUTHENTICATED.withDescription(
                        "profile credential could not be resolved"));
                return;
            }
            applier.apply(headers);
        }
    }
}
