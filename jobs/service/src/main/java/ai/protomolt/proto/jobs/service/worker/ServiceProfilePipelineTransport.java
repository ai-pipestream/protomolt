package ai.protomolt.proto.jobs.service.worker;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.invoke.ChannelFactory;
import ai.protomolt.proto.grpc.invoke.DynamicGrpcCalls;
import ai.protomolt.proto.grpc.invoke.UpstreamStatus;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.ServiceProfileValidation;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workflow.v1.ServiceDependency;
import ai.protomolt.proto.pipeline.DynamicPipelineTransport;
import ai.protomolt.proto.pipeline.PipelineTransport;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ChannelCredentials;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Policy-enforcing {@link PipelineTransport} for durable pipeline runs.
 *
 * <p>Resolves every {@link ServiceDependency} through the host's {@link ServiceProfileRepository},
 * enforces {@code OutboundChannelPolicy} target, transport, and deadline constraints via
 * {@link ChannelFactory} before opening or reusing a channel, stamps durable operation-identity
 * metadata headers, and closes owned channels when the worker shuts down.
 */
final class ServiceProfilePipelineTransport implements PipelineTransport, AutoCloseable {

    private final PipelineChannelCache channelCache;
    private final ServiceProfileRepository serviceProfiles;
    private final WorkflowRunWorker.EndpointCredentials credentials;
    private final TargetPermits targetPermits;

    ServiceProfilePipelineTransport(ChannelFactory channels,
                                    ServiceProfileRepository serviceProfiles,
                                    WorkflowRunWorker.EndpointCredentials credentials,
                                    TargetPermits targetPermits) {
        this.channelCache = new PipelineChannelCache(channels);
        this.serviceProfiles = serviceProfiles;
        this.credentials = Objects.requireNonNull(credentials, "credentials");
        this.targetPermits = Objects.requireNonNull(targetPermits, "targetPermits");
    }

    @Override
    public List<DynamicMessage> invoke(ServiceDependency dependency,
                                       MethodDescriptor method,
                                       List<DynamicMessage> requests,
                                       long deadlineMillis,
                                       int maxResponses) {
        return invoke(null, dependency, method, requests, deadlineMillis, maxResponses);
    }

    @Override
    public List<DynamicMessage> invoke(CallContext context,
                                       ServiceDependency dependency,
                                       MethodDescriptor method,
                                       List<DynamicMessage> requests,
                                       long deadlineMillis,
                                       int maxResponses) {
        validateInvokeArguments(dependency, method, requests, deadlineMillis, maxResponses);
        long startedNanos = System.nanoTime();

        ServiceProfile profile = resolveProfile(dependency, method);
        ServiceEndpoint endpoint = resolveEndpoint(profile, dependency.getEndpoint());
        long effectiveDeadlineMs =
                applyMethodPolicy(profile, profileMethodName(method), deadlineMillis);
        String target = formatTarget(endpoint);
        boolean tls = endpoint.getTransport() == Transport.TRANSPORT_TLS;
        if ((!endpoint.getTrustRef().isBlank() || !endpoint.getClientCertificateRef().isBlank())
                && !tls) {
            throw new IllegalArgumentException(
                    "trust and client-certificate references require TLS transport");
        }

        Metadata hostHeaders = Objects.requireNonNull(
                credentials.headers(profile, endpoint), "endpoint headers");
        ChannelCredentials customTls = credentials.channelCredentials(profile, endpoint);
        boolean credentialed = !endpoint.getCredentialRef().isBlank() || customTls != null;

        channelCache.validateTargetAndDeadline(target, tls, effectiveDeadlineMs);

        Metadata headers = buildHeaders(hostHeaders, context);
        String methodName = profileMethodName(method);
        // The permit is taken here, once the step is known to call this target, and held
        // only for the call: a step its gate skips, or one that parks, never reaches this.
        Semaphore permit = targetPermits.acquireWithin(target,
                remaining(effectiveDeadlineMs, startedNanos, methodName));
        try {
            PipelineChannelCache.Lease lease = customTls != null
                    ? channelCache.openDedicated(target, customTls)
                    : channelCache.acquireShared(target, tls);
            try {
                return executeCall(lease.channel(), method, requests,
                        remaining(effectiveDeadlineMs, startedNanos, methodName),
                        maxResponses, headers, credentialed);
            } finally {
                lease.release();
            }
        } finally {
            permit.release();
        }
    }

    /**
     * The time left of the step's deadline. Reading the profile, resolving credentials,
     * waiting for a call slot and opening the channel are all part of the step, so what they
     * took comes off its deadline; when nothing is left the call is not made.
     */
    private static long remaining(long deadlineMs, long startedNanos, String methodName) {
        long remainingMs = deadlineMs
                - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
        if (remainingMs <= 0) {
            throw Status.DEADLINE_EXCEEDED
                    .withDescription("deadline of " + deadlineMs + " ms for " + methodName
                            + " passed before the call could start")
                    .asRuntimeException();
        }
        return remainingMs;
    }

    private void validateInvokeArguments(ServiceDependency dependency,
                                         MethodDescriptor method,
                                         List<DynamicMessage> requests,
                                         long deadlineMillis,
                                         int maxResponses) {
        Objects.requireNonNull(dependency, "dependency");
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(requests, "requests");
        if (deadlineMillis <= 0) {
            throw new IllegalArgumentException("deadlineMillis must be positive");
        }
        if (maxResponses <= 0) {
            throw new IllegalArgumentException("maxResponses must be positive");
        }
        if (!method.isClientStreaming() && requests.size() != 1) {
            throw new IllegalArgumentException(method.getFullName()
                    + " takes exactly one request; got " + requests.size());
        }
        if (channelCache.isClosed()) {
            throw new IllegalStateException("pipeline transport is closed");
        }
    }

    private ServiceProfile resolveProfile(ServiceDependency dependency, MethodDescriptor method) {
        if (serviceProfiles == null) {
            throw new OutboundChannelPolicyException(
                    "service profile repository is not configured; cannot resolve pipeline "
                            + "dependency '" + dependency.getAlias() + "' (profile '"
                            + dependency.getServiceProfile() + "')");
        }
        ServiceProfile profile;
        try {
            profile = serviceProfiles.find(dependency.getServiceProfile())
                    .orElseThrow(() -> new IllegalArgumentException(
                            "service profile '" + dependency.getServiceProfile()
                                    + "' was not found"));
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to read service profile '" + dependency.getServiceProfile() + "'", e);
        }
        if (profile.hasSchemaSource()) {
            ServiceProfileValidation.validate(profile);
            verifySchemaIdentity(profile, dependency, method);
        } else {
            ServiceProfileValidation.validateConnectionProfile(profile);
        }
        return profile;
    }

    private static void verifySchemaIdentity(
            ServiceProfile profile,
            ServiceDependency dependency,
            MethodDescriptor method) {
        String serviceName = method.getService().getFullName();
        String derivedServiceFp = DescriptorFingerprints.serviceClosureFingerprint(
                method.getService());
        String declaredServiceFp = dependency.getServiceClosureFingerprintsMap().get(serviceName);
        if (declaredServiceFp != null && !declaredServiceFp.equals(derivedServiceFp)) {
            throw new IllegalArgumentException("pipeline dependency '" + dependency.getAlias()
                    + "' service closure fingerprint '" + declaredServiceFp
                    + "' for service '" + serviceName
                    + "' does not match linked method descriptor fingerprint '"
                    + derivedServiceFp + "'");
        }
        SchemaSource schemaSource = profile.getSchemaSource();
        if (schemaSource.getServiceClosureFingerprintsCount() > 0) {
            String profileServiceFp = schemaSource.getServiceClosureFingerprintsMap()
                    .get(serviceName);
            if (profileServiceFp == null) {
                throw new IllegalArgumentException("service profile '" + profile.getName()
                        + "' schema does not declare service '" + serviceName + "'");
            }
            if (!profileServiceFp.equals(derivedServiceFp)) {
                throw new IllegalArgumentException("service profile '" + profile.getName()
                        + "' service closure fingerprint '" + profileServiceFp
                        + "' for service '" + serviceName
                        + "' does not match pipeline service closure fingerprint '"
                        + derivedServiceFp + "'");
            }
            return;
        }
        String profileFp = schemaSource.getDescriptorFingerprint();
        if (!profileFp.isEmpty()
                && !profileFp.equals(dependency.getDescriptorFingerprint())
                && !profileFp.equals(derivedServiceFp)) {
            throw new IllegalArgumentException("service profile '" + profile.getName()
                    + "' descriptor fingerprint '" + profileFp
                    + "' does not match pipeline dependency fingerprint '"
                    + dependency.getDescriptorFingerprint() + "'");
        }
    }

    private static ServiceEndpoint findEndpoint(ServiceProfile profile, String requested) {
        if (profile.getEndpointsCount() == 0) {
            return null;
        }
        if (requested == null || requested.isBlank()) {
            return profile.getEndpoints(0);
        }
        for (ServiceEndpoint candidate : profile.getEndpointsList()) {
            if (candidate.getName().equals(requested)) {
                return candidate;
            }
        }
        return null;
    }

    private static ServiceEndpoint resolveEndpoint(ServiceProfile profile, String requested) {
        if (profile.getEndpointsCount() == 0) {
            throw new IllegalArgumentException(
                    "service profile '" + profile.getName() + "' defines no endpoints");
        }
        ServiceEndpoint found = findEndpoint(profile, requested);
        if (found == null) {
            throw new IllegalArgumentException("endpoint '" + requested
                    + "' is not in service profile '" + profile.getName() + "'");
        }
        return found;
    }

    /** A method as service profiles name it: {@code package.Service/Method}. */
    private static String profileMethodName(MethodDescriptor method) {
        return method.getService().getFullName() + "/" + method.getName();
    }

    private static long applyMethodPolicy(ServiceProfile profile, String methodFullName,
                                          long deadlineMillis) {
        MethodPolicy matched = null;
        for (MethodPolicy candidate : profile.getMethodPoliciesList()) {
            if (candidate.getMethod().equals(methodFullName)) {
                matched = candidate;
                break;
            }
        }
        if (matched == null) {
            return deadlineMillis;
        }
        if (matched.getApprovalRequired()
                || matched.getOperationList().contains(Operation.OPERATION_APPROVAL_REQUIRED)) {
            throw new IllegalArgumentException("method '" + methodFullName
                    + "' requires approval in service profile '" + profile.getName() + "'");
        }
        Duration configured = matched.getDeadline();
        if (configured.equals(Duration.getDefaultInstance())) {
            return deadlineMillis;
        }
        long configuredMs = Math.max(1L,
                java.time.Duration.ofSeconds(configured.getSeconds(), configured.getNanos())
                        .toMillis());
        return Math.min(deadlineMillis, configuredMs);
    }

    private static String formatTarget(ServiceEndpoint endpoint) {
        String host = endpoint.getHost();
        if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
            host = "[" + host + "]";
        }
        return host + ":" + endpoint.getPort();
    }

    private static Metadata buildHeaders(Metadata hostHeaders, CallContext context) {
        Metadata headers = new Metadata();
        headers.merge(hostHeaders);
        if (context != null && !context.jobId().isEmpty()) {
            headers.put(DynamicPipelineTransport.JOB_ID_HEADER, context.jobId());
            headers.put(DynamicPipelineTransport.STEP_NAME_HEADER, context.stepName());
            if (!context.branchId().isEmpty()) {
                headers.put(DynamicPipelineTransport.BRANCH_ID_HEADER, context.branchId());
            }
            headers.put(DynamicPipelineTransport.OPERATION_ID_HEADER, context.operationId());
        }
        return headers;
    }

    private static List<DynamicMessage> executeCall(Channel channel,
                                                    MethodDescriptor method,
                                                    List<DynamicMessage> requests,
                                                    long deadlineMillis,
                                                    int maxResponses,
                                                    Metadata headers,
                                                    boolean credentialed) {
        CallOptions options = CallOptions.DEFAULT.withDeadlineAfter(
                deadlineMillis, TimeUnit.MILLISECONDS);
        try {
            if (!method.isClientStreaming()) {
                return DynamicGrpcCalls.call(channel, method, requests.getFirst(), options,
                        headers, maxResponses);
            }
            if (!method.isServerStreaming()) {
                return List.of(DynamicGrpcCalls.callClientStreaming(channel, method,
                        requests.iterator(), options, headers));
            }
            return DynamicGrpcCalls.callBidiStreaming(channel, method, requests.iterator(),
                    options, headers, maxResponses);
        } catch (StatusRuntimeException e) {
            if (credentialed) {
                throw UpstreamStatus.reply(e.getStatus(), true).asRuntimeException();
            }
            throw e;
        }
    }

    @Override
    public void close() {
        channelCache.close();
    }
}
