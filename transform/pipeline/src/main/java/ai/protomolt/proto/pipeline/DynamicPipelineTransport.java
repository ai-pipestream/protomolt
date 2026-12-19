package ai.protomolt.proto.pipeline;

import ai.protomolt.proto.grpc.invoke.ChannelFactory;
import ai.protomolt.proto.grpc.invoke.DynamicGrpcCalls;
import ai.protomolt.proto.grpc.invoke.UpstreamStatus;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.workflow.v1.ServiceDependency;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.DynamicMessage;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Descriptor-driven {@link PipelineTransport} over policy-guarded outbound targets or
 * caller-owned gRPC channels.
 *
 * <p>Production callers construct the transport with an {@link EndpointResolver} and an
 * {@link OutboundChannelPolicy} (or {@link ChannelFactory}), which validates scheme, host, port,
 * plaintext/TLS toggles, per-call deadlines, resolved IP addresses, message size caps, and active
 * channel concurrency leases before issuing each RPC. The {@link ChannelResolver} constructors
 * remain an explicit caller-supplied seam for in-process unit tests.</p>
 */
public final class DynamicPipelineTransport implements PipelineTransport {

    /** Durable job ID metadata header stamped on coordinated pipeline RPCs. */
    public static final Metadata.Key<String> JOB_ID_HEADER =
            Metadata.Key.of("x-protomolt-job-id", Metadata.ASCII_STRING_MARSHALLER);

    /** Pipeline step name metadata header stamped on coordinated pipeline RPCs. */
    public static final Metadata.Key<String> STEP_NAME_HEADER =
            Metadata.Key.of("x-protomolt-step-name", Metadata.ASCII_STRING_MARSHALLER);

    /** Fan-out branch ID metadata header stamped on coordinated fan-out branch RPCs. */
    public static final Metadata.Key<String> BRANCH_ID_HEADER =
            Metadata.Key.of("x-protomolt-branch-id", Metadata.ASCII_STRING_MARSHALLER);

    /** Stable idempotency key ({@code jobId/stepName} or {@code jobId/step#index}) header. */
    public static final Metadata.Key<String> OPERATION_ID_HEADER =
            Metadata.Key.of("x-protomolt-operation-id", Metadata.ASCII_STRING_MARSHALLER);

    /** Resolves an opaque service-profile dependency to a caller-managed channel (test seam). */
    @FunctionalInterface
    public interface ChannelResolver {
        Channel resolve(ServiceDependency dependency);
    }

    /** Resolved outbound endpoint target, TLS flag, and optional custom TLS credentials. */
    public record Endpoint(String target, boolean tls, ChannelCredentials credentials,
                           boolean redactErrors) {
        public Endpoint(String target, boolean tls) {
            this(target, tls, null, false);
        }

        public Endpoint(String target, ChannelCredentials credentials) {
            this(target, true, Objects.requireNonNull(credentials, "credentials"), true);
        }

        public Endpoint {
            Objects.requireNonNull(target, "target");
            if (credentials != null && !tls) {
                throw new IllegalArgumentException("custom TLS credentials require tls=true");
            }
        }
    }

    /** Resolves an opaque service-profile dependency to a policy-validated outbound target. */
    @FunctionalInterface
    public interface EndpointResolver {
        Endpoint resolve(ServiceDependency dependency);
    }

    /** Supplies host-owned call metadata, such as credentials, without persisting it. */
    @FunctionalInterface
    public interface MetadataResolver {
        Metadata resolve(ServiceDependency dependency);
    }

    private final ChannelResolver channels;
    private final EndpointResolver endpoints;
    private final ChannelFactory channelFactory;
    private final MetadataResolver metadata;

    /** Creates a transport enforcing {@link OutboundChannelPolicy#defaults()} over {@code endpoints}. */
    public static DynamicPipelineTransport policyBacked(EndpointResolver endpoints) {
        return new DynamicPipelineTransport(endpoints, OutboundChannelPolicy.defaults());
    }

    /** Creates a transport enforcing {@code policy} on every resolved endpoint call. */
    public static DynamicPipelineTransport policyBacked(EndpointResolver endpoints,
                                                        OutboundChannelPolicy policy) {
        return new DynamicPipelineTransport(endpoints, policy);
    }

    /** Creates a transport enforcing {@code policy} on every resolved endpoint call. */
    public DynamicPipelineTransport(EndpointResolver endpoints, OutboundChannelPolicy policy) {
        this(endpoints, policy, dependency -> new Metadata());
    }

    /** Creates a transport enforcing {@code policy} with host-supplied call metadata. */
    public DynamicPipelineTransport(EndpointResolver endpoints, OutboundChannelPolicy policy,
                                    MetadataResolver metadata) {
        this(endpoints, ChannelFactory.standard(Objects.requireNonNull(policy, "policy")), metadata);
    }

    /** Creates a transport backed by a host-managed {@link ChannelFactory} (e.g. pooled TLS). */
    public DynamicPipelineTransport(EndpointResolver endpoints, ChannelFactory channelFactory,
                                    MetadataResolver metadata) {
        this.endpoints = Objects.requireNonNull(endpoints, "endpoints");
        this.channelFactory = Objects.requireNonNull(channelFactory, "channelFactory");
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.channels = null;
    }

    public DynamicPipelineTransport(ChannelResolver channels) {
        this(channels, dependency -> new Metadata());
    }

    public DynamicPipelineTransport(ChannelResolver channels, MetadataResolver metadata) {
        this.channels = Objects.requireNonNull(channels, "channels");
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.endpoints = null;
        this.channelFactory = null;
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
        validateArguments(dependency, method, requests, deadlineMillis, maxResponses);
        Metadata headers = buildHeaders(dependency, context);
        CallOptions options = CallOptions.DEFAULT.withDeadlineAfter(
                deadlineMillis, TimeUnit.MILLISECONDS);

        if (endpoints != null) {
            return invokePolicyEndpoint(dependency, method, requests, deadlineMillis,
                    new CallEnvelope(options, headers, maxResponses));
        }
        Channel channel = Objects.requireNonNull(channels.resolve(dependency),
                "channel resolver returned null");
        return dispatch(channel, method, requests, new CallEnvelope(options, headers, maxResponses),
                false);
    }

    private record CallEnvelope(CallOptions options, Metadata headers, int maxResponses) {
    }

    private static void validateArguments(ServiceDependency dependency,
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
    }

    private Metadata buildHeaders(ServiceDependency dependency, CallContext context) {
        Metadata resolved = Objects.requireNonNull(metadata.resolve(dependency),
                "metadata resolver returned null");
        Metadata headers = new Metadata();
        headers.merge(resolved);
        if (context != null && !context.jobId().isEmpty()) {
            headers.put(JOB_ID_HEADER, context.jobId());
            headers.put(STEP_NAME_HEADER, context.stepName());
            if (!context.branchId().isEmpty()) {
                headers.put(BRANCH_ID_HEADER, context.branchId());
            }
            headers.put(OPERATION_ID_HEADER, context.operationId());
        }
        return headers;
    }

    private List<DynamicMessage> invokePolicyEndpoint(ServiceDependency dependency,
                                                      MethodDescriptor method,
                                                      List<DynamicMessage> requests,
                                                      long deadlineMillis,
                                                      CallEnvelope envelope) {
        Endpoint endpoint = Objects.requireNonNull(endpoints.resolve(dependency),
                "endpoint resolver returned null");
        channelFactory.validateTarget(endpoint.target(), endpoint.tls());
        channelFactory.validateDeadline(deadlineMillis);

        ManagedChannel leased;
        try {
            leased = endpoint.credentials() != null
                    ? Objects.requireNonNull(
                            channelFactory.open(endpoint.target(), endpoint.credentials()),
                            "channel factory returned null")
                    : Objects.requireNonNull(
                            channelFactory.open(endpoint.target(), endpoint.tls()),
                            "channel factory returned null");
        } catch (OutboundChannelPolicyException refused) {
            if (refused.channelLimitExhausted()) {
                throw Status.RESOURCE_EXHAUSTED
                        .withDescription("outbound channel policy rejected step: "
                                + refused.getMessage())
                        .withCause(refused)
                        .asRuntimeException();
            }
            throw refused;
        }
        boolean redact = endpoint.redactErrors() || !envelope.headers().keys().isEmpty();
        try {
            return dispatch(leased, method, requests, envelope, redact);
        } finally {
            leased.shutdown();
        }
    }

    private static List<DynamicMessage> dispatch(Channel channel,
                                                 MethodDescriptor method,
                                                 List<DynamicMessage> requests,
                                                 CallEnvelope envelope,
                                                 boolean redactErrors) {
        try {
            if (!method.isClientStreaming()) {
                return DynamicGrpcCalls.call(channel, method, requests.getFirst(),
                        envelope.options(), envelope.headers(), envelope.maxResponses());
            }
            if (!method.isServerStreaming()) {
                return List.of(DynamicGrpcCalls.callClientStreaming(channel, method,
                        requests.iterator(), envelope.options(), envelope.headers()));
            }
            return DynamicGrpcCalls.callBidiStreaming(channel, method, requests.iterator(),
                    envelope.options(), envelope.headers(), envelope.maxResponses());
        } catch (StatusRuntimeException e) {
            if (redactErrors) {
                throw UpstreamStatus.reply(e.getStatus(), true).asRuntimeException();
            }
            throw e;
        }
    }
}
