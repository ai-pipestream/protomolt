package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.CancelWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.CancelWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.HealthCheckRequest;
import ai.protomolt.proto.delegation.v1.HealthCheckResponse;
import ai.protomolt.proto.delegation.v1.WorkerWorkspaceExecutionServiceGrpc;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.time.Duration;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Private local mTLS gRPC client for {@code WorkerWorkspaceExecutionService}.
 *
 * <p>Connects exclusively to a validated loopback or UDS {@link SidecarWorkloadIdentity.Endpoint}
 * using mutual TLS credentials that verify the server's X.509 workload identity during the TLS
 * handshake.</p>
 */
public final class WorkerSidecarClient implements AutoCloseable {

    private static final Duration DEFAULT_CONTROL_TIMEOUT = Duration.ofSeconds(10);

    private final ManagedChannel channel;
    private final WorkerWorkspaceExecutionServiceGrpc.WorkerWorkspaceExecutionServiceBlockingStub stub;
    private final Duration defaultTimeout;

    private WorkerSidecarClient(ManagedChannel channel, Duration defaultTimeout) {
        this.channel = Objects.requireNonNull(channel, "channel");
        this.stub = WorkerWorkspaceExecutionServiceGrpc.newBlockingStub(channel);
        this.defaultTimeout = Objects.requireNonNull(defaultTimeout, "defaultTimeout");
    }

    /**
     * Connects to a local worker sidecar over mTLS, enforcing {@code serverIdentityPolicy} during
     * the TLS handshake.
     */
    public static WorkerSidecarClient connect(SidecarWorkloadIdentity.Endpoint endpoint,
                                              SidecarWorkloadIdentity.TlsMaterial tls,
                                              SidecarWorkloadIdentity.Policy serverIdentityPolicy,
                                              Duration defaultTimeout) throws IOException {
        Objects.requireNonNull(endpoint, "endpoint");
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(serverIdentityPolicy, "serverIdentityPolicy");
        Objects.requireNonNull(defaultTimeout, "defaultTimeout");
        if (defaultTimeout.isZero() || defaultTimeout.isNegative()) {
            throw new IllegalArgumentException("defaultTimeout must be positive");
        }
        ChannelCredentials credentials = tls.toChannelCredentials(serverIdentityPolicy);
        ManagedChannel channel = endpoint.isUnixSocket()
                ? Grpc.newChannelBuilder("unix://" + endpoint.unixSocketPath(), credentials).build()
                : Grpc.newChannelBuilderForAddress(endpoint.host(), endpoint.port(), credentials)
                        .build();
        return new WorkerSidecarClient(channel, defaultTimeout);
    }

    /** Executes a liveness and identity health probe against the local worker sidecar. */
    public HealthCheckResponse healthCheck() {
        try {
            return stub.withDeadlineAfter(DEFAULT_CONTROL_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)
                    .healthCheck(HealthCheckRequest.getDefaultInstance());
        } catch (StatusRuntimeException e) {
            throw new AgentHostException("worker sidecar health check failed: "
                    + e.getStatus().getCode(), e);
        }
    }

    /**
     * Executes one bounded workspace task turn, forwarding every streamed event to
     * {@code eventConsumer} and returning the terminal {@link ExecuteWorkspaceTaskResponse}.
     */
    public ExecuteWorkspaceTaskResponse executeTask(
            ExecuteWorkspaceTaskRequest request,
            Consumer<ExecuteWorkspaceTaskResponse> eventConsumer) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(eventConsumer, "eventConsumer");
        Duration deadline = request.hasLimits() && request.getLimits().hasTimeout()
                ? Duration.ofSeconds(request.getLimits().getTimeout().getSeconds(),
                        request.getLimits().getTimeout().getNanos())
                : defaultTimeout;
        try {
            Iterator<ExecuteWorkspaceTaskResponse> stream = stub
                    .withDeadlineAfter(deadline.toNanos(), TimeUnit.NANOSECONDS)
                    .executeWorkspaceTask(request);
            ExecuteWorkspaceTaskResponse terminal = null;
            while (stream.hasNext()) {
                ExecuteWorkspaceTaskResponse event = stream.next();
                eventConsumer.accept(event);
                if (event.hasCompleted() || event.hasFailed()) {
                    terminal = event;
                }
            }
            if (terminal == null) {
                throw new AgentHostException("worker sidecar stream ended without terminal event");
            }
            return terminal;
        } catch (StatusRuntimeException e) {
            throw new AgentHostException("worker sidecar execution failed: "
                    + e.getStatus().getCode(), e);
        }
    }

    /** Requests cooperative cancellation of an active workspace task attempt. */
    public CancelWorkspaceTaskResponse cancelTask(CancelWorkspaceTaskRequest request) {
        Objects.requireNonNull(request, "request");
        try {
            return stub.withDeadlineAfter(DEFAULT_CONTROL_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)
                    .cancelWorkspaceTask(request);
        } catch (StatusRuntimeException e) {
            throw new AgentHostException("worker sidecar cancellation failed: "
                    + e.getStatus().getCode(), e);
        }
    }

    @Override
    public void close() {
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
