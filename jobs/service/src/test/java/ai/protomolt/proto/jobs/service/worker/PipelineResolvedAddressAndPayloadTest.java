package ai.protomolt.proto.jobs.service.worker;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.grpc.invoke.ChannelFactory;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.jobs.service.WorkflowRunSubmitter;
import ai.protomolt.proto.jobs.service.store.InMemoryWorkflowRunStore;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.jobs.service.worker.PipelinePolicyTestFixture.CompiledSchema;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.workflow.WorkflowRunner;
import com.google.protobuf.Descriptors.FileDescriptor;
import io.grpc.EquivalentAddressGroup;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Metadata;
import io.grpc.NameResolver;
import io.grpc.NameResolverProvider;
import io.grpc.NameResolverRegistry;
import io.grpc.Server;
import io.grpc.StatusOr;
import io.grpc.SynchronizationContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.protomolt.proto.jobs.service.worker.PipelinePolicyTestFixture.PROFILE_NAME;
import static ai.protomolt.proto.jobs.service.worker.PipelinePolicyTestFixture.echoPipeline;
import static ai.protomolt.proto.jobs.service.worker.PipelinePolicyTestFixture.echoSchemaSource;
import static ai.protomolt.proto.jobs.service.worker.PipelinePolicyTestFixture.echoService;
import static ai.protomolt.proto.jobs.service.worker.PipelinePolicyTestFixture.submitPipeline;
import static ai.protomolt.proto.jobs.service.worker.PipelinePolicyTestFixture.workerConfig;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies durable {@link ServiceProfilePipelineTransport} enforcement of
 * {@link OutboundChannelPolicy} resolved-address rules (including default loopback refusal and
 * DNS re-resolution to a private IP), message size caps, and credential secret hygiene.
 */
class PipelineResolvedAddressAndPayloadTest {

    private static CompiledSchema schema;

    @TempDir
    Path workspaceDir;

    private final AtomicInteger calls = new AtomicInteger();
    private Server server;
    private int port;
    private ActionContext context;
    private FileSystemServiceProfileRepository serviceProfiles;
    private SwitchableDnsProvider dnsProvider;

    @BeforeAll
    static void compile() throws Exception {
        schema = PipelinePolicyTestFixture.compileSchema();
    }

    @BeforeEach
    void setUp() throws Exception {
        calls.set(0);
        server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(echoService(schema, calls, null, null))
                .build()
                .start();
        port = server.getPort();
        context = ActionContext.create();
        for (FileDescriptor fd : schema.files()) {
            context.registry().registerFile(fd);
        }
        serviceProfiles = new FileSystemServiceProfileRepository(workspaceDir);
    }

    @AfterEach
    void tearDown() {
        if (dnsProvider != null) {
            NameResolverRegistry.getDefaultRegistry().deregister(dnsProvider);
            dnsProvider = null;
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    private void saveProfile(String host, String credentialRef) throws Exception {
        ServiceEndpoint.Builder ep = ServiceEndpoint.newBuilder()
                .setName("primary")
                .setHost(host)
                .setPort(port)
                .setTransport(Transport.TRANSPORT_PLAINTEXT);
        if (credentialRef != null) {
            ep.setCredentialRef(credentialRef);
        }
        serviceProfiles.save(ServiceProfile.newBuilder()
                .setName(PROFILE_NAME)
                .setSchemaSource(echoSchemaSource(schema))
                .addEndpoints(ep.build())
                .build());
    }

    @Test
    void defaultPolicyRefusesLoopbackAndReResolutionToPrivateAddressFailsClosed() throws Exception {
        saveProfile("127.0.0.1", null);
        InMemoryWorkflowRunStore defaultStore = new InMemoryWorkflowRunStore();
        WorkflowRunSubmitter defaultSubmitter = new WorkflowRunSubmitter(defaultStore, null, 1);
        Pipeline pipeline = echoPipeline(schema, "echo", "primary");
        String blockedJob = submitPipeline(defaultSubmitter, schema, pipeline, "blocked");

        try (WorkflowRunWorker worker = new WorkflowRunWorker(
                defaultStore, context, null, new WorkflowRunner(),
                OutboundChannelPolicy.defaults(), serviceProfiles, null,
                workerConfig("default-loopback", 1, 4))) {
            assertThat(worker.workOnce()).isTrue();
        }
        WorkflowRunRecord blocked = defaultStore.get(UUID.fromString(blockedJob)).orElseThrow();
        assertThat(blocked.status).isEqualTo(WorkflowRunRecord.STATUS_FAILED);
        assertThat(blocked.error).contains("loopback");
        assertThat(calls.get()).isZero();

        dnsProvider = new SwitchableDnsProvider("durable.rebind.example",
                new InetSocketAddress(InetAddress.ofLiteral("127.0.0.1"), port));
        NameResolverRegistry.getDefaultRegistry().register(dnsProvider);
        saveProfile("durable.rebind.example", null);

        OutboundChannelPolicy allowLoopbackOnly = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        InMemoryWorkflowRunStore store = new InMemoryWorkflowRunStore();
        WorkflowRunSubmitter submitter = new WorkflowRunSubmitter(store, null, 1);

        try (WorkflowRunWorker worker = new WorkflowRunWorker(
                store, context, null, new WorkflowRunner(allowLoopbackOnly),
                allowLoopbackOnly, serviceProfiles, null,
                workerConfig("dns-rebind", 1, 4))) {
            String firstJob = submitPipeline(submitter, schema, pipeline, "first");
            assertThat(worker.workOnce()).isTrue();
            assertThat(store.get(UUID.fromString(firstJob)).orElseThrow().status)
                    .isEqualTo(WorkflowRunRecord.STATUS_COMPLETED);
            assertThat(calls.get()).isEqualTo(1);
        }

        // Re-open on a fresh channel after DNS answer flips to a private RFC 1918 IP.
        dnsProvider.setAddress(new InetSocketAddress(InetAddress.ofLiteral("10.99.0.5"), port));
        try (WorkflowRunWorker worker = new WorkflowRunWorker(
                store, context, null, new WorkflowRunner(allowLoopbackOnly),
                allowLoopbackOnly, serviceProfiles, null,
                workerConfig("dns-rebind-2", 1, 4))) {
            String secondJob = submitPipeline(submitter, schema, pipeline, "second");
            assertThat(worker.workOnce()).isTrue();
            WorkflowRunRecord rebound = store.get(UUID.fromString(secondJob)).orElseThrow();
            assertThat(rebound.status).isIn(
                    WorkflowRunRecord.STATUS_DEAD, WorkflowRunRecord.STATUS_FAILED);
            assertThat(rebound.error).contains("private");
            assertThat(calls.get()).isEqualTo(1);
        }
    }

    @Test
    void enforcesMessagePayloadCapAndDoesNotLeakBearerSecretOnFailure() throws Exception {
        String token = "ultra-secret-durable-pipeline-token";
        AtomicBoolean suppliedCredentials = new AtomicBoolean();

        saveProfile("127.0.0.1", null);
        OutboundChannelPolicy tinyCap = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxOutboundMessageBytes(16)
                .build();
        InMemoryWorkflowRunStore capStore = new InMemoryWorkflowRunStore();
        WorkflowRunSubmitter capSubmitter = new WorkflowRunSubmitter(capStore, null, 1);
        Pipeline pipeline = echoPipeline(schema, "echo", "primary");
        String oversizedJob = submitPipeline(capSubmitter, schema, pipeline,
                "payload-exceeding-sixteen-bytes");
        try (WorkflowRunWorker worker = new WorkflowRunWorker(
                capStore, context, null, new WorkflowRunner(tinyCap),
                tinyCap, serviceProfiles, null, workerConfig("payload-cap", 1, 4))) {
            assertThat(worker.workOnce()).isTrue();
        }
        WorkflowRunRecord oversized = capStore.get(UUID.fromString(oversizedJob)).orElseThrow();
        assertThat(oversized.status).isIn(
                WorkflowRunRecord.STATUS_DEAD, WorkflowRunRecord.STATUS_FAILED);
        assertThat(oversized.error).contains("RESOURCE_EXHAUSTED");
        assertThat(calls.get()).isZero();

        dnsProvider = new SwitchableDnsProvider("secret.rebind.example",
                new InetSocketAddress(InetAddress.ofLiteral("10.99.0.5"), port));
        NameResolverRegistry.getDefaultRegistry().register(dnsProvider);
        saveProfile("secret.rebind.example", "env:PIPELINE_SECRET");
        InMemoryWorkflowRunStore secretStore = new InMemoryWorkflowRunStore();
        WorkflowRunSubmitter secretSubmitter = new WorkflowRunSubmitter(secretStore, null, 1);
        String secretJob = submitPipeline(secretSubmitter, schema, pipeline, "hi");
        WorkflowRunWorker.EndpointCredentials creds = new WorkflowRunWorker.EndpointCredentials() {
            @Override
            public Metadata headers(ServiceProfile profile, ServiceEndpoint endpoint) {
                Metadata md = new Metadata();
                md.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER),
                        "Bearer " + token);
                suppliedCredentials.set(true);
                return md;
            }
        };
        try (WorkflowRunWorker worker = new WorkflowRunWorker(
                secretStore, context, null, new WorkflowRunner(),
                ChannelFactory.standard(OutboundChannelPolicy.defaults()),
                serviceProfiles, null, creds, workerConfig("secret-hygiene", 1, 4))) {
            assertThat(worker.workOnce()).isTrue();
        }
        WorkflowRunRecord failedSecret = secretStore.get(UUID.fromString(secretJob)).orElseThrow();
        assertThat(failedSecret.status).isIn(
                WorkflowRunRecord.STATUS_DEAD, WorkflowRunRecord.STATUS_FAILED);
        assertThat(suppliedCredentials).isTrue();
        assertThat(failedSecret.error).contains("UNAVAILABLE").doesNotContain(token, "10.99.0.5");
        assertThat(calls.get()).isZero();
    }

    private static final class SwitchableDnsProvider extends NameResolverProvider {
        private final String matchedHost;
        private volatile InetSocketAddress current;

        private SwitchableDnsProvider(String matchedHost, InetSocketAddress initial) {
            this.matchedHost = matchedHost;
            this.current = initial;
        }

        private void setAddress(InetSocketAddress updated) {
            this.current = updated;
        }

        @Override
        public NameResolver newNameResolver(URI targetUri, NameResolver.Args args) {
            if (!"dns".equals(targetUri.getScheme())) {
                return null;
            }
            String authority = targetUri.getPath().substring(1);
            if (!authority.startsWith(matchedHost + ":")) {
                return null;
            }
            SynchronizationContext sync = args.getSynchronizationContext();
            return new NameResolver() {
                @Override
                public String getServiceAuthority() {
                    return authority;
                }

                @Override
                public void start(Listener2 listener) {
                    ResolutionResult result = ResolutionResult.newBuilder()
                            .setAddressesOrError(StatusOr.fromValue(
                                    List.of(new EquivalentAddressGroup(current))))
                            .build();
                    sync.execute(() -> listener.onResult2(result));
                }

                @Override
                public void shutdown() {
                }
            };
        }

        @Override
        public String getDefaultScheme() {
            return "dns";
        }

        @Override
        protected boolean isAvailable() {
            return true;
        }

        @Override
        protected int priority() {
            return 6;
        }
    }
}
