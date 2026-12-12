package ai.protomolt.proto.jobs.service.worker;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.descriptors.GoogleDescriptorLoader;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.jobs.service.PipelineJobCoordinator;
import ai.protomolt.proto.jobs.service.WorkflowRunSubmitter;
import ai.protomolt.proto.jobs.service.actions.SubmitPipelineAction;
import ai.protomolt.proto.jobs.service.store.InMemoryWorkflowRunStore;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.PipelineSubmission;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.workflow.WorkflowRunner;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.Server;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.AUDIT_SERVICE_FQN;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.COMMON_MONEY_V1;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.ORDER_SERVICE_FQN;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.ORDER_SERVICE_V1;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.UNRELATED_AUDIT_PROTO;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.actionContext;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.buildSubmitPipelineRequest;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.compile;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.compileOrderPipeline;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.findFile;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.handAuthoredRootOnlyPipeline;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.loopbackPolicy;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.quoteInput;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.registerViaReflection;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.runOnce;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.saveProfileWithoutServiceClosureFingerprints;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.startReflectedServer;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.withSourceCommentsAndOrder;
import static ai.protomolt.proto.jobs.service.worker.ServiceProfileSchemaIdentityFixture.workerConfig;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end verification of canonical transitive service-closure schema identity across
 * reflected {@link ServiceProfile} registrations and durable {@link Pipeline} runs.
 */
class ServiceProfileSchemaIdentityTest {

    @TempDir
    Path workspaceDir;

    private final List<Server> servers = new ArrayList<>();

    @AfterEach
    void shutDownServers() throws Exception {
        for (Server server : servers) {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        servers.clear();
    }

    @Test
    void reflectedMultiServiceProfileAcceptsEquivalentSingleServicePipelineWithSourceInfoAndReorderedFiles()
            throws Exception {
        CompiledProtos serverProtos = compile(Map.of(
                "audit/v1/audit.proto", UNRELATED_AUDIT_PROTO,
                "common/v1/money.proto", COMMON_MONEY_V1,
                "orders/v1/order_service.proto", ORDER_SERVICE_V1));
        AtomicInteger orderCalls = new AtomicInteger();
        AtomicInteger auditCalls = new AtomicInteger();

        // Advertise AuditService before OrderService and strip all SourceCodeInfo on reflection
        // responses while serving files in reverse discovery order.
        Server server = track(startReflectedServer(
                serverProtos,
                List.of(AUDIT_SERVICE_FQN, ORDER_SERVICE_FQN),
                orderCalls,
                auditCalls));

        FileSystemServiceProfileRepository repository =
                new FileSystemServiceProfileRepository(workspaceDir);
        ServiceProfile registered = registerViaReflection(repository, server.getPort());
        assertThat(registered.getSchemaSource().getServiceClosureFingerprintsMap())
                .containsKeys(ORDER_SERVICE_FQN, AUDIT_SERVICE_FQN);

        // Compile pipeline schema containing ONLY OrderService and its transitive import,
        // attach SourceCodeInfo comments to every file, and reverse file order.
        FileDescriptorSet commentedPipelineSet = withSourceCommentsAndOrder(
                compile(Map.of(
                        "orders/v1/order_service.proto", ORDER_SERVICE_V1,
                        "common/v1/money.proto", COMMON_MONEY_V1)).descriptorSet(),
                List.of("orders/v1/order_service.proto", "common/v1/money.proto"));
        List<FileDescriptor> pipelineFiles =
                GoogleDescriptorLoader.fromDescriptorSet(commentedPipelineSet);

        // Notice whole-bundle fingerprints deliberately differ: the reflected server includes
        // AuditService without comments, while the pipeline has OrderService only with comments.
        Pipeline compiledPipeline = compileOrderPipeline(pipelineFiles);
        assertThat(registered.getSchemaSource().getDescriptorFingerprint())
                .isNotEqualTo(compiledPipeline.getDescriptorFingerprint());

        InMemoryWorkflowRunStore store = new InMemoryWorkflowRunStore();
        OutboundChannelPolicy policy = loopbackPolicy(server.getPort());
        ActionContext context = actionContext(pipelineFiles);

        // Path 1: WorkflowCompiler -> WorkflowPipelineCompiler -> WorkflowRunSubmitter.
        WorkflowRunSubmitter submitter = new WorkflowRunSubmitter(store, null, 2);
        DynamicMessage input = quoteInput(pipelineFiles, "widget-42", "USD", 1900L);
        WorkflowRunSubmitter.Outcome compiledOutcome =
                submitter.submitPipeline(compiledPipeline, pipelineFiles, input, null);
        assertThat(compiledOutcome.ok()).as(compiledOutcome.error()).isTrue();

        // Path 2: Wire submit-pipeline action with root_files covering ONLY order_service.proto.
        // The authored ServiceDependency declares the OrderService closure fingerprint.
        FileDescriptor orderRootOnly = findFile(pipelineFiles, "orders/v1/order_service.proto");
        Pipeline rootOnlyPipeline = handAuthoredRootOnlyPipeline(orderRootOnly);
        SubmitPipelineAction submitAction = new SubmitPipelineAction(store, 2);
        Message wireRequest = buildSubmitPipelineRequest(
                submitAction.requestType(),
                rootOnlyPipeline,
                commentedPipelineSet,
                List.of("orders/v1/order_service.proto"),
                input.toByteString());
        Message wireReply = submitAction.execute(wireRequest, context);
        assertThat((Boolean) wireReply.getField(
                wireReply.getDescriptorForType().findFieldByName("ok"))).isTrue();
        String wireJobId = (String) wireReply.getField(
                wireReply.getDescriptorForType().findFieldByName("job_id"));

        try (WorkflowRunWorker worker = new WorkflowRunWorker(
                store, context, null, new WorkflowRunner(policy),
                policy, repository, null, workerConfig())) {
            assertThat(worker.workOnce()).isTrue();
            assertThat(worker.workOnce()).isTrue();
        }

        WorkflowRunRecord firstCompleted =
                store.get(UUID.fromString(compiledOutcome.jobId())).orElseThrow();
        assertThat(firstCompleted.status).as(firstCompleted.error)
                .isEqualTo(WorkflowRunRecord.STATUS_COMPLETED);
        JsonNode firstResult = PipelineJobCoordinator.view(firstCompleted).result();
        assertThat(firstResult.path("summary").asText()).isEqualTo("widget-42:USD:1900");

        WorkflowRunRecord secondCompleted = store.get(UUID.fromString(wireJobId)).orElseThrow();
        assertThat(secondCompleted.status).as(secondCompleted.error)
                .isEqualTo(WorkflowRunRecord.STATUS_COMPLETED);
        JsonNode secondResult = PipelineJobCoordinator.view(secondCompleted).result();
        assertThat(secondResult.path("summary").asText()).isEqualTo("widget-42:USD:1900");
        assertThat(orderCalls.get()).isEqualTo(2);
        assertThat(auditCalls.get()).isZero();
    }

    @Test
    void refusesWhenTargetServiceSchemaDiffersDirectlyOrInTransitiveImportOrIsAbsent()
            throws Exception {
        FileDescriptorSet pipelineSet = compile(Map.of(
                "common/v1/money.proto", COMMON_MONEY_V1,
                "orders/v1/order_service.proto", ORDER_SERVICE_V1)).descriptorSet();
        List<FileDescriptor> pipelineFiles = GoogleDescriptorLoader.fromDescriptorSet(pipelineSet);
        PipelineSubmission submission = new PipelineSubmission(
                compileOrderPipeline(pipelineFiles),
                pipelineFiles,
                quoteInput(pipelineFiles, "sku-1", "EUR", 500L));

        // Variant 1: Server's OrderService changed field type on QuoteRequest.
        String changedDirectFieldOrderProto = """
                syntax = "proto3";
                package jobs.schema.orders.v1;

                import "common/v1/money.proto";

                message QuoteRequest {
                  int32 sku = 1;
                  jobs.schema.common.v1.Money price = 2;
                }

                message QuoteResponse {
                  string summary = 1;
                }

                service OrderService {
                  rpc Quote(QuoteRequest) returns (QuoteResponse);
                }
                """;
        assertRefusedBeforeCallingServer(
                workspaceDir.resolve("direct-field-drift"),
                compile(Map.of(
                        "common/v1/money.proto", COMMON_MONEY_V1,
                        "orders/v1/order_service.proto", changedDirectFieldOrderProto)),
                List.of(ORDER_SERVICE_FQN),
                submission,
                "service closure fingerprint");

        // Variant 2: Server's transitive imported common/v1/money.proto changed field type.
        String changedImportedMoneyProto = """
                syntax = "proto3";
                package jobs.schema.common.v1;

                message Money {
                  string currency = 1;
                  double units = 2;
                }
                """;
        assertRefusedBeforeCallingServer(
                workspaceDir.resolve("imported-field-drift"),
                compile(Map.of(
                        "common/v1/money.proto", changedImportedMoneyProto,
                        "orders/v1/order_service.proto", ORDER_SERVICE_V1)),
                List.of(ORDER_SERVICE_FQN),
                submission,
                "service closure fingerprint");

        // Variant 3: Server's OrderService changed RPC output message type.
        String changedRpcSignatureProto = """
                syntax = "proto3";
                package jobs.schema.orders.v1;

                import "common/v1/money.proto";

                message QuoteRequest {
                  string sku = 1;
                  jobs.schema.common.v1.Money price = 2;
                }

                message QuoteResponse {
                  string summary = 1;
                }

                service OrderService {
                  rpc Quote(QuoteRequest) returns (jobs.schema.common.v1.Money);
                }
                """;
        assertRefusedBeforeCallingServer(
                workspaceDir.resolve("rpc-signature-drift"),
                compile(Map.of(
                        "common/v1/money.proto", COMMON_MONEY_V1,
                        "orders/v1/order_service.proto", changedRpcSignatureProto)),
                List.of(ORDER_SERVICE_FQN),
                submission,
                "service closure fingerprint");

        // Variant 4: Reflected server advertises only AuditService and not OrderService.
        assertRefusedBeforeCallingServer(
                workspaceDir.resolve("missing-service"),
                compile(Map.of("audit/v1/audit.proto", UNRELATED_AUDIT_PROTO)),
                List.of(AUDIT_SERVICE_FQN),
                submission,
                "does not declare service '" + ORDER_SERVICE_FQN + "'");
    }

    @Test
    void profileWithOnlyDescriptorFingerprintIsRefusedBeforeCallingServer()
            throws Exception {
        CompiledProtos protos = compile(Map.of(
                "common/v1/money.proto", COMMON_MONEY_V1,
                "orders/v1/order_service.proto", ORDER_SERVICE_V1));
        AtomicInteger orderCalls = new AtomicInteger();
        Server server = track(startReflectedServer(
                protos, List.of(ORDER_SERVICE_FQN), orderCalls, new AtomicInteger()));

        List<FileDescriptor> pipelineFiles = protos.fileDescriptors();
        Pipeline pipeline = compileOrderPipeline(pipelineFiles);
        PipelineSubmission submission = new PipelineSubmission(
                pipeline,
                pipelineFiles,
                quoteInput(pipelineFiles, "sku-whole-set", "GBP", 900L));
        OutboundChannelPolicy policy = loopbackPolicy(server.getPort());

        FileSystemServiceProfileRepository wholeSetRepo =
                new FileSystemServiceProfileRepository(workspaceDir.resolve("whole-set"));
        saveProfileWithoutServiceClosureFingerprints(
                wholeSetRepo, server.getPort(), pipeline.getDescriptorFingerprint());
        WorkflowRunRecord wholeSetRun = runOnce(wholeSetRepo, policy, submission);
        assertThat(wholeSetRun.status).isEqualTo(WorkflowRunRecord.STATUS_FAILED);
        assertThat(wholeSetRun.error)
                .contains("has no service closure fingerprints")
                .contains("service-refresh");
        assertThat(orderCalls.get()).isZero();

        FileDescriptorSet commentedSet = withSourceCommentsAndOrder(
                protos.descriptorSet(),
                List.of("orders/v1/order_service.proto", "common/v1/money.proto"));
        List<FileDescriptor> commentedFiles = GoogleDescriptorLoader.fromDescriptorSet(commentedSet);
        PipelineSubmission commentedSubmission = new PipelineSubmission(
                compileOrderPipeline(commentedFiles),
                commentedFiles,
                quoteInput(commentedFiles, "sku-stripped", "GBP", 950L));
        String strippedSingleServiceFp =
                DescriptorFingerprints.canonicalFingerprint(protos.descriptorSet());
        assertThat(strippedSingleServiceFp).isEqualTo(
                DescriptorFingerprints.serviceClosureFingerprint(
                        findFile(pipelineFiles, "orders/v1/order_service.proto")
                                .findServiceByName("OrderService")));
        FileSystemServiceProfileRepository strippedRepo =
                new FileSystemServiceProfileRepository(workspaceDir.resolve("stripped-single-service"));
        saveProfileWithoutServiceClosureFingerprints(
                strippedRepo, server.getPort(), strippedSingleServiceFp);
        WorkflowRunRecord strippedRun = runOnce(strippedRepo, policy, commentedSubmission);
        assertThat(strippedRun.status).isEqualTo(WorkflowRunRecord.STATUS_FAILED);
        assertThat(strippedRun.error)
                .contains("has no service closure fingerprints")
                .contains("service-refresh");
        assertThat(orderCalls.get()).isZero();

        FileSystemServiceProfileRepository mismatchRepo =
                new FileSystemServiceProfileRepository(workspaceDir.resolve("mismatched-fingerprint"));
        saveProfileWithoutServiceClosureFingerprints(
                mismatchRepo, server.getPort(), "f".repeat(64));
        WorkflowRunRecord mismatchRun = runOnce(mismatchRepo, policy, submission);
        assertThat(mismatchRun.status).isEqualTo(WorkflowRunRecord.STATUS_FAILED);
        assertThat(mismatchRun.error)
                .contains("has no service closure fingerprints")
                .contains("service-refresh");
        assertThat(orderCalls.get()).isZero();
    }

    @Test
    void pipelineDependencyWithoutServiceClosureFingerprintIsRefusedBeforeCallingServer()
            throws Exception {
        CompiledProtos protos = compile(Map.of(
                "common/v1/money.proto", COMMON_MONEY_V1,
                "orders/v1/order_service.proto", ORDER_SERVICE_V1));
        AtomicInteger orderCalls = new AtomicInteger();
        Server server = track(startReflectedServer(
                protos, List.of(ORDER_SERVICE_FQN), orderCalls, new AtomicInteger()));
        FileSystemServiceProfileRepository repository =
                new FileSystemServiceProfileRepository(workspaceDir.resolve("missing-dep-closure"));
        registerViaReflection(repository, server.getPort());

        List<FileDescriptor> pipelineFiles = protos.fileDescriptors();
        Pipeline pipeline = compileOrderPipeline(pipelineFiles);
        Pipeline withoutClosure = pipeline.toBuilder()
                .setDependencies(0, pipeline.getDependencies(0).toBuilder()
                        .clearServiceClosureFingerprints()
                        .build())
                .build();
        DynamicMessage input = quoteInput(pipelineFiles, "sku-missing-dep", "USD", 100L);

        InMemoryWorkflowRunStore store = new InMemoryWorkflowRunStore();
        WorkflowRunSubmitter submitter = new WorkflowRunSubmitter(store, null, 2);
        WorkflowRunSubmitter.Outcome submitOutcome =
                submitter.submitPipeline(withoutClosure, pipelineFiles, input, null);
        assertThat(submitOutcome.ok()).isFalse();
        assertThat(submitOutcome.error()).contains("does not declare a service closure fingerprint");

        SubmitPipelineAction submitAction = new SubmitPipelineAction(store, 2);
        Message wireReply = submitAction.execute(
                buildSubmitPipelineRequest(
                        submitAction.requestType(),
                        withoutClosure,
                        protos.descriptorSet(),
                        List.of("orders/v1/order_service.proto", "common/v1/money.proto"),
                        input.toByteString()),
                actionContext(pipelineFiles));
        assertThat((Boolean) wireReply.getField(
                wireReply.getDescriptorForType().findFieldByName("ok"))).isFalse();
        assertThat((String) wireReply.getField(
                wireReply.getDescriptorForType().findFieldByName("error")))
                .contains("does not declare a service closure fingerprint");

        var quoteMethod = findFile(pipelineFiles, "orders/v1/order_service.proto")
                .findServiceByName("OrderService")
                .findMethodByName("Quote");
        try (ServiceProfilePipelineTransport transport = new ServiceProfilePipelineTransport(
                ai.protomolt.proto.grpc.invoke.ChannelFactory.standard(
                        loopbackPolicy(server.getPort())),
                repository,
                WorkflowRunWorker.EndpointCredentials.NONE,
                new TargetPermits(2))) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> transport.invoke(
                            withoutClosure.getDependencies(0),
                            quoteMethod,
                            List.of(input),
                            5_000L,
                            1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not declare a service closure fingerprint");
        }
        assertThat(orderCalls.get()).isZero();
    }

    private void assertRefusedBeforeCallingServer(
            Path repoDir,
            CompiledProtos serverProtos,
            List<String> advertisedServices,
            PipelineSubmission submission,
            String expectedErrorSubstring) throws Exception {
        AtomicInteger orderCalls = new AtomicInteger();
        AtomicInteger auditCalls = new AtomicInteger();
        Server server = track(startReflectedServer(
                serverProtos, advertisedServices, orderCalls, auditCalls));
        FileSystemServiceProfileRepository repository =
                new FileSystemServiceProfileRepository(repoDir);
        registerViaReflection(repository, server.getPort());

        WorkflowRunRecord record = runOnce(
                repository,
                loopbackPolicy(server.getPort()),
                submission);
        assertThat(record.status).isEqualTo(WorkflowRunRecord.STATUS_FAILED);
        assertThat(record.error).contains(expectedErrorSubstring);
        assertThat(orderCalls.get()).isZero();
        assertThat(auditCalls.get()).isZero();
    }

    private Server track(Server server) {
        servers.add(server);
        return server;
    }
}
