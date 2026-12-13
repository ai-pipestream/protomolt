package ai.protomolt.proto.jobs.service.worker;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.invoke.ChannelFactory;
import ai.protomolt.proto.grpc.invoke.DynamicGrpcCalls;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.ServiceProfileValidation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workflow.v1.ServiceDependency;
import ai.protomolt.proto.grpc.workflow.v1.StepCompletion;
import ai.protomolt.proto.grpc.workflow.v1.TypedEdge;
import ai.protomolt.proto.grpc.workflow.v1.Workflow;
import ai.protomolt.proto.grpc.workspace.ServiceWorkspaceActions;
import ai.protomolt.proto.jobs.service.WorkflowRunSubmitter;
import ai.protomolt.proto.jobs.service.WorkflowRunsConfig;
import ai.protomolt.proto.jobs.service.store.InMemoryWorkflowRunStore;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.pipeline.WorkflowPipelineCompiler;
import ai.protomolt.proto.pipeline.v1.EdgeCardinality;
import ai.protomolt.proto.pipeline.v1.GrpcCallStep;
import ai.protomolt.proto.pipeline.v1.MethodShape;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.pipeline.v1.PipelineStep;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import ai.protomolt.proto.workflow.CompiledWorkflow;
import ai.protomolt.proto.workflow.WorkflowCompiler;
import ai.protomolt.proto.workflow.WorkflowRunner;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.protobuf.ProtoFileDescriptorSupplier;
import io.grpc.reflection.v1.ErrorResponse;
import io.grpc.reflection.v1.FileDescriptorResponse;
import io.grpc.reflection.v1.ListServiceResponse;
import io.grpc.reflection.v1.ServerReflectionGrpc;
import io.grpc.reflection.v1.ServerReflectionRequest;
import io.grpc.reflection.v1.ServerReflectionResponse;
import io.grpc.reflection.v1.ServiceResponse;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared reflected gRPC server, profile registration, and pipeline compilation helpers for
 * {@link ServiceProfileSchemaIdentityTest}.
 */
final class ServiceProfileSchemaIdentityFixture {

    static final String PROFILE_NAME = "orders-endpoint";
    static final String ORDER_SERVICE_FQN = "jobs.schema.orders.v1.OrderService";
    static final String AUDIT_SERVICE_FQN = "jobs.schema.audit.v1.AuditService";

    static final String COMMON_MONEY_V1 = """
            syntax = "proto3";
            package jobs.schema.common.v1;

            message Money {
              string currency = 1;
              int64 units = 2;
            }
            """;

    static final String ORDER_SERVICE_V1 = """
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
              rpc Quote(QuoteRequest) returns (QuoteResponse);
            }
            """;

    static final String UNRELATED_AUDIT_PROTO = """
            syntax = "proto3";
            package jobs.schema.audit.v1;

            message AuditPing {
              string actor = 1;
            }

            message AuditAck {
              bool recorded = 1;
            }

            service AuditService {
              rpc Record(AuditPing) returns (AuditAck);
            }
            """;

    private static final ObjectMapper JSON = new ObjectMapper();

    record PipelineSubmission(
            Pipeline pipeline,
            List<FileDescriptor> files,
            DynamicMessage input) {
    }

    private ServiceProfileSchemaIdentityFixture() {
    }

    static WorkflowRunRecord runOnce(
            FileSystemServiceProfileRepository repository,
            OutboundChannelPolicy policy,
            PipelineSubmission submission) {
        InMemoryWorkflowRunStore store = new InMemoryWorkflowRunStore();
        WorkflowRunSubmitter submitter = new WorkflowRunSubmitter(store, null, 2);
        WorkflowRunSubmitter.Outcome submitted = submitter.submitPipeline(
                submission.pipeline(), submission.files(), submission.input(), null);
        assertThat(submitted.ok()).as(submitted.error()).isTrue();
        ActionContext context = actionContext(submission.files());
        try (WorkflowRunWorker worker = new WorkflowRunWorker(
                store, context, null, new WorkflowRunner(policy),
                policy, repository, null, workerConfig())) {
            assertThat(worker.workOnce()).isTrue();
        }
        return store.get(UUID.fromString(submitted.jobId())).orElseThrow();
    }

    static void saveProfileWithoutServiceClosureFingerprints(
            FileSystemServiceProfileRepository repository,
            int port,
            String fingerprint) throws Exception {
        repository.save(ServiceProfile.newBuilder()
                .setName(PROFILE_NAME)
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef("descriptor-fingerprint-only")
                        .setDescriptorFingerprint(fingerprint)
                        .setDescriptorArtifactRef("sha256:" + fingerprint)
                        .build())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("local")
                        .setHost("127.0.0.1")
                        .setPort(port)
                        .setTransport(Transport.TRANSPORT_PLAINTEXT)
                        .build())
                .build());
    }

    static ServiceProfile registerViaReflection(
            FileSystemServiceProfileRepository repository,
            int port) throws Exception {
        OutboundChannelPolicy allowLoopback = loopbackPolicy(port);
        ActionCatalog catalog = ServiceWorkspaceActions.register(
                ActionCatalog.defaults(ActionContext.create()),
                repository,
                ChannelFactory.standard(allowLoopback));
        ObjectNode request = JSON.createObjectNode();
        ObjectNode profile = request.putObject("profile");
        profile.put("name", PROFILE_NAME);
        profile.put("description", "Reflected multi-service endpoint");
        ObjectNode endpoint = profile.putArray("endpoints").addObject();
        endpoint.put("name", "local");
        endpoint.put("host", "127.0.0.1");
        endpoint.put("port", port);
        endpoint.put("transport", "TRANSPORT_PLAINTEXT");
        request.put("endpoint", "local");
        request.put("deadlineMs", 5_000);
        ObjectNode response = catalog.execute("service-register", request);
        assertThat(response.path("ok").asBoolean()).as(response.toString()).isTrue();
        return repository.find(PROFILE_NAME).orElseThrow();
    }

    static Server startReflectedServer(
            CompiledProtos protos,
            List<String> advertisedOrder,
            AtomicInteger orderCalls,
            AtomicInteger auditCalls) throws Exception {
        var builder = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create());
        if (protos.descriptorFor("orders/v1/order_service.proto").isPresent()) {
            builder.addService(orderServiceDefinition(
                    protos.descriptorFor("orders/v1/order_service.proto").orElseThrow(),
                    orderCalls));
        }
        if (protos.descriptorFor("audit/v1/audit.proto").isPresent()) {
            builder.addService(auditServiceDefinition(
                    protos.descriptorFor("audit/v1/audit.proto").orElseThrow(),
                    auditCalls));
        }
        builder.addService(
                new DeterministicOrderReflectionService(protos.fileDescriptors(), advertisedOrder));
        return builder.build().start();
    }

    static Pipeline compileOrderPipeline(List<FileDescriptor> files) {
        FileDescriptor orderFile = findFile(files, "orders/v1/order_service.proto");
        Descriptor requestType = orderFile.findMessageTypeByName("QuoteRequest");
        MethodDescriptor quoteMethod = orderFile.findServiceByName("OrderService")
                .findMethodByName("Quote");
        CompiledWorkflow compiledWorkflow = new CompiledWorkflow(
                "quote-order",
                files,
                requestType,
                15_000,
                List.of(CompiledWorkflow.Step.grpc(
                        "quote",
                        "127.0.0.1:9090",
                        false,
                        quoteMethod,
                        null,
                        List.of("sku = input.sku", "price = input.price"),
                        List.of(),
                        false,
                        0,
                        "")),
                null);
        Workflow workflow = WorkflowCompiler.compile(compiledWorkflow);
        Workflow rebound = workflow.toBuilder()
                .setDependencies(0, workflow.getDependencies(0).toBuilder()
                        .setServiceProfile(PROFILE_NAME)
                        .setEndpoint("local")
                        .build())
                .build();
        return WorkflowPipelineCompiler.compile(rebound, files);
    }

    static Pipeline handAuthoredRootOnlyPipeline(FileDescriptor orderRootOnly) {
        String rootFp = ServiceProfileValidation.sha256(
                FileDescriptorSet.newBuilder()
                        .addFile(orderRootOnly.toProto())
                        .build()
                        .toByteArray());
        String serviceClosureFp = DescriptorFingerprints.serviceClosureFingerprint(
                orderRootOnly.findServiceByName("OrderService"));
        return Pipeline.newBuilder()
                .setName("wire-quote-order")
                .setInputType("jobs.schema.orders.v1.QuoteRequest")
                .setDescriptorFingerprint(rootFp)
                .setMaxStreamMessages(8)
                .setDeadline(com.google.protobuf.Duration.newBuilder().setSeconds(15).build())
                .addDependencies(ServiceDependency.newBuilder()
                        .setAlias("orders")
                        .setServiceProfile(PROFILE_NAME)
                        .setEndpoint("local")
                        .setDescriptorFingerprint(rootFp)
                        .putServiceClosureFingerprints(ORDER_SERVICE_FQN, serviceClosureFp)
                        .build())
                .addSteps(PipelineStep.newBuilder()
                        .setName("quote")
                        .setDependency("orders")
                        .setGrpcCall(GrpcCallStep.newBuilder()
                                .setMethod(ORDER_SERVICE_FQN + "/Quote")
                                .setMethodShape(MethodShape.METHOD_SHAPE_UNARY)
                                .setEdge(TypedEdge.newBuilder()
                                        .addSources("input")
                                        .setProduceType("jobs.schema.orders.v1.QuoteRequest")
                                        .addRules("sku = input.sku")
                                        .addRules("price = input.price")
                                        .build())
                                .setEdgeCardinality(EdgeCardinality.EDGE_CARDINALITY_ONE)
                                .setOutputCardinality(EdgeCardinality.EDGE_CARDINALITY_ONE)
                                .setCompletion(StepCompletion.STEP_COMPLETION_LIVE)
                                .build())
                        .build())
                .build();
    }

    static Message buildSubmitPipelineRequest(
            Descriptor requestType,
            Pipeline pipeline,
            FileDescriptorSet descriptorSet,
            List<String> rootFiles,
            ByteString inputBytes) throws Exception {
        DynamicMessage.Builder builder = DynamicMessage.newBuilder(requestType);
        FieldDescriptor pipelineField = requestType.findFieldByName("pipeline");
        FieldDescriptor setField = requestType.findFieldByName("descriptor_set");
        builder.setField(pipelineField,
                DynamicMessage.parseFrom(pipelineField.getMessageType(), pipeline.toByteString()));
        builder.setField(setField,
                DynamicMessage.parseFrom(setField.getMessageType(), descriptorSet.toByteString()));
        FieldDescriptor rootsField = requestType.findFieldByName("root_files");
        for (String root : rootFiles) {
            builder.addRepeatedField(rootsField, root);
        }
        builder.setField(requestType.findFieldByName("input"), inputBytes);
        return builder.build();
    }

    static DynamicMessage quoteInput(
            List<FileDescriptor> files,
            String sku,
            String currency,
            long units) {
        FileDescriptor orderFile = findFile(files, "orders/v1/order_service.proto");
        FileDescriptor moneyFile = findFile(files, "common/v1/money.proto");
        Descriptor requestType = orderFile.findMessageTypeByName("QuoteRequest");
        Descriptor moneyType = moneyFile.findMessageTypeByName("Money");
        DynamicMessage price = DynamicMessage.newBuilder(moneyType)
                .setField(moneyType.findFieldByName("currency"), currency)
                .setField(moneyType.findFieldByName("units"), units)
                .build();
        return DynamicMessage.newBuilder(requestType)
                .setField(requestType.findFieldByName("sku"), sku)
                .setField(requestType.findFieldByName("price"), price)
                .build();
    }

    static CompiledProtos compile(Map<String, String> sources) throws Exception {
        ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
        sources.forEach((path, content) -> builder.add(path, content, "test"));
        return new ProtoSourceCompiler().compile(builder.build());
    }

    static FileDescriptorSet withSourceCommentsAndOrder(
            FileDescriptorSet set,
            List<String> orderedNames) {
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            SourceCodeInfo comments = SourceCodeInfo.newBuilder()
                    .addLocation(SourceCodeInfo.Location.newBuilder()
                            .addPath(2)
                            .setLeadingComments("Comment in " + proto.getName()))
                    .build();
            byName.put(proto.getName(), proto.toBuilder().setSourceCodeInfo(comments).build());
        }
        FileDescriptorSet.Builder out = FileDescriptorSet.newBuilder();
        for (String name : orderedNames) {
            out.addFile(byName.get(name));
        }
        return out.build();
    }

    static FileDescriptor findFile(List<FileDescriptor> files, String name) {
        return files.stream()
                .filter(f -> f.getName().equals(name))
                .findFirst()
                .orElseThrow();
    }

    static OutboundChannelPolicy loopbackPolicy(int port) {
        return OutboundChannelPolicy.builder()
                .allowedHosts(Set.of("127.0.0.1"))
                .allowCidr("127.0.0.0/8")
                .allowedPorts(Set.of(port))
                .build();
    }

    static ActionContext actionContext(List<FileDescriptor> files) {
        ActionContext ctx = ActionContext.create();
        for (FileDescriptor file : files) {
            ctx.registry().registerFile(file);
        }
        return ctx;
    }

    static WorkflowRunsConfig workerConfig() {
        return new WorkflowRunsConfig("schema-identity-worker", 1, Duration.ofSeconds(30),
                Duration.ofMillis(20), 1, 2, 4, null, "workflow-run-events", null, null);
    }

    private static ServerServiceDefinition orderServiceDefinition(
            FileDescriptor orderFile,
            AtomicInteger orderCalls) {
        MethodDescriptor quote = orderFile.findServiceByName("OrderService")
                .findMethodByName("Quote");
        var grpcMethod = DynamicGrpcCalls.methodDescriptor(quote);
        var svcDesc = io.grpc.ServiceDescriptor.newBuilder(ORDER_SERVICE_FQN)
                .setSchemaDescriptor((ProtoFileDescriptorSupplier) () -> orderFile)
                .addMethod(grpcMethod)
                .build();
        return ServerServiceDefinition.builder(svcDesc)
                .addMethod(grpcMethod, ServerCalls.asyncUnaryCall((DynamicMessage req,
                        StreamObserver<DynamicMessage> obs) -> {
                    orderCalls.incrementAndGet();
                    Descriptor inType = quote.getInputType();
                    String sku = String.valueOf(req.getField(inType.findFieldByName("sku")));
                    Message price = (Message) req.getField(inType.findFieldByName("price"));
                    Descriptor moneyType = price.getDescriptorForType();
                    String currency = String.valueOf(
                            price.getField(moneyType.findFieldByName("currency")));
                    Object units = price.getField(moneyType.findFieldByName("units"));
                    Descriptor outType = quote.getOutputType();
                    DynamicMessage.Builder reply = DynamicMessage.newBuilder(outType);
                    if (outType.findFieldByName("summary") != null) {
                        reply.setField(outType.findFieldByName("summary"),
                                sku + ":" + currency + ":" + units);
                    }
                    obs.onNext(reply.build());
                    obs.onCompleted();
                }))
                .build();
    }

    private static ServerServiceDefinition auditServiceDefinition(
            FileDescriptor auditFile,
            AtomicInteger auditCalls) {
        MethodDescriptor record = auditFile.findServiceByName("AuditService")
                .findMethodByName("Record");
        var grpcMethod = DynamicGrpcCalls.methodDescriptor(record);
        return ServerServiceDefinition.builder(AUDIT_SERVICE_FQN)
                .addMethod(grpcMethod, ServerCalls.asyncUnaryCall((DynamicMessage req,
                        StreamObserver<DynamicMessage> obs) -> {
                    auditCalls.incrementAndGet();
                    Descriptor outType = record.getOutputType();
                    obs.onNext(DynamicMessage.newBuilder(outType)
                            .setField(outType.findFieldByName("recorded"), true)
                            .build());
                    obs.onCompleted();
                }))
                .build();
    }

    private static final class DeterministicOrderReflectionService
            extends ServerReflectionGrpc.ServerReflectionImplBase {
        private final Map<String, FileDescriptorProto> filesByName = new LinkedHashMap<>();
        private final Map<String, FileDescriptorProto> filesByService = new LinkedHashMap<>();
        private final List<String> advertisedServices;

        DeterministicOrderReflectionService(
                List<FileDescriptor> files,
                List<String> advertisedServices) {
            this.advertisedServices = List.copyOf(advertisedServices);
            for (int i = files.size() - 1; i >= 0; i--) {
                FileDescriptor file = files.get(i);
                FileDescriptorProto stripped = file.toProto().toBuilder()
                        .clearSourceCodeInfo()
                        .build();
                filesByName.put(stripped.getName(), stripped);
                file.getServices().forEach(svc -> filesByService.put(svc.getFullName(), stripped));
            }
        }

        @Override
        public StreamObserver<ServerReflectionRequest> serverReflectionInfo(
                StreamObserver<ServerReflectionResponse> responseObserver) {
            return new StreamObserver<>() {
                @Override
                public void onNext(ServerReflectionRequest request) {
                    switch (request.getMessageRequestCase()) {
                        case LIST_SERVICES -> {
                            ListServiceResponse.Builder list = ListServiceResponse.newBuilder();
                            for (String svc : advertisedServices) {
                                list.addService(ServiceResponse.newBuilder().setName(svc));
                            }
                            list.addService(ServiceResponse.newBuilder()
                                    .setName("grpc.reflection.v1.ServerReflection"));
                            responseObserver.onNext(ServerReflectionResponse.newBuilder()
                                    .setOriginalRequest(request)
                                    .setListServicesResponse(list)
                                    .build());
                        }
                        case FILE_CONTAINING_SYMBOL -> replyWithFileOrNotFound(
                                request,
                                filesByService.get(request.getFileContainingSymbol()),
                                responseObserver);
                        case FILE_BY_FILENAME -> replyWithFileOrNotFound(
                                request,
                                filesByName.get(request.getFileByFilename()),
                                responseObserver);
                        default -> responseObserver.onNext(ServerReflectionResponse.newBuilder()
                                .setOriginalRequest(request)
                                .setErrorResponse(ErrorResponse.newBuilder()
                                        .setErrorCode(Status.Code.UNIMPLEMENTED.value())
                                        .setErrorMessage("unsupported reflection request"))
                                .build());
                    }
                }

                @Override
                public void onError(Throwable t) {
                }

                @Override
                public void onCompleted() {
                    responseObserver.onCompleted();
                }
            };
        }

        private static void replyWithFileOrNotFound(
                ServerReflectionRequest request,
                FileDescriptorProto file,
                StreamObserver<ServerReflectionResponse> responseObserver) {
            if (file == null) {
                responseObserver.onNext(ServerReflectionResponse.newBuilder()
                        .setOriginalRequest(request)
                        .setErrorResponse(ErrorResponse.newBuilder()
                                .setErrorCode(Status.Code.NOT_FOUND.value())
                                .setErrorMessage("not found"))
                        .build());
                return;
            }
            responseObserver.onNext(ServerReflectionResponse.newBuilder()
                    .setOriginalRequest(request)
                    .setFileDescriptorResponse(FileDescriptorResponse.newBuilder()
                            .addFileDescriptorProto(file.toByteString()))
                    .build());
        }
    }
}
