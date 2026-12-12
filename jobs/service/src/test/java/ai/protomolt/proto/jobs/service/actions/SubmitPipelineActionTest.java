package ai.protomolt.proto.jobs.service.actions;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.actions.Fields;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.grpc.profile.ServiceProfileValidation;
import ai.protomolt.proto.grpc.workflow.v1.ServiceDependency;
import ai.protomolt.proto.grpc.workflow.v1.StepCompletion;
import ai.protomolt.proto.grpc.workflow.v1.TypedEdge;
import ai.protomolt.proto.jobs.service.PipelineJobCoordinator;
import ai.protomolt.proto.jobs.service.store.InMemoryWorkflowRunStore;
import ai.protomolt.proto.jobs.service.store.WorkflowRunEventRecord;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.pipeline.v1.EdgeCardinality;
import ai.protomolt.proto.pipeline.v1.GrpcCallStep;
import ai.protomolt.proto.pipeline.v1.MethodShape;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.pipeline.v1.PipelineRunDefinition;
import ai.protomolt.proto.pipeline.v1.PipelineStep;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code submit-pipeline} verb over the in-memory store: a typed request becomes a stored
 * {@code PipelineRunDefinition} with no workflow JSON, an identical resubmission is idempotent,
 * and every malformed submission is refused before anything is stored.
 *
 * <p>Requests are built as protobuf and dispatched on the catalog's typed path, which applies
 * the request contract first, so these tests take the route a gRPC caller takes and no JSON is
 * involved anywhere.
 */
class SubmitPipelineActionTest {

    private static final String ROOT = "jobs/pipeline/verb/verb.proto";
    private static final String ANY = "google/protobuf/any.proto";

    private static final String SCHEMA = """
            syntax = "proto3";
            package jobs.pipeline.verb;
            import "google/protobuf/any.proto";

            message OrderInput {
              string order_id = 1;
              bytes digest = 2;
              uint64 sequence_no = 3;
              google.protobuf.Any detail = 4;
            }
            message Receipt {
              string order_id = 1;
              bytes digest = 2;
              uint64 sequence_no = 3;
            }
            service Ledger {
              rpc Record(OrderInput) returns (Receipt);
            }
            """;

    private static FileDescriptor file;
    private static FileDescriptorSet descriptorSet;
    private static String descriptorFp;

    private InMemoryWorkflowRunStore store;
    private SubmitPipelineAction submit;

    @BeforeAll
    static void compileFixture() throws Exception {
        CompiledProtos protos = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                .add(ANY, resource(ANY), "test")
                .add(ROOT, SCHEMA, "test")
                .build());
        file = protos.descriptorFor(ROOT).orElseThrow();
        descriptorSet = closure(file);
        descriptorFp = ServiceProfileValidation.sha256(
                FileDescriptorSet.newBuilder().addFile(file.toProto()).build().toByteArray());
    }

    @BeforeEach
    void fresh() {
        store = new InMemoryWorkflowRunStore();
        submit = new SubmitPipelineAction(store, 3);
    }

    @Test
    void theVerbIsNamedAndScopedLikeSubmitWorkflow() {
        assertThat(submit.name()).isEqualTo("submit-pipeline");
        assertThat(submit.requiredScope()).isEqualTo(Scopes.WORKFLOW_RUN);
        assertThat(submit.requestType().getFullName())
                .isEqualTo("ai.protomolt.proto.grpc.service.v1.SubmitPipelineRequest");
        assertThat(submit.responseType().getFullName())
                .isEqualTo("ai.protomolt.proto.grpc.service.v1.SubmitPipelineResponse");
    }

    @Test
    void submitStoresThePipelineAsProtobufAndLeavesTheWorkflowJsonColumnsNull()
            throws Exception {
        Pipeline pipeline = ledgerPipeline();
        UnknownFieldSet unknown = UnknownFieldSet.newBuilder()
                .addField(900, UnknownFieldSet.Field.newBuilder()
                        .addLengthDelimited(ByteString.copyFromUtf8("caller-extension"))
                        .build())
                .build();
        DynamicMessage input = order("ord-1", ByteString.copyFrom(new byte[] {0, (byte) 0xff}),
                -5L, unknown);
        String jobId = UUID.randomUUID().toString();

        Message reply = dispatch(submit,
                request(pipeline, descriptorSet, List.of(ROOT), input.toByteString(), jobId));

        assertThat(Fields.string(reply, "error")).isEmpty();
        assertThat(Fields.flag(reply, "ok")).isTrue();
        assertThat(Fields.string(reply, "jobId")).isEqualTo(jobId);
        assertThat(Fields.string(reply, "status")).isEqualTo(WorkflowRunRecord.STATUS_QUEUED);

        WorkflowRunRecord row = store.get(UUID.fromString(jobId)).orElseThrow();
        assertThat(row.workflowDefinition).as("workflow_definition").isNull();
        assertThat(row.input).as("input").isNull();
        assertThat(row.checkpoints).as("checkpoints").isNull();
        assertThat(row.result).as("result").isNull();
        assertThat(row.pipelineDefinition).as("pipeline_definition_pb").isNotNull();
        assertThat(row.workflowName).isEqualTo(pipeline.getName());
        assertThat(PipelineJobCoordinator.isPipelineJob(row)).isTrue();

        PipelineRunDefinition stored = PipelineRunDefinition.parseFrom(row.pipelineDefinition);
        assertThat(stored.getPipeline()).isEqualTo(pipeline);
        assertThat(stored.getRootFilesList()).containsExactly(ROOT);
        assertThat(stored.getDescriptorSet().getFileList())
                .extracting(FileDescriptorProto::getName)
                .containsExactly(ANY, ROOT);

        // The worker reads what the verb stored: same pipeline, same input, unknown field kept.
        PipelineJobCoordinator.Definition definition = PipelineJobCoordinator.readDefinition(row);
        assertThat(definition.pipeline()).isEqualTo(pipeline);
        assertThat(definition.input().toByteString()).isEqualTo(input.toByteString());
        assertThat(definition.input().getUnknownFields()).isEqualTo(unknown);

        assertThat(store.events()).extracting(event -> event.eventType)
                .containsExactly(WorkflowRunEventRecord.TYPE_ACCEPTED);
    }

    @Test
    void anIdenticalResubmissionIsIdempotent() throws Exception {
        DynamicMessage input = order("ord-2", ByteString.copyFromUtf8("d"), 7L,
                UnknownFieldSet.getDefaultInstance());
        String jobId = UUID.randomUUID().toString();
        Message request = request(ledgerPipeline(), descriptorSet, List.of(ROOT),
                input.toByteString(), jobId);

        assertThat(Fields.flag(dispatch(submit, request), "ok")).isTrue();
        byte[] storedFirst = store.get(UUID.fromString(jobId)).orElseThrow().pipelineDefinition;

        Message again = dispatch(submit, request);
        assertThat(Fields.flag(again, "ok")).isTrue();
        assertThat(Fields.string(again, "jobId")).isEqualTo(jobId);
        assertThat(Fields.string(again, "status")).isEqualTo(WorkflowRunRecord.STATUS_QUEUED);
        assertThat(store.events()).hasSize(1);

        // The same input written with its fields in another order decodes to the same
        // message, so it is the same submission rather than a conflict.
        ByteString respelled = respell("ord-2", ByteString.copyFromUtf8("d"), 7L);
        assertThat(respelled).isNotEqualTo(input.toByteString());
        Message respelledReply = dispatch(submit,
                request(ledgerPipeline(), descriptorSet, List.of(ROOT), respelled, jobId));
        assertThat(Fields.flag(respelledReply, "ok")).isTrue();
        assertThat(store.events()).hasSize(1);
        assertThat(store.get(UUID.fromString(jobId)).orElseThrow().pipelineDefinition)
                .isEqualTo(storedFirst);
    }

    @Test
    void aJobIdReusedForADifferentSubmissionConflictsWithoutMutation() throws Exception {
        String jobId = UUID.randomUUID().toString();
        ByteString first = order("ord-3", ByteString.copyFromUtf8("a"), 1L,
                UnknownFieldSet.getDefaultInstance()).toByteString();
        assertThat(Fields.flag(dispatch(submit,
                request(ledgerPipeline(), descriptorSet, List.of(ROOT), first, jobId)), "ok"))
                .isTrue();
        WorkflowRunRecord before = store.get(UUID.fromString(jobId)).orElseThrow();
        byte[] storedDefinition = before.pipelineDefinition.clone();

        ByteString otherInput = order("ord-3", ByteString.copyFromUtf8("b"), 1L,
                UnknownFieldSet.getDefaultInstance()).toByteString();
        assertConflict(dispatch(submit,
                request(ledgerPipeline(), descriptorSet, List.of(ROOT), otherInput, jobId)),
                jobId);

        Pipeline otherPipeline = ledgerPipeline().toBuilder()
                .setDescription("a different submission").build();
        assertConflict(dispatch(submit,
                request(otherPipeline, descriptorSet, List.of(ROOT), first, jobId)), jobId);

        WorkflowRunRecord after = store.get(UUID.fromString(jobId)).orElseThrow();
        assertThat(after.pipelineDefinition).isEqualTo(storedDefinition);
        assertThat(after.status).isEqualTo(WorkflowRunRecord.STATUS_QUEUED);
        assertThat(store.events()).hasSize(1);
    }

    @Test
    void aDescriptorSetThatDoesNotLinkIsRefused() throws Exception {
        // verb.proto imports any.proto, which this set leaves out.
        FileDescriptorSet missingImport = FileDescriptorSet.newBuilder()
                .addFile(file.toProto())
                .build();
        Message reply = dispatch(submit, request(ledgerPipeline(), missingImport, List.of(ROOT),
                validInput(), UUID.randomUUID().toString()));
        assertRefused(reply, "unresolved descriptor dependency '" + ANY + "'");

        // A file named twice leaves which one the run would use to chance.
        FileDescriptorSet namedTwice = descriptorSet.toBuilder()
                .addFile(file.toProto().toBuilder().setPackage("jobs.pipeline.other"))
                .build();
        Message twice = dispatch(submit, request(ledgerPipeline(), namedTwice, List.of(ROOT),
                validInput(), UUID.randomUUID().toString()));
        assertRefused(twice, "descriptor set lists '" + ROOT + "' more than once");

        // A file whose field names a type no file defines does not build.
        FileDescriptorProto dangling = FileDescriptorProto.newBuilder()
                .setName("jobs/pipeline/verb/dangling.proto")
                .setPackage("jobs.pipeline.dangling")
                .setSyntax("proto3")
                .addMessageType(com.google.protobuf.DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Dangling")
                        .addField(com.google.protobuf.DescriptorProtos.FieldDescriptorProto
                                .newBuilder()
                                .setName("missing")
                                .setNumber(1)
                                .setLabel(com.google.protobuf.DescriptorProtos
                                        .FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(com.google.protobuf.DescriptorProtos
                                        .FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName(".jobs.pipeline.dangling.Nowhere")))
                .build();
        Message unbuilt = dispatch(submit, request(ledgerPipeline(),
                descriptorSet.toBuilder().addFile(dangling).build(), List.of(ROOT),
                validInput(), UUID.randomUUID().toString()));
        assertRefused(unbuilt, "descriptor set does not link 'jobs/pipeline/verb/dangling.proto'");

        // Two files that import each other have no order to build in.
        FileDescriptorSet cyclic = descriptorSet.toBuilder()
                .addFile(FileDescriptorProto.newBuilder().setName("jobs/pipeline/verb/a.proto")
                        .setSyntax("proto3").addDependency("jobs/pipeline/verb/b.proto"))
                .addFile(FileDescriptorProto.newBuilder().setName("jobs/pipeline/verb/b.proto")
                        .setSyntax("proto3").addDependency("jobs/pipeline/verb/a.proto"))
                .build();
        Message looped = dispatch(submit, request(ledgerPipeline(), cyclic, List.of(ROOT),
                validInput(), UUID.randomUUID().toString()));
        assertThat(Fields.string(looped, "error"))
                .isEqualTo("cyclic descriptor dependency on 'jobs/pipeline/verb/a.proto'");
        assertRefused(looped, "cyclic descriptor dependency");
    }

    /**
     * How deep an import chain runs is the caller's choice, so the bound on it is explicit:
     * a chain at the bound is linked, stored and read back, one file deeper is refused, and a
     * chain far longer than a thread stack has frames for is refused the same way.
     */
    @Test
    void anImportChainIsAcceptedAtTheDepthBoundAndRefusedBeyondIt() throws Exception {
        // The root is one file of the chain, so this many links below it reach the bound.
        int atBound = 255;
        String jobId = UUID.randomUUID().toString();
        Message accepted = dispatch(submit, chainRequest(atBound, jobId));
        assertThat(Fields.string(accepted, "error")).isEmpty();
        assertThat(Fields.flag(accepted, "ok")).isTrue();

        WorkflowRunRecord row = store.get(UUID.fromString(jobId)).orElseThrow();
        List<FileDescriptorProto> stored = PipelineRunDefinition.parseFrom(row.pipelineDefinition)
                .getDescriptorSet().getFileList();
        assertThat(stored).hasSize(atBound + 2);
        assertThat(stored.get(0).getName()).isEqualTo(ANY);
        assertThat(stored.get(1).getName()).isEqualTo("chain/0.proto");
        assertThat(stored.get(atBound).getName()).isEqualTo("chain/254.proto");
        assertThat(stored.get(atBound + 1).getName()).isEqualTo(ROOT);
        assertThat(PipelineJobCoordinator.readDefinition(row).files())
                .extracting(FileDescriptor::getName).containsExactly(ROOT);

        store = new InMemoryWorkflowRunStore();
        submit = new SubmitPipelineAction(store, 3);
        Message oneDeeper = dispatch(submit, chainRequest(256, UUID.randomUUID().toString()));
        assertThat(Fields.string(oneDeeper, "error"))
                .isEqualTo("descriptor set imports run deeper than 256 files at '" + ROOT + "'");
        assertRefused(oneDeeper, "deeper than 256 files");

        Message farDeeper = dispatch(submit, chainRequest(20_000, UUID.randomUUID().toString()));
        assertThat(Fields.string(farDeeper, "error")).isEqualTo(
                "descriptor set imports run deeper than 256 files at 'chain/256.proto'");
        assertRefused(farDeeper, "deeper than 256 files");
    }

    /**
     * A submission whose root imports the head of a chain of {@code links} files, each
     * importing the one before it. The root is listed first, so linking it walks the whole
     * chain before anything is built.
     */
    private static Message chainRequest(int links, String jobId) throws Exception {
        FileDescriptorProto root = file.toProto().toBuilder()
                .addDependency("chain/" + (links - 1) + ".proto")
                .build();
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder()
                .addFile(root)
                .addFile(descriptorSet.getFile(0));
        for (int i = 0; i < links; i++) {
            FileDescriptorProto.Builder link = FileDescriptorProto.newBuilder()
                    .setName("chain/" + i + ".proto").setSyntax("proto3");
            if (i > 0) {
                link.addDependency("chain/" + (i - 1) + ".proto");
            }
            set.addFile(link);
        }
        FileDescriptorSet builtSet = set.build();
        String rootFp = ServiceProfileValidation.sha256(
                FileDescriptorSet.newBuilder().addFile(root).build().toByteArray());
        String closureFp = ai.protomolt.proto.descriptors.DescriptorFingerprints
                .serviceClosureFingerprint(builtSet, "jobs.pipeline.verb.Ledger");
        Pipeline pipeline = ledgerPipeline().toBuilder()
                .setDescriptorFingerprint(rootFp)
                .setDependencies(0, ledgerPipeline().getDependencies(0).toBuilder()
                        .setDescriptorFingerprint(rootFp)
                        .putServiceClosureFingerprints("jobs.pipeline.verb.Ledger", closureFp))
                .build();
        return request(pipeline, builtSet, List.of(ROOT), validInput(), jobId);
    }

    @Test
    void aRootFileMissingFromTheSetIsRefused() throws Exception {
        Message reply = dispatch(submit, request(ledgerPipeline(), descriptorSet,
                List.of(ROOT, "jobs/pipeline/verb/absent.proto"), validInput(),
                UUID.randomUUID().toString()));
        assertRefused(reply,
                "root file 'jobs/pipeline/verb/absent.proto' is absent from the descriptor set");
    }

    @Test
    void inputBytesThatDoNotDecodeAreRefused() throws Exception {
        // Field 1 claims five bytes of string and the input ends after one.
        ByteString truncated = ByteString.copyFrom(new byte[] {0x0a, 0x05, 'a'});
        Message reply = dispatch(submit, request(ledgerPipeline(), descriptorSet, List.of(ROOT),
                truncated, UUID.randomUUID().toString()));
        assertRefused(reply, "pipeline input cannot be decoded as jobs.pipeline.verb.OrderInput: "
                + "While parsing a protocol message, the input ended unexpectedly");

        // A proto3 string field must hold UTF-8.
        ByteString notUtf8 = ByteString.copyFrom(new byte[] {0x0a, 0x02, (byte) 0xc3, 0x28});
        Message malformedText = dispatch(submit, request(ledgerPipeline(), descriptorSet,
                List.of(ROOT), notUtf8, UUID.randomUUID().toString()));
        assertThat(Fields.string(malformedText, "error")).isEqualTo(
                "pipeline input cannot be decoded as jobs.pipeline.verb.OrderInput: "
                        + "Protocol message had invalid UTF-8.");
        assertRefused(malformedText, "invalid UTF-8");
    }

    @Test
    void aPipelineThatFailsTheCheckerIsRefusedAtItsStep() throws Exception {
        Pipeline unknownMethod = ledgerPipeline().toBuilder()
                .setSteps(0, ledgerPipeline().getSteps(0).toBuilder()
                        .setGrpcCall(ledgerPipeline().getSteps(0).getGrpcCall().toBuilder()
                                .setMethod("jobs.pipeline.verb.Ledger/Missing")))
                .build();
        Message reply = dispatch(submit, request(unknownMethod, descriptorSet, List.of(ROOT),
                validInput(), UUID.randomUUID().toString()));
        assertThat(Fields.string(reply, "error")).isEqualTo(
                "pipeline does not verify (1 finding); first: [method] method "
                        + "'jobs.pipeline.verb.Ledger/Missing' not found in the descriptor set "
                        + "(files: " + ROOT + ")");
        assertRefused(reply, "pipeline does not verify (1 finding)");
        assertThat(Fields.string(reply, "failedStep")).isEqualTo("record");

        // The pipeline and its dependency agree on a fingerprint, and it is not the
        // fingerprint of the root files supplied.
        String elsewhere = "0".repeat(64);
        Pipeline otherFingerprint = ledgerPipeline().toBuilder()
                .setDescriptorFingerprint(elsewhere)
                .setDependencies(0, ledgerPipeline().getDependencies(0).toBuilder()
                        .setDescriptorFingerprint(elsewhere))
                .build();
        Message drifted = dispatch(submit, request(otherFingerprint, descriptorSet,
                List.of(ROOT), validInput(), UUID.randomUUID().toString()));
        assertThat(Fields.string(drifted, "error")).isEqualTo(
                "pipeline does not verify (1 finding); first: [pipeline] descriptor_fingerprint "
                        + elsewhere + " does not match the supplied descriptor set's fingerprint "
                        + descriptorFp + " (files: " + ROOT + "); check the pipeline against "
                        + "the exact descriptors it was compiled from");
        assertRefused(drifted, "pipeline does not verify (1 finding)");
        assertThat(Fields.string(drifted, "failedStep")).isEmpty();
    }

    @Test
    void emptyInputBytesAreTheAllDefaultInput() throws Exception {
        String jobId = UUID.randomUUID().toString();
        Message reply = dispatch(submit, request(ledgerPipeline(), descriptorSet, List.of(ROOT),
                ByteString.EMPTY, jobId));
        assertThat(Fields.string(reply, "error")).isEmpty();
        assertThat(Fields.flag(reply, "ok")).isTrue();

        PipelineJobCoordinator.Definition definition = PipelineJobCoordinator.readDefinition(
                store.get(UUID.fromString(jobId)).orElseThrow());
        assertThat(definition.input()).isEqualTo(DynamicMessage.getDefaultInstance(
                definition.input().getDescriptorForType()));
        assertThat(definition.input().getDescriptorForType().getFullName())
                .isEqualTo("jobs.pipeline.verb.OrderInput");
    }

    @Test
    void aFileTheRootsDoNotReachIsLinkedButNeitherStoredNorCompared() throws Exception {
        FileDescriptorProto aside = FileDescriptorProto.newBuilder()
                .setName("jobs/pipeline/verb/aside.proto")
                .setPackage("jobs.pipeline.aside")
                .setSyntax("proto3")
                .addMessageType(com.google.protobuf.DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Aside"))
                .build();
        FileDescriptorSet withAside = descriptorSet.toBuilder().addFile(aside).build();
        String jobId = UUID.randomUUID().toString();

        Message reply = dispatch(submit, request(ledgerPipeline(), withAside, List.of(ROOT),
                validInput(), jobId));
        assertThat(Fields.string(reply, "error")).isEmpty();
        assertThat(Fields.flag(reply, "ok")).isTrue();
        byte[] stored = store.get(UUID.fromString(jobId)).orElseThrow().pipelineDefinition;
        assertThat(PipelineRunDefinition.parseFrom(stored).getDescriptorSet().getFileList())
                .extracting(FileDescriptorProto::getName)
                .containsExactly(ANY, ROOT);

        // The stored run is the roots' closure, so the same submission without the
        // unreached file is the same submission.
        Message withoutAside = dispatch(submit, request(ledgerPipeline(), descriptorSet,
                List.of(ROOT), validInput(), jobId));
        assertThat(Fields.flag(withoutAside, "ok")).isTrue();
        assertThat(Fields.string(withoutAside, "jobId")).isEqualTo(jobId);
        assertThat(store.get(UUID.fromString(jobId)).orElseThrow().pipelineDefinition)
                .isEqualTo(stored);
        assertThat(store.events()).hasSize(1);
    }

    @Test
    void theCoordinatorRefusesAnAbsentArgumentOnTheWirePath() {
        PipelineJobCoordinator coordinator = new PipelineJobCoordinator(store, 3);
        var outcome = coordinator.submit(ledgerPipeline(), descriptorSet, List.of(ROOT),
                (ByteString) null, null);
        assertThat(outcome.ok()).isFalse();
        assertThat(outcome.conflict()).isFalse();
        assertThat(outcome.error())
                .isEqualTo("'pipeline', 'descriptorSet', 'rootFiles', and 'input' are required");
        assertThat(store.list(null, null, 50, 0)).isEmpty();
        assertThat(store.events()).isEmpty();
    }

    @Test
    void theContractRefusesARequestWithoutAPipelineBeforeTheVerbRuns() throws Exception {
        Descriptor type = CatalogContract.request("SubmitPipelineRequest");
        FieldDescriptor setField = type.findFieldByName("descriptor_set");
        Message noPipeline = DynamicMessage.newBuilder(type)
                .setField(setField, DynamicMessage.parseFrom(
                        setField.getMessageType(), descriptorSet.toByteString()))
                .addRepeatedField(type.findFieldByName("root_files"), ROOT)
                .setField(type.findFieldByName("input"), validInput())
                .build();
        assertThatThrownBy(() -> dispatch(submit, noPipeline))
                .isInstanceOfSatisfying(ActionException.class,
                        e -> assertThat(e.code()).isEqualTo("invalid-input"));
        assertThat(store.events()).isEmpty();
    }

    @Test
    void aNullStoreAnswersUnavailable() throws Exception {
        SubmitPipelineAction unconfigured = new SubmitPipelineAction(null, 3);
        Message request = request(ledgerPipeline(), descriptorSet, List.of(ROOT), validInput(),
                UUID.randomUUID().toString());
        assertThatThrownBy(() -> dispatch(unconfigured, request))
                .isInstanceOfSatisfying(ActionException.class, e -> {
                    assertThat(e.code()).isEqualTo("unavailable");
                    assertThat(e.getMessage()).isEqualTo(ActionSupport.UNAVAILABLE_MESSAGE);
                });
    }

    @Test
    void aSubmissionWithoutAJobIdIsGivenOne() throws Exception {
        Message reply = dispatch(submit, request(ledgerPipeline(), descriptorSet, List.of(ROOT),
                validInput(), null));
        assertThat(Fields.flag(reply, "ok")).isTrue();
        UUID minted = UUID.fromString(Fields.string(reply, "jobId"));
        assertThat(store.get(minted)).isPresent();
    }

    private void assertRefused(Message reply, String errorFragment) {
        assertThat(Fields.flag(reply, "ok")).isFalse();
        assertThat(Fields.string(reply, "error")).contains(errorFragment);
        assertThat(Fields.string(reply, "jobId")).isEmpty();
        assertThat(store.list(null, null, 50, 0)).as("nothing is stored").isEmpty();
        assertThat(store.events()).as("no event is written").isEmpty();
    }

    private static void assertConflict(Message reply, String jobId) {
        assertThat(Fields.flag(reply, "ok")).isFalse();
        assertThat(Fields.string(reply, "error")).isEqualTo(
                "jobId '" + jobId + "' already belongs to a different pipeline submission");
        assertThat(Fields.string(reply, "jobId")).isEmpty();
        assertThat(Fields.string(reply, "status")).isEmpty();
        assertThat(Fields.string(reply, "failedStep")).isEmpty();
    }

    private static Message dispatch(ProtoAction verb, Message request) throws ActionException {
        return ActionCatalog.defaults(ActionContext.create()).replace(verb)
                .execute(verb.name(), request);
    }

    /** The request a gRPC caller sends, built as protobuf against the service contract. */
    private static Message request(Pipeline pipeline, FileDescriptorSet set, List<String> roots,
                                   ByteString input, String jobId) throws Exception {
        Descriptor type = CatalogContract.request("SubmitPipelineRequest");
        FieldDescriptor pipelineField = type.findFieldByName("pipeline");
        FieldDescriptor setField = type.findFieldByName("descriptor_set");
        DynamicMessage.Builder builder = DynamicMessage.newBuilder(type)
                .setField(pipelineField, DynamicMessage.parseFrom(
                        pipelineField.getMessageType(), pipeline.toByteString()))
                .setField(setField, DynamicMessage.parseFrom(
                        setField.getMessageType(), set.toByteString()))
                .setField(type.findFieldByName("input"), input);
        for (String root : roots) {
            builder.addRepeatedField(type.findFieldByName("root_files"), root);
        }
        if (jobId != null) {
            builder.setField(type.findFieldByName("job_id"), jobId);
        }
        return builder.build();
    }

    private static ByteString validInput() {
        return order("ord-x", ByteString.copyFromUtf8("x"), 1L,
                UnknownFieldSet.getDefaultInstance()).toByteString();
    }

    private static DynamicMessage order(String id, ByteString digest, long sequence,
                                        UnknownFieldSet unknown) {
        Descriptor type = file.findMessageTypeByName("OrderInput");
        return DynamicMessage.newBuilder(type)
                .setField(type.findFieldByName("order_id"), id)
                .setField(type.findFieldByName("digest"), digest)
                .setField(type.findFieldByName("sequence_no"), sequence)
                .setUnknownFields(unknown)
                .build();
    }

    /** The order's fields written in reverse field order: a valid but non-canonical spelling. */
    private static ByteString respell(String id, ByteString digest, long sequence)
            throws Exception {
        ByteString.Output out = ByteString.newOutput();
        CodedOutputStream coded = CodedOutputStream.newInstance(out);
        coded.writeUInt64(3, sequence);
        coded.writeBytes(2, digest);
        coded.writeString(1, id);
        coded.flush();
        return out.toByteString();
    }

    private static Pipeline ledgerPipeline() {
        return Pipeline.newBuilder()
                .setName("verb-ledger-pipeline")
                .setInputType("jobs.pipeline.verb.OrderInput")
                .setDescriptorFingerprint(descriptorFp)
                .setMaxStreamMessages(16)
                .setDeadline(Duration.newBuilder().setSeconds(30))
                .addDependencies(ServiceDependency.newBuilder()
                        .setAlias("ledger")
                        .setServiceProfile("ledger")
                        .setEndpoint("in-process.verb-ledger")
                        .setDescriptorFingerprint(descriptorFp)
                        .putAllServiceClosureFingerprints(
                                ai.protomolt.proto.descriptors.DescriptorFingerprints
                                        .serviceClosureFingerprints(List.of(file))))
                .addSteps(PipelineStep.newBuilder()
                        .setName("record")
                        .setDependency("ledger")
                        .setGrpcCall(GrpcCallStep.newBuilder()
                                .setMethod("jobs.pipeline.verb.Ledger/Record")
                                .setMethodShape(MethodShape.METHOD_SHAPE_UNARY)
                                .setEdge(TypedEdge.newBuilder()
                                        .addSources("input")
                                        .setProduceType("jobs.pipeline.verb.OrderInput")
                                        .addRules("order_id = input.order_id")
                                        .addRules("digest = input.digest")
                                        .addRules("sequence_no = input.sequence_no"))
                                .setEdgeCardinality(EdgeCardinality.EDGE_CARDINALITY_ONE)
                                .setOutputCardinality(EdgeCardinality.EDGE_CARDINALITY_ONE)
                                .setCompletion(StepCompletion.STEP_COMPLETION_LIVE)))
                .build();
    }

    /** {@code root} and every file it imports, dependencies first. */
    private static FileDescriptorSet closure(FileDescriptor root) {
        Map<String, FileDescriptorProto> files = new LinkedHashMap<>();
        collect(root, files);
        return FileDescriptorSet.newBuilder().addAllFile(files.values()).build();
    }

    private static void collect(FileDescriptor file, Map<String, FileDescriptorProto> out) {
        if (out.containsKey(file.getName())) {
            return;
        }
        for (FileDescriptor dependency : file.getDependencies()) {
            collect(dependency, out);
        }
        out.put(file.getName(), file.toProto());
    }

    private static String resource(String path) throws Exception {
        try (InputStream in = SubmitPipelineActionTest.class.getClassLoader()
                .getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("missing resource: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
