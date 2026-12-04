package ai.protomolt.proto.jobs.service.actions;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.actions.Fields;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Reply;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.jobs.service.PipelineJobCoordinator;
import ai.protomolt.proto.jobs.service.WorkflowRunSubmitter;
import ai.protomolt.proto.jobs.service.store.WorkflowRunStore;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;

/**
 * The {@code submit-pipeline} verb: accept a compiled {@link Pipeline} for asynchronous
 * execution as a durable job, in protobuf from end to end.
 *
 * <p>The request carries the pipeline, the descriptor set it was compiled against, the names
 * of the root files that set's fingerprint covers, and the input serialized as
 * {@code pipeline.input_type}. The contract has already checked the request's own rules, the
 * pipeline's included, when this verb runs. The verb then links every file in the set,
 * selects the roots, verifies the pipeline with the pipeline checker and decodes the input
 * against the linked input type; a set that does not link, a root the set lacks, input that
 * does not decode and a pipeline that does not verify are each refused before anything is
 * stored. The accepted run is stored as a {@code PipelineRunDefinition} in
 * {@code pipeline_definition_pb} and the workflow JSON columns stay empty. No JSON is read or
 * written on this path.
 *
 * <p>{@code job_id} is the idempotency key. Resubmitting it with the same pipeline, the same
 * root files and the same input message returns the stored row untouched; anything else is
 * refused as a conflict and changes nothing. The input is compared as a decoded message, so
 * the same message written with its fields in another order is the same submission.
 *
 * <p>A null store means workflow runs are not configured on this server; every call then
 * answers {@code unavailable}.
 */
public final class SubmitPipelineAction implements ProtoAction {

    private final WorkflowRunStore store;
    private final PipelineJobCoordinator coordinator;

    /**
     * @param store the jobs store, or null when jobs are not configured
     * @param maxAttemptsDefault the retry ceiling stamped on new jobs
     */
    public SubmitPipelineAction(WorkflowRunStore store, int maxAttemptsDefault) {
        this.store = store;
        this.coordinator = store == null
                ? null
                : new PipelineJobCoordinator(store, maxAttemptsDefault);
    }

    @Override
    public String name() {
        return "submit-pipeline";
    }

    @Override
    public String requiredScope() {
        return Scopes.WORKFLOW_RUN;
    }

    @Override
    public String description() {
        return "Submits a compiled pipeline for asynchronous execution as a durable job. The "
                + "request is protobuf throughout: the pipeline, the descriptor set it was "
                + "compiled against, the root files that set's fingerprint covers, and the "
                + "input serialized as the pipeline's input_type. The set is linked, the "
                + "pipeline verified and the input decoded before the job is queued; workers "
                + "run it with the same semantics as a pipeline submitted in process. "
                + "'jobId' is the idempotency key (a uuid is minted when absent). Returns "
                + "the job id and status; lifecycle events are published to the "
                + "workflow-run-events topic.";
    }

    @Override
    public Descriptor requestType() {
        return CatalogContract.request("SubmitPipelineRequest");
    }

    @Override
    public Descriptor responseType() {
        return CatalogContract.response("SubmitPipelineResponse");
    }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        // Availability first: a node with no job store cannot serve any request.
        ActionSupport.requireStore(store);
        Pipeline pipeline =
                decode(input, "pipeline", Pipeline.parser(), Pipeline.getDescriptor());
        FileDescriptorSet descriptorSet = decode(input, "descriptor_set",
                FileDescriptorSet.parser(), FileDescriptorSet.getDescriptor());
        WorkflowRunSubmitter.Outcome outcome = coordinator.submit(
                pipeline,
                descriptorSet,
                Fields.strings(input, "root_files"),
                Fields.bytes(input, "input"),
                Fields.string(input, "job_id"));
        Reply result = Reply.of(responseType()).set("ok", outcome.ok());
        if (outcome.ok()) {
            return result
                    .set("jobId", outcome.jobId())
                    .set("status", outcome.status())
                    .build();
        }
        return result
                .set("failedStep", outcome.failedStep())
                .set("error", outcome.error())
                .build();
    }

    /**
     * The request's message field as its generated type. The request is built on the
     * contract compiled from source, so the field arrives as a message of the same schema
     * under another descriptor and crosses over by its bytes.
     */
    private static <T extends Message> T decode(Message input, String field, Parser<T> parser,
                                                Descriptor type) throws ActionException {
        try {
            return parser.parseFrom(Fields.message(input, field).toByteString());
        } catch (InvalidProtocolBufferException e) {
            throw new ActionException("invalid-input", "'" + field + "' does not decode as "
                    + type.getFullName() + ": " + e.getMessage(), null, e);
        }
    }
}
