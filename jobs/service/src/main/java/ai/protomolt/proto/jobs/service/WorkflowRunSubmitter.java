package ai.protomolt.proto.jobs.service;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.http.json.MalformedProtobufJsonException;
import ai.protomolt.proto.jobs.service.events.WorkflowRunEventFactory;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.jobs.service.store.WorkflowRunStore;
import ai.protomolt.proto.pipeline.PipelineChecker;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.workflow.CompiledWorkflow;
import ai.protomolt.proto.workflow.WorkflowJson;
import ai.protomolt.proto.workflow.WorkflowRepository;
import ai.protomolt.proto.workflow.WorkflowVerifier;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * The submit path shared by the {@code submit-workflow} verb and the
 * request-topic consumer: resolve the workflow (inline object or stored name),
 * parse it, verify it, parse the input as the workflow's inputType, and enforce
 * declared input rules when the workflow opts into contract validation,
 * then insert the QUEUED row and its ACCEPTED event in one transaction.
 * <p>
 * Pipelines take the protobuf path beside it, through
 * {@link PipelineJobCoordinator} and the {@code submit-pipeline} verb: the
 * pipeline is checked against its descriptors, the input decoded as its
 * input type, and the run stored as a {@code PipelineRunDefinition}.
 * <p>
 * Submission never executes anything — the worker fleet picks the row up.
 * Validation failures come back as an {@link Outcome} with {@code ok ==
 * false} (the verb answers its caller; the consumer writes a FAILED row —
 * nothing is ever silently dropped). Store failures propagate: fail loud.
 */
public final class WorkflowRunSubmitter {

    /**
     * The submit verdict.
     *
     * @param ok true when the job row exists (newly inserted or idempotent
     *        resubmit)
     * @param conflict true when the job id belongs to a different submission
     * @param jobId the job id (set when {@code ok})
     * @param status the stored row's status
     * @param failedStep the step a parse/verify failure names ("" for
     *        workflow-level failures)
     * @param error the failure detail (null when {@code ok})
     */
    public record Outcome(boolean ok, boolean conflict, String jobId, String status,
                          String failedStep, String error) {
    }

    private final WorkflowRunStore store;
    private final WorkflowRepository repository;
    private final int maxAttemptsDefault;

    /**
     * @param store the jobs store (required)
     * @param repository resolves stored workflow names, or null for inline-only
     * @param maxAttemptsDefault the retry ceiling stamped on new jobs
     */
    public WorkflowRunSubmitter(WorkflowRunStore store, WorkflowRepository repository,
            int maxAttemptsDefault) {
        this.store = java.util.Objects.requireNonNull(store, "store");
        this.repository = repository;
        this.maxAttemptsDefault = maxAttemptsDefault;
    }

    /**
     * Submit one job.
     *
     * @param inlineWorkflow an inline workflow definition object, or null
     * @param workflowName a stored workflow name, or null
     * @param input the workflow input object (proto3 JSON of the inputType)
     * @param jobIdOrNull the client-generated job uuid, or null/blank to mint
     * @param context type resolution and JSON machinery
     * @return the submit verdict
     */
    public Outcome submit(ObjectNode inlineWorkflow, String workflowName, JsonNode input,
            String jobIdOrNull, ActionContext context) {
        JsonNode workflowNode = inlineWorkflow;
        if (workflowNode == null && workflowName != null && !workflowName.isBlank()) {
            if (repository == null) {
                return fail("", "No workflow repository is mounted; submit with an inline "
                        + "'workflow' or start a server with a registry");
            }
            workflowNode = repository.workflow(workflowName).orElse(null);
            if (workflowNode == null) {
                return fail("", "No stored workflow named '" + workflowName + "'");
            }
        }
        if (!(workflowNode instanceof ObjectNode workflow) || !(input instanceof ObjectNode inputObj)) {
            return fail("", "'workflow' (or 'workflowName') and 'input' objects are required");
        }
        CompiledWorkflow definition;
        try {
            definition = WorkflowJson.parse(workflow, context);
        } catch (WorkflowJson.WorkflowParseException e) {
            return fail(e.step, e.getMessage());
        }
        List<WorkflowVerifier.Finding> findings = new WorkflowVerifier().verify(definition);
        if (!findings.isEmpty()) {
            WorkflowVerifier.Finding first = findings.getFirst();
            return fail(first.step(), "workflow does not verify (" + findings.size() + " finding"
                    + (findings.size() == 1 ? "" : "s") + "); first: [" + first.kind() + "] "
                    + first.error());
        }
        try {
            var parsedInput = context.transcoder().fromJsonDynamic(input.toString(), definition.inputType());
            if (definition.validateContract()) {
                var validation = ProtoValidator.forMessageType(definition.inputType())
                        .validate(parsedInput);
                if (!validation.valid()) {
                    return fail("", "'input' failed declared validation rules: "
                            + validation.violations());
                }
            }
        } catch (MalformedProtobufJsonException e) {
            return fail("", "'input' is not valid proto3 JSON for "
                    + definition.inputType().getFullName() + ": " + e.getMessage());
        }
        UUID jobId;
        if (jobIdOrNull == null || jobIdOrNull.isBlank()) {
            jobId = UUID.randomUUID();
        } else {
            try {
                jobId = UUID.fromString(jobIdOrNull.trim());
            } catch (IllegalArgumentException e) {
                return fail("", "'jobId' must be a uuid; got '" + jobIdOrNull + "'");
            }
        }
        WorkflowRunRecord record = new WorkflowRunRecord();
        record.jobId = jobId;
        record.workflowName = workflowName != null && !workflowName.isBlank()
                ? workflowName
                : definition.name() == null ? "inline" : definition.name();
        record.workflowDefinition = workflow.toString();
        record.input = input.toString();
        record.status = WorkflowRunRecord.STATUS_QUEUED;
        record.maxAttempts = maxAttemptsDefault;
        record.runAfter = java.time.Instant.now();
        WorkflowRunStore.InsertOutcome outcome =
                store.insert(record, WorkflowRunEventFactory.accepted(record));
        if (outcome.conflict()) {
            return new Outcome(false, true, jobId.toString(), outcome.job().status, "",
                    "jobId '" + jobId + "' already belongs to a different workflow submission");
        }
        return new Outcome(true, false, outcome.job().jobId.toString(),
                outcome.job().status, "", null);
    }

    /**
     * Submits a statically verified {@link Pipeline} and binary input message for durable
     * asynchronous execution. Snapshots the pipeline bytes, transitive descriptor closure,
     * and canonical binary input onto the job row so workers and {@code complete-step}
     * replay with exact binary protobuf fidelity across restarts.
     *
     * @param pipeline the compiled pipeline contract
     * @param files the descriptor set backing {@code pipeline}
     * @param input the binary input message matching {@code pipeline.input_type}
     * @param jobIdOrNull the client-generated job UUID (submit idempotency key), or null/blank to mint
     * @return the submit verdict
     */
    public Outcome submitPipeline(Pipeline pipeline, List<FileDescriptor> files,
                                  Message input, String jobIdOrNull) {
        if (pipeline == null || files == null || input == null) {
            return fail("", "'pipeline', 'files', and 'input' are required");
        }
        return submitPipelineNamed(pipeline, files, new PipelineInput.Typed(input), null,
                jobIdOrNull);
    }

    /**
     * Submits a pipeline in the form a caller sends it over the wire: a descriptor set, the
     * names of the root files the pipeline is defined against, and the input serialized as
     * {@code pipeline.input_type}. The set is linked and the roots selected here, refusing a
     * set that names a file twice, leaves an import out, imports too deeply, does not build or
     * lacks a root; the bytes are decoded against the linked input type and the run is then
     * submitted exactly as {@link #submitPipeline(Pipeline, List, Message, String)} submits it.
     *
     * @param pipeline the compiled pipeline contract
     * @param descriptorSet every file the root files need, imports included
     * @param rootFiles the names of the files {@code pipeline.descriptor_fingerprint} covers
     * @param input the input serialized as {@code pipeline.input_type}; empty bytes are the
     *        all-default message
     * @param jobIdOrNull the client-generated job UUID (submit idempotency key), or null/blank to mint
     * @return the submit verdict
     */
    public Outcome submitPipeline(Pipeline pipeline, FileDescriptorSet descriptorSet,
                                  List<String> rootFiles, ByteString input, String jobIdOrNull) {
        if (pipeline == null || descriptorSet == null || rootFiles == null || input == null) {
            return fail("", "'pipeline', 'descriptorSet', 'rootFiles', and 'input' are required");
        }
        List<FileDescriptor> files;
        try {
            files = PipelineRunCodec.linkRootFiles(descriptorSet, rootFiles);
        } catch (PipelineJobCoordinator.PipelineDefinitionException unlinkable) {
            return fail(unlinkable.step(), unlinkable.getMessage());
        }
        return submitPipelineNamed(pipeline, files, new PipelineInput.Encoded(input), null,
                jobIdOrNull);
    }

    /** The pipeline input as submitted: a typed message, or bytes of the input type. */
    private sealed interface PipelineInput {
        record Typed(Message message) implements PipelineInput {
        }

        record Encoded(ByteString bytes) implements PipelineInput {
        }
    }

    private Outcome submitPipelineNamed(Pipeline pipeline, List<FileDescriptor> files,
                                        PipelineInput input, String explicitName,
                                        String jobIdOrNull) {
        java.util.Set<String> fileNames = new java.util.HashSet<>();
        for (FileDescriptor file : files) {
            if (!fileNames.add(file.getName())) {
                return fail("", "'files' lists '" + file.getName() + "' more than once");
            }
        }
        List<PipelineChecker.Finding> findings = new PipelineChecker().verify(pipeline, files);
        if (!findings.isEmpty()) {
            PipelineChecker.Finding first = findings.getFirst();
            return fail(first.step(), "pipeline does not verify (" + findings.size()
                    + " finding" + (findings.size() == 1 ? "" : "s") + "); first: ["
                    + first.kind() + "] " + first.error());
        }
        DescriptorRegistry registry = PipelineRunCodec.buildRegistry(files, null);
        Descriptor inputType = registry.findDescriptorByFullName(pipeline.getInputType());
        ByteString inputBytes;
        switch (input) {
            case PipelineInput.Typed typed -> {
                Descriptor given = typed.message().getDescriptorForType();
                if (!PipelineRunCodec.matchesDescriptor(given, inputType)) {
                    return fail("", "pipeline input must be " + inputType.getFullName()
                            + "; got " + given.getFullName());
                }
                inputBytes = ByteString.copyFrom(
                        MessageFingerprints.deterministicBytes(typed.message()));
            }
            case PipelineInput.Encoded encoded -> inputBytes = encoded.bytes();
        }
        // Decoding and re-encoding deterministically makes the stored input canonical, so
        // the same message spelled with its fields in another order is the same submission.
        DynamicMessage canonicalInput;
        try {
            canonicalInput = DynamicMessage.parseFrom(inputType, inputBytes);
        } catch (InvalidProtocolBufferException e) {
            return fail("", "pipeline input cannot be decoded as "
                    + inputType.getFullName() + ": " + e.getMessage());
        }
        UUID jobId;
        if (jobIdOrNull == null || jobIdOrNull.isBlank()) {
            jobId = UUID.randomUUID();
        } else {
            try {
                jobId = UUID.fromString(jobIdOrNull.trim());
            } catch (IllegalArgumentException e) {
                return fail("", "'jobId' must be a uuid; got '" + jobIdOrNull + "'");
            }
        }
        WorkflowRunRecord record = new WorkflowRunRecord();
        record.jobId = jobId;
        record.workflowName = explicitName != null && !explicitName.isBlank()
                ? explicitName
                : pipeline.getName();
        try {
            record.pipelineDefinition = PipelineRunCodec.encodeDefinition(
                    pipeline, files, canonicalInput).toByteArray();
        } catch (PipelineJobCoordinator.PipelineDefinitionException unstorable) {
            return fail(unstorable.step(), unstorable.getMessage());
        }
        // A pipeline run keeps its state in the protobuf columns and leaves the workflow
        // JSON columns empty.
        record.checkpoints = null;
        record.status = WorkflowRunRecord.STATUS_QUEUED;
        record.maxAttempts = maxAttemptsDefault;
        record.runAfter = Instant.now();
        WorkflowRunStore.InsertOutcome outcome =
                store.insert(record, WorkflowRunEventFactory.accepted(record));
        if (outcome.conflict()) {
            return new Outcome(false, true, jobId.toString(), outcome.job().status, "",
                    "jobId '" + jobId + "' already belongs to a different pipeline submission");
        }
        return new Outcome(true, false, outcome.job().jobId.toString(),
                outcome.job().status, "", null);
    }

    private static Outcome fail(String step, String error) {
        return new Outcome(false, false, null, null, step == null ? "" : step, error);
    }
}
