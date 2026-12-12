# Pipelines

A pipeline is the checked, streaming-aware execution form of a gRPC workflow.
Its protobuf contract is
[`pipeline.proto`](../../transform/pipeline/proto/src/main/proto/ai/protomolt/proto/pipeline/v1/pipeline.proto),
and the durable run state is
[`pipeline_run.proto`](../../transform/pipeline/proto/src/main/proto/ai/protomolt/proto/pipeline/v1/pipeline_run.proto).
Both live in the messages-only module `protomolt-pipeline-proto`
(`transform/pipeline/proto`), so a contract can import them without taking the
checker or the executor in `protomolt-pipeline`.

Each step receives data through an explicit typed edge. The edge selects
workflow input or prior step outputs, applies mapping and CEL rules, optionally
projects the result, and validates it before delivery. The same edge contract
is used by workflows and pipelines.

## Step types

A pipeline supports:

- gRPC calls with unary, server-streaming, client-streaming, or bidirectional methods;
- structured generation into a validated protobuf message;
- `unnest`, which turns a repeated field into a stream; and
- `collect`, which writes a stream into a repeated field.

Steps run in declaration order. Their outputs become named bindings available
to later edges. A final output mapping may combine bindings into the declared
result type.

## Cardinality

Every binding is `ONE` or `MANY`.

| Method shape | Request | Response |
| --- | --- | --- |
| Unary | `ONE` | `ONE` |
| Server-streaming | `ONE` | `MANY` |
| Client-streaming | `MANY` | `ONE` |
| Bidirectional | `MANY` | `MANY` |

Cardinality changes only through explicit `unnest` and `collect` steps. A
`MANY` binding is linear: one streaming call or one collect step consumes it.
Collect a stream before reusing it.

`max_stream_messages` limits every materialized stream. The executor rejects
an unnest or live response that exceeds the limit.

## Checking

`PipelineChecker` validates a pipeline against its descriptor set before any
service call. It checks:

- the descriptor fingerprint, every service dependency, and required
  `service_closure_fingerprints` entries for each gRPC step's called service;
- method names, request and response types, and streaming flags;
- edge sources, mappings, CEL expressions, projections, and validation types;
- declared input and output cardinality;
- fan-out item and collect shapes; and
- final output mappings.

`PipelineValidation` enforces the contract's structural rules. A caller should
run structural validation and static checking before execution.

## Execution

`PipelineExecutor` calls services through the host-owned `PipelineTransport`.
The transport supplies endpoint and credential policy; the pipeline carries
only logical service dependencies.

Fan-out is available for unary gRPC calls and structured generation. It has
explicit item and concurrency limits, stable branch order, and `FAIL_FAST` or
`CONTINUE` failure behavior. Branch work runs on virtual threads while a
semaphore enforces the declared concurrency cap.

Pipeline and step deadlines bound the run. Synchronous `PipelineExecutor.run`
evaluates each step's `when` gate first and rejects unskipped
`STEP_COMPLETION_EXTERNAL` steps with `FailureKind.EXTERNAL`.

## Segmented execution and durable job coordination

`PipelineExecutor.runSegment` executes a pipeline up to completion or the next
unskipped `STEP_COMPLETION_EXTERNAL` step, returning a sealed `Segment`
(`Segment.Completed` or `Segment.Parked`). Prior `Checkpoint` entries replay
completed steps in order without re-invoking upstream services after verifying:

- canonical SHA-256 fingerprints of the `Pipeline` + descriptor set and the
  binary input message;
- ordered step identity, output `Descriptor` full name and structural
  fingerprint, cardinality (`ONE` or `MANY`), and `max_stream_messages` bounds;
- `StepOutcome` request/response counts (a called step's request count must
  equal what its edge sends), fan-out `BranchOutcome` evidence, declared
  `validate_response` constraints, and linear stream consumption;
- the step's `when` gate, evaluated again over the replayed bindings: a
  checkpoint may record a skip only where the gate is false and a response
  only where it is true.

When an `ExecutionIdentity` (`jobId` + `attempt`) is supplied,
`DynamicPipelineTransport` stamps `x-protomolt-job-id`,
`x-protomolt-step-name`, `x-protomolt-branch-id`, and
`x-protomolt-operation-id` (`<jobId>/<stepName>` or `<jobId>/<stepName>#<index>`)
onto outbound gRPC calls so side-effecting services deduplicate retries across
worker reassignments.

`protomolt-jobs-service` (`PipelineJobCoordinator`,
`WorkflowRunSubmitter.submitPipeline`, `WorkflowRunWorker`, and `complete-step`)
persists a pipeline run in `workflow_run` as protobuf: a `PipelineRunDefinition`
(the pipeline, its transitive descriptor set, the input bytes and both
fingerprints), a `PipelineRunCheckpoints` and, on completion, a
`PipelineRunResult`, each in its own `BYTEA` column. A pipeline row writes none
of the workflow JSON columns. `get-job` and `list-jobs` render the stored
protobuf to JSON for display only; nothing reads that JSON back. Production
workers (`JobsFleetMount`, `JobsModule`, and policy-backed `WorkflowRunWorker`
constructors) resolve `ServiceDependency` endpoints from
`ServiceProfileRepository`, verify per-service schema identity against the
profile's `schema_source.service_closure_fingerprints` (minimal transitive file
closure of the called gRPC service with `source_code_info` stripped and files
sorted by UTF-8 name), and enforce `OutboundChannelPolicy` allowlists,
plaintext/TLS rules, and deadline bounds before opening any channel. Both
`ServiceDependency.service_closure_fingerprints` and
`schema_source.service_closure_fingerprints` are required for gRPC dispatch:
pipelines compiled before this field was required must be recompiled so every
called gRPC service dependency carries its closure fingerprint, and stored
service profiles without `service_closure_fingerprints` must be updated via
`service-refresh`. External
completions validate against the parked step's descriptor and
`validate_response` rules, accept idempotent redeliveries, and refuse altered
intent or conflicting payloads without mutating committed outcomes.

## Submitting a pipeline over the wire

The `submit-pipeline` verb (`SubmitPipeline` on `ProtoMoltService`, scope
`workflow-run`) is how a caller outside the process starts a durable pipeline
run. Its request,
[`SubmitPipelineRequest`](../../surface/grpc/service-contract/src/main/resources/ai/protomolt/proto/grpc/service/v1/protomolt_service.proto),
is protobuf throughout, with no JSON envelope:

| Field | Carries |
|---|---|
| `pipeline` | The compiled `Pipeline`, checked against its own `validate.v1` rules by the request contract |
| `descriptor_set` | A `google.protobuf.FileDescriptorSet` holding the root files and every file they import |
| `root_files` | The names of the files the pipeline's `descriptor_fingerprint` covers; at least one, no repeats |
| `input` | The input message serialized as `pipeline.input_type`; empty bytes are the all-default message. It has no length rule of its own: the request as a whole is bounded by the serving surface's request-size limit and by the caller's payload budget for the scope |
| `job_id` | Optional client UUID, the idempotency key; one is minted when absent |

`SubmitPipelineAction` rebuilds the descriptors with the same code that reads a
stored `PipelineRunDefinition` back, so a run is accepted only in a form the
worker can read. Each of these is refused before anything is stored, with
`ok: false` and the reason in `error`:

- a descriptor set that does not link: a file named twice, an import the set
  leaves out, files that import each other in a cycle, or a file that does not
  build. Every file in the set is built, including files the roots do not
  reach.
- a descriptor set whose imports run deeper than 256 files
  (`PipelineRunCodec.MAX_IMPORT_DEPTH`). The bound is explicit because the
  depth of an import chain is the caller's choice and the expression compiler
  behind the checker descends one stack frame per import.
- a root file the set does not contain.
- a pipeline that fails `PipelineChecker`, including a
  `descriptor_fingerprint` that does not match the root files. `failed_step`
  names the step when the finding belongs to one.
- input bytes that do not decode as the input type, such as a truncated field
  or a string that is not UTF-8.
- a `job_id` already used for a different submission.

An accepted run is stored exactly as `PipelineJobCoordinator.submit` stores
one: a `PipelineRunDefinition` in `pipeline_definition_pb`, with the workflow
JSON columns null. The input is decoded and stored in its deterministic
encoding. `job_id` therefore identifies the pipeline, its root files and the
input message. Resubmitting the same three returns the stored row and status
without writing an event, and the same message written with its fields in
another order counts as the same submission. Any other change is a conflict
that leaves the stored row untouched. Files in the set that the roots do not
reach are linked and checked but not stored, so they do not take part in the
comparison.

## Workflows

`WorkflowPipelineCompiler` converts a `Workflow` into a pipeline, preserves its
typed edges and fan-out policy, derives method shapes from descriptors, and
records the workflow fingerprint. `PipelineChecker` then verifies the compiled
contract independently.

See [workflows and run evidence](workflows.md) for compilation, recording, replay,
and promotion.
