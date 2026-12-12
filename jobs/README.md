# protomolt jobs — asynchronous workflow execution

`run-workflow` is synchronous: the caller holds a gRPC connection while steps
execute serially. That is right for sub-second work and wrong for LLM-scale
work (one item costs a minute of inference; a corpus run is millions of
items). This module runs the **same workflow definition with the same serial
semantics**, detached, as a durable job: Kafka in, Kafka events out,
Postgres as the truth.

Two Gradle modules:

- **`jobs/proto`** (`protomolt-jobs-proto`) — the wire contract
  (`ai.protomolt.proto.jobs.v1`): `WorkflowRunEvent` (the lifecycle envelope on
  the events topic) and `WorkflowRunRequest` (the request-topic payload for
  broker-native submission). Messages only — the verbs are descriptor-native
  ProtoMoltService actions, so there is no gRPC service here.
- **`jobs/service`** (`protomolt-jobs-service`) — the store, the worker, the
  outbox relay, and the five verbs. Framework-free: plain JDBC over
  HikariCP + Flyway, plain kafka-clients, virtual threads.

## The contract

**Table: `workflow_run`** (Flyway `V1__workflow_runs.sql`). One row per job: the
workflow envelope and input snapshotted INTO the row at submit (a workflow edited
later never shifts a live job), status, attempt counter, the ordered
`checkpoints` JSONB array, result/verdict/error, lease owner + expiry,
timestamps. Status machine:

```
QUEUED → RUNNING → COMPLETED
                 → WAITING   (parked on an external-completion step)
                 → QUEUED    (retryable failure, backoff via run_after;
                              or lease expiry swept back)
                 → FAILED    (a validation verdict or non-retryable error)
                 → DEAD      (attempts exhausted — the dead-letter state)
```

**Table: `workflow_run_events_outbox`**. Every commit point above inserts one
outbox row in the SAME TRANSACTION as the job mutation, so an event can
never drift from the state change it describes. The relay drains PENDING
rows to the **`workflow-run-events`** topic, keyed by `job_id` (one job's
events are partition-ordered). Delivery is at-least-once: publish first,
mark PUBLISHED after the ack; consumers dedupe on `WorkflowRunEvent.event_id`
(the outbox row id). A row whose relay attempts reach 10 lands FAILED — that
row IS the DLQ; the relay deliberately never re-enqueues it.

**Topic: `workflow-run-requests`** (name from `WorkflowRunsConfig.requestTopic`).
Producing a `WorkflowRunRequest` keyed by `job_id` is exactly equivalent to
`submit-workflow` with a stored workflow name — broker-native clients never touch
gRPC. The worker consumes with group `protomolt-jobs-worker`, commits the
offset only after the row commits (at-least-once; the insert is idempotent
on `job_id`). An unknown workflow name writes a FAILED row loudly — nothing is
silently dropped.

**The five verbs** (ProtoAction implementations; a server without
`--jobs-jdbc`/`--jobs-kafka` answers all five `unavailable`):

- `submit-workflow` — `{workflow | workflowName, input, jobId?}` → `{ok, jobId,
  status}`. Verifies the workflow before persisting; `jobId` is the idempotency
  key (a uuid is minted when absent; resubmitting returns the existing row).
- `submit-pipeline` - `SubmitPipelineRequest {pipeline, descriptor_set,
  root_files, input, job_id?}` → `{ok, jobId, status}`. The typed submission for
  a compiled `Pipeline`, protobuf from end to end; see
  [Durable pipeline runs](#durable-pipeline-runs).
- `get-job` — `{jobId}` → the full row: input, checkpoints, result.
- `list-jobs` — `{status?, workflowName?, limit?, offset?}` → summary rows
  (no input/checkpoints/result), newest first; limit defaults 50, caps 500.
- `complete-step` — `{jobId, stepName, response}` → the human-in-the-loop
  lane; see below.

## Checkpointing, retries, verdicts, poison

**Step checkpointing is the whole game.** Each step's response is persisted
as canonical protobuf wire (`responseBase64`) on the job row (same transaction
as its STEP_CHECKPOINT event) before the
next step runs, so a worker crash — or a lost lease swept back to QUEUED —
resumes at the first missing checkpoint instead of at step zero. Non-skipped
checkpoint entries without `responseBase64` (including pre-upgrade external step
completions recorded as JSON-only `response`) are refused on resume with
`CorruptCheckpointException`; before upgrading, operators should allow runs with
completed external steps to finish or cancel them. The
in-flight step that never checkpointed re-executes: **side-effecting steps
must be idempotent on `job_id + step_name`**. Likewise, a store failure
inside the checkpoint observer requeues the job (the response may not have
persisted); it never settles as failed work.

The failure model rides `WorkflowRunner.WorkflowExecutionException.kind()`:

- **Retryable** — kind GRPC with UNAVAILABLE / DEADLINE_EXCEEDED /
  RESOURCE_EXHAUSTED, or kind DEADLINE. Requeues with exponential backoff
  (`base * 2^(attempt-1)` seconds) until `attempt == max_attempts`, then
  lands DEAD with the last error verbatim. Operator territory: nothing
  re-enqueues a DEAD job.
- **Verdict** — kind VALIDATION. The job FAILS with the violations in the
  record. This is not an error; it is the workflow's answer, and the review
  queue consumes these events directly.
- **Non-retryable** — GATE / MAPPING / WORKFLOW. Deterministic corruption;
  the job FAILS loud.

## Park / resume (external steps)

A step declaring `completion: "external"` (or `STEP_COMPLETION_EXTERNAL` in a
`Pipeline`) parks the job: the worker persists
the checkpoint prefix, writes the WAITING event, and stops (the workflow
deadline bounds a segment, not the hours a human may take). `complete-step`
supplies the response: the job's state is gated first (only a WAITING job
parked on exactly that step accepts it), the response is parsed against the
step's output type and — when the step declares `validate` — checked against
its declared rules (a rejection fails the job as a verdict). Accepted, the
checkpoint appends and the job requeues in one transaction; the worker fleet
runs the next segment. Redelivering a completed step is idempotent, while
reusing a `jobId` or completing an already-settled step with an altered
definition, input, or response payload is refused as a conflict without
mutating the committed outcome.

## Durable pipeline runs

`PipelineJobCoordinator` and `WorkflowRunSubmitter.submitPipeline` run compiled
`ai.protomolt.proto.pipeline.v1.Pipeline` definitions on the same `workflow_run`
state machine, lease sweeper, `WorkerClaim` fencing, and outbox relay:

- Callers outside the process submit through the `submit-pipeline` verb
  (`SubmitPipeline` on `ProtoMoltService`, scope `workflow-run`, like
  `submit-workflow`). Its request carries the `Pipeline`, the
  `FileDescriptorSet` it was compiled against, the names of the root files the
  pipeline's `descriptor_fingerprint` covers, the input serialized as
  `pipeline.input_type`, and an optional `job_id`. No JSON is parsed on this
  path. Before anything is stored the verb links every file in the set and
  refuses a set that names a file twice, leaves an import out, imports
  deeper than 256 files or does not build; refuses a root file the set
  lacks; checks the pipeline with `PipelineChecker` (the refusal names the
  failing step); and decodes the input against the linked input type,
  refusing bytes that do not decode.
  The decoded input is stored in its deterministic encoding, so `job_id`
  keys the pipeline, its root files and the input message: an identical
  resubmission returns the stored row, the same message written with its
  fields in another order is the same submission, and any other change is
  refused as a conflict without touching the row.

- A pipeline run is stored as protobuf. `pipeline_definition_pb` holds a
  `PipelineRunDefinition`: the `Pipeline`, its topological `FileDescriptorSet`
  closure, the input message bytes (`bytes`, `uint64`, `google.protobuf.Any`,
  and unknown fields remain intact across restarts) and the SHA-256 pipeline
  and input fingerprints. A pipeline row leaves the workflow JSON columns
  (`workflow_definition`, `input`, `checkpoints`, `result`) null, and a table
  constraint refuses a row that is both kinds.
- `WorkflowRunWorker` executes segments via `PipelineExecutor.runSegment` with
  `ExecutionIdentity(jobId, attempt)` so outbound calls propagate
  `x-protomolt-operation-id` (`<jobId>/<stepName>` or `<jobId>/<step>#<branch>`)
  to downstream gRPC services. Production workers resolve pipeline
  `ServiceDependency` targets and transport security from
  `ServiceProfileRepository` and validate every target, TLS setting, and call
  deadline through `OutboundChannelPolicy` / `ChannelFactory` before opening
  outbound channels, closing owned channels on worker shutdown.
- Profile-to-pipeline schema identity uses the shared canonical transitive
  service-closure fingerprint (`DescriptorFingerprints.serviceClosureFingerprint`):
  starting from the target service's defining file, walking its minimal transitive
  import closure, stripping `source_code_info`, sorting closure files in UTF-8
  lexicographical order by file name, and hashing the deterministic
  `FileDescriptorSet` serialization with SHA-256. Reflected profiles store per-service
  closure fingerprints in `schema_source.service_closure_fingerprints` alongside the
  whole-artifact `descriptor_fingerprint`, and compiled pipelines carry matching
  per-service closure fingerprints on `ServiceDependency.service_closure_fingerprints`.
  A pipeline targeting one service matches a reflected profile hosting additional
  unrelated services regardless of reflection file discovery order or source comments,
  while any schema change in the target service or its transitive imports is refused
  before connecting. A profile or pipeline dependency that does not declare
  `service_closure_fingerprints` for the called service is refused at submit and
  dispatch time. Stored profiles registered before `service_closure_fingerprints`
  was introduced must be refreshed with `service-refresh`, and pipelines compiled
  before this requirement must be recompiled so each called service dependency
  carries its closure fingerprint.
- `pipeline_checkpoints_pb` holds a `PipelineRunCheckpoints`: per step, the
  output message bytes, cardinality (`ONE` or `MANY`), `StepOutcome` counts and
  fan-out `BranchOutcome` evidence. `pipeline_result_pb` holds the
  `PipelineRunResult`. `get-job` and `list-jobs` render these to JSON for
  display (`{"items": [...]}` for streams); that JSON is output only.
- `complete-step` settles both unary (`ONE`) and server-streaming (`MANY`, via
  `{"items": [...]}`) external pipeline steps, enforcing `max_stream_messages`
  and `validate_response` before requeuing.
- A message type that does not print as a JSON object (the wrapper types,
  `Timestamp`, `Duration`, `FieldMask`, `ListValue`, `Value`) is carried as
  `{"value": <its proto3 JSON>}` wherever these verbs need an object: a run's
  input and result in `get-job`, and a unary `complete-step` response. Stream
  items are carried as they print.
- `JobsModule` contributes all five job verbs (`submit-workflow`,
  `submit-pipeline`, `get-job`, `list-jobs`, and `complete-step`).

## Per-target concurrency

The cap exists because the inference tier's bottleneck is one box per
model, and an uncapped worker fleet will DDoS it. Each worker allows
`maxConcurrentPerTarget` calls in flight to one target.

- **Workflow runs** acquire a permit for the target of the job's NEXT
  unexecuted step before running a segment and release it when the segment
  ends. This is an approximation: a segment may call several targets, so
  the cap throttles the step each job is about to run rather than every
  call in flight.
- **Pipeline runs** acquire the permit at each call, keyed by the endpoint's
  `host:port`, and release it when the call returns. The key is normalized
  so two spellings of one host share one pool: DNS names fold case and drop
  a trailing root dot, and IP literals canonicalize. DNS aliases are not
  unified, because that would need resolution the worker deliberately does
  not do before the outbound policy check, so two names for one host remain
  two targets to the cap. Every call is covered,
  including each fan-out branch, and a step that its gate skips or that
  parks for external completion takes no permit and reads no service
  profile. Waiting for a permit counts against the step deadline; when the
  deadline passes first the call is not made and the run is retried.

Workflow steps that supply a resolver target such as `dns:///Example.COM:0443`,
`ipv4:127.0.0.1:443`, or `ipv6:[::1]:443` use the exact target string as the
permit key. Changing the spelling of that string selects a separate pool.

When a worker is closed while a pipeline call is in flight, the run is not
failed: it keeps its claim and is recovered when the lease expires.

## Wiring

The pieces are plain constructors (no framework, no DI):

```java
WorkflowRunDatabase database = new WorkflowRunDatabase(new WorkflowRunStoreConfig(jdbcUrl, user, password));
JdbcWorkflowRunStore store = new JdbcWorkflowRunStore(database);
WorkflowRunWorker worker = new WorkflowRunWorker(store, actionContext, workflowRepositoryOrNull,
        new WorkflowRunner(), config);          // config: WorkflowRunsConfig
worker.start();                              // workerCount claim loops + request-topic consumer
WorkflowRunEventRelay relay = new WorkflowRunEventRelay(store,
        WorkflowRunEventRelay.newProducer(bootstrap, schemaRegistryUrlOrNull),
        config.eventsTopic(), Duration.ofMillis(500), 100);
relay.start();
```

The verbs take the same store (`new SubmitWorkflowAction(store, repository,
maxAttempts)` etc.); passing a null store makes them answer `unavailable`,
which is how a server without jobs configured mounts them anyway.

## v1 deferrals (explicit, not forgotten)

- **Payloads ride inline in the row** (`input`, `checkpoints`, `result` as
  JSONB). The `input_ref`/`result_ref` columns for the repo-service
  claim-check (rustfs, versioned) exist but are unwired; step responses are
  small protos, so rows stay small until decoration-scale outputs arrive.
- **No `WatchJob` streaming RPC** — the events topic is the watch lane;
  `get-job`/`list-jobs` cover the CLI and 2am debugging.
- **`run-workflow` is unchanged** — async is an execution mode, not a workflow
  dialect. The worker replays the same definition through the same
  `WorkflowRunner` (`runSegment`), so a workflow means exactly the same thing in
  both modes.
- **Poison request records kill the consumer thread** (logged loud; the
  claim loops keep serving verb-submitted jobs and the broker retains the
  records). A request-tombstone/DLQ lane is a later refinement.

## Tests

- Unit (no Docker): `WorkflowRunWorkerTest` drives the complete / park-resume /
  retry-dead / verifier-rejection / gate-skip / checkpoint-hiccup cycles
  against in-process gRPC services and an in-memory store;
  `WorkflowRunActionsTest` covers the workflow verbs' envelopes and the null-store
  `unavailable` answer; `SubmitPipelineActionTest` sends typed `submit-pipeline`
  requests through the catalog and pins storage, idempotency and each refusal.
- Integration (`*IT`, the `integrationTest` task, Docker required):
  `JdbcWorkflowRunStoreIT` against PostgreSQL 17 (claim under concurrency,
  lease sweep, checkpoint transactions, outbox DLQ) and `WorkflowRunKafkaIT`
  against Redpanda (request-topic submit → workflow execution on a real
  localhost gRPC server → relayed lifecycle events, plus the
  unknown-workflow-name loud failure).
