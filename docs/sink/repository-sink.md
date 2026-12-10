# Repository Sink (`RepositorySinkService`)

`ai.protomolt.proto.repo.sink.v1.RepositorySinkService` is the explicit boundary for publishing selected protobuf processing state or an authorized repository-backed revision as an immutable digital asset or rendition in `DocumentArchive` over v2 `DocumentService`.

## Processing Persistence vs. Repository Publication

Workflow and job persistence (`WorkflowRunStore`) retains binary-faithful step checkpoints (`responseBase64`) strictly for operational replay, resume, and inspection. Running or checkpointing a workflow step never creates a repository document, archive entry, or revision on its own.

Durable repository publication happens only when a workflow step or an authenticated caller explicitly invokes `RepositorySinkService.PublishRepositorySink`:

- Deleting or purging workflow-run rows leaves published repository assets, retained `RepositorySchemaAsset` descriptors, and `RenditionProvenance` records intact.
- First publication from processing state (`ProcessingStateSource`) records `source_revision = 0` alongside `processing_run_id`, `processing_step_name`, and `processing_input_id` rather than fabricating a prior repository revision.

## Contract Surface (`repository_sink.proto`)

`RepositorySinkService` exposes five unary RPCs over gRPC and the repository Connect HTTP gateway (`ConsoleProcedures.ALL`):

1. `ListSaveAsCapabilities`: inspects an authorized `SinkSource` against the host's enabled `RendererRegistry` capabilities without mutating state or authorizing writes. Source payloads on repository revisions decode strictly from closed retained `FileDescriptorSet` bytes (`GetSchemaDescriptor`), never from a live schema registry. Callers may supply optional per-provider `SaveAsCandidateOptions` (`candidate_options`) to re-evaluate compatibility for a specific option configuration (such as projected Parquet columns), and incompatible verdicts attach structured `SaveAsOptionRemediation` metadata indicating field-level incompatibilities and whether explicit option values (such as excluding unsupported `google.protobuf.Any` columns) resolve the incompatibility.
2. `PublishRepositorySink`: admits, authorizes caller read and writer grants, freezes `current` source revisions once at admission, binds `operation_id` to the canonical `(source + conversion + destination)` SHA-256 intent digest, executes optional bounded conversion via `RendererRegistry` outside any catalog transaction, and streams output through `RenditionUploads` into v2 `DocumentService.UploadDocument`.
3. `GetRepositorySinkJob`: returns the durable `RepositorySinkJob` (`QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, or `UNRESOLVED`). Active jobs carry a renewable `owner_id` / `lease_epoch` / `lease_expires_at` lease so peer host instances never clobber a running job; expired or `UNRESOLVED` jobs are fenced (`lease_epoch + 1`) and reconciled against `DocumentService.GetOperationOutcome`. Failed and cancelled snapshots also check for a late recorded commit without claiming a new execution lease.
4. `CancelRepositorySinkJob`: records durable cooperative cancellation (`cancel_requested = true`) without falsifying `CANCELLED` while a peer owner still holds a live lease; the active owner observes `cancel_requested` on heartbeat and pre-commit lease fencing, aborts before repository commit, and transitions the job to `CANCELLED`.
5. `ListRenditionProvenance`: inspects current or historical archive entry versions and returns persisted `RenditionProvenance` records enriched with `current_source_revision` and `source_stale` currency metadata.

## Concurrency, Idempotency, and Authorization

- **Independent destination preconditions**: `SinkDestination` carries `create_only` and `expected_destination_version` independently of `source_revision`, refusing concurrent destination edits with `ABORTED` instead of overwriting newer revisions.
- **Retry binding**: repeating `PublishRepositorySink` with the same `operation_id` and identical canonical intent replays the committed outcome (`replayed = true`) without creating a duplicate version; reusing `operation_id` with altered source, conversion, or destination intent fails with `ALREADY_EXISTS`.
- **Live pre-commit writer verification**: `RepoSinkAuthorization` captures the admitting caller and re-evaluates both `RepoCallerBindings` and live `Catalog` writer grants immediately before staging and committing bytes (`callForCommit`). Revoking writer authority while an asynchronous conversion is running fails the job with `PERMISSION_DENIED` (`bytes_committed = 0`).
- **Explicit representation loss**: direct protobuf saves stamp `authoritative_protobuf = true`; converted renditions (Markdown, HTML, PDF, Parquet) always stamp `authoritative_protobuf = false` with the provider's `loss_description` and are refused if later selected as a protobuf `ArchiveRenditionSource`.

### Late commits after lease expiry or cancellation

Cancellation is best effort once an upload has passed its final lease check. An
empty operation-outcome lookup does not prove that the upload cannot commit later.
`GetRepositorySinkJob`, repeated cancellation, and publish replay reconcile failed
or cancelled snapshots against the same downstream operation ID. A recorded success
corrects the job to `SUCCEEDED`, recovering bytes and provenance from the committed
revision without rendering again or creating a new revision.

The correction compares the observed owner, lease epoch and terminal state atomically.
It cannot overwrite a newer retry or an existing success, and ordinary stale-worker
transitions remain fenced. An absent outcome leaves the snapshot unchanged; lookup
or provenance-read failures propagate without inventing success. Publish retries of
retryable failures still require writer authority before changing the job; read-only
callers can reconcile through `GetRepositorySinkJob`.

Every read of a failed or cancelled job performs this outcome lookup, including
jobs whose latest failure occurred before upload. This deliberately couples their
read availability to `DocumentService`: an unavailable lookup fails the read even
when a durable terminal receipt exists, and repeated polling repeats the lookup.
The latest failure reason alone does not prove that an earlier attempt cannot
still commit. Retries reuse the downstream operation ID, and a retry can fail
while rendering after an earlier attempt's empty outcome lookup. Skipping checks
based only on that rendering failure would hide the earlier attempt's late commit.

## Parquet Rendition Provider (`protomolt-emit-parquet`)

`ai.protomolt.proto.emit.parquet.ParquetRendererProvider` qualifies `ParquetEmitter` behind `RendererProvider` so authorized protobuf processing outputs or repository-backed revisions can be saved as non-authoritative `.parquet` renditions (`application/vnd.apache.parquet`) without loading Hadoop runtime classes.

### Provider Profiles

The provider never guesses or flattens arbitrary nested repeated fields; every conversion uses an explicit profile:

1. **Single-document profile (`ai.protomolt.emit.parquet.single`, `source_profile = "protobuf.single_message"`)**: discovered via `ServiceLoader` and mounted by default in `RepoServices.defaultSaveAsRenderers()`. Renders one authorized protobuf message (an archive protobuf rendition, document main payload, named part, or unpacked `google.protobuf.Any` occurrence) into a 1-row Parquet artifact.
2. **Declared projection profiles (`ParquetRendererProvider.projected(...)` and `ParquetRendererProvider.projectedRepeated(...)`)**: bind a custom `provider_id` and `source_profile` to an explicit `sourceDescriptor` and compiled `MessageProjection`. Single-row projection maps one message to one target row; repeated-row projection extracts elements strictly from an explicitly declared repeated message `FieldDescriptor` on `sourceDescriptor` and projects every element into the target row schema, failing closed if any element fails projection or validation.

Single-row projected profiles compare the declared source fields against the supplied
descriptor, including nested message fields. Repeated-row profiles check the selected
container field and its element schema, not unrelated container siblings. Both also
check the actual enum and child-message values encountered by the input value walk
before projection, since an in-memory message can contain independently linked values.
Enum full names, symbol-to-number mappings, and the canonical symbol for each number
must agree, including aliases. Incompatible types are refused before output. Each
schema compatibility walk checks a descriptor pair once and refuses more than 4096
distinct field comparisons. Independently linked compatible schemas remain supported.

### Typed Options (`ParquetRendererOptions`)

`ai.protomolt.proto.emit.parquet.v1.ParquetRendererOptions` (`parquet_renderer.proto`) is advertised via `RendererCapability.options_type` with closed `FileDescriptorSet` bytes returned by `ListSaveAsCapabilities`:

- `columns`: optional top-level column names to project into the Parquet schema (empty retains all fields on the row descriptor; blank, dotted, duplicate, or unknown column names are rejected).
- `masked_sensitivity_classes` and `mask_strategy` (`PARQUET_MASK_STRATEGY_REDACT` default, or `PARQUET_MASK_STRATEGY_REMOVE`): applies `SensitivityMasker` to fields annotated with `[(ai.protomolt.proto.meta.v1.field).sensitivity = "..."]` after message validation and before Parquet encoding. Keyed encryption strategies (`ENCRYPT`/`DECRYPT`) and validation bypass (`skipValidation`) are deliberately excluded from `ParquetRendererOptions`.
- `max_output_bytes`: optional tighter ceiling (`1..provider.max_output_bytes`; `0` uses the provider's bounded ceiling, 32 MiB by default and at most 64 MiB).
- `mapping_id` and `policy_id`: optional governance identifiers echoed alongside `ConversionSpec.mapping_id` and `ConversionSpec.policy_id`.

### Fail-Closed Refusals, Bounds, and Boundary Separation

- **Refusal policy**: empty root or nested message schemas, cyclic/recursive message schemas (outside `google.protobuf.Struct`, `Value`, and `ListValue`), opaque `google.protobuf.Any` columns (unless unpacked via `occurrence_field_path`, projected out via `columns`, or mapped away via `MessageProjection`), unknown wire fields, unrecognized enum numbers, and `ProtoValidator` rule violations are deterministically refused before repository commit.
- **Bounded materialization and cooperative cancellation**: `ParquetEmitter` streams output through a bounded `OutputFile` that checks `Cancellation` before each row and on every `PositionOutputStream` write, aborting with `LIMIT` (`RESOURCE_EXHAUSTED`) before writing past `max_output_bytes` or `CANCELLED` without committing partial renditions.
- **Separate from object-store and table sinks**: `Save as...` Parquet writes a single immutable repository rendition artifact with `RenditionProvenance` (`authoritative_protobuf = false`). Direct object-store Parquet emission (`S3ParquetSink` in `protomolt-emit-s3`) and governed Apache Iceberg table sinks remain independent delivery paths.
