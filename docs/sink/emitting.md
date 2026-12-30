# Emitting bundles

The `acquire/gather/*` modules turn locations into proto sources. The
`sink/emit/*` modules reverse the flow. Renderers turn schemas or messages
into an ordered **bundle** of files. **Sinks** deliver a bundle to a
destination the caller names explicitly. Nothing in the emit pipeline ever
chooses a location on its own, keeping the toolkit's disk-footprint rule:
message data goes only where a caller deliberately sends it.

| Module | What it adds |
|---|---|
| `protomolt-emit` | `Bundle`, `BundleSink`, `DirectorySink`, in-memory zip |
| `protomolt-emit-git` | Optional `ai.protomolt.proto.emit.git.GitSink` delivery |
| `protomolt-emit-okf` | Open Knowledge Format renderer + the `emit-okf` verb |
| `protomolt-emit-parquet` | Descriptor-driven Parquet files from protobuf messages |
| `protomolt-emit-parquet-s3` | Parquet files uploaded to any S3-compatible store (RustFS, AWS S3) |

## Processing persistence and repository sinks

The [repository requirements](../design/parts-based-repository-requirements.md#processing-persistence-and-repository-sinks)
distinguish two operations:

| Operation | Purpose | Result |
|---|---|---|
| Persist a processing step | Retain processing protobuf state for checkpoint/replay | Resumable processing state |
| Execute a repository sink | Publish selected current state as an asset or rendition | Committed repository identity, revision and save outcome |

A workflow can persist after every step while publishing only selected outputs.
An asset may contain the selected protobuf itself; conversion is optional.
For a different representation, descriptor-based projection maps the selected
state into a supported model, a renderer produces the target bytes, and the
repository sink saves them. Kafka delivery and external graph/search publication
are other sink operations with separate receipts, not repository renditions.

For example, a workflow can checkpoint parser and NLP results, explicitly save
the selected NLP state as a repository asset, and later publish that committed
revision to search. Another selected step can render a Parquet rendition. The
checkpoint does not imply either publication, and a successful repository save
does not imply search visibility. Configuring a sink step can automate the save;
discovering an installed renderer alone cannot authorize it.

The planned integration reuses these existing boundaries:

- [WorkflowRunWorker](../../jobs/service/src/main/java/ai/protomolt/proto/jobs/service/worker/WorkflowRunWorker.java)
  and [WorkflowRunStore](../../jobs/service/src/main/java/ai/protomolt/proto/jobs/service/store/WorkflowRunStore.java)
  illustrate existing execution/checkpoint ownership. Trace the actual caller's
  persist/replay path before wiring a sink; do not add another checkpoint engine.
  This distinction describes responsibilities, not a certification of every
  existing checkpoint storage encoding.
- [MessageProjection](../../transform/projection/src/main/java/ai/protomolt/proto/projection/MessageProjection.java)
  and the emitters below supply optional mapping/rendering. `Bundle` and the
  current Parquet writer materialize bytes in memory, so their limits must be
  explicit. They are not already an unbounded streaming conversion SPI.
- [RenditionUploads](../../repo/archive/src/main/java/ai/protomolt/proto/repo/archive/RenditionUploads.java)
  sends rendition data through v2 `DocumentService.UploadDocument`.
  [DocumentUploads](../../repo/accession/src/main/java/ai/protomolt/proto/repo/accession/DocumentUploads.java)
  and [DocumentSaves](../../repo/accession/src/main/java/ai/protomolt/proto/repo/accession/DocumentSaves.java)
  own admission and publication. Sinks must use these public boundaries rather
  than write directly to backing object-store paths.

The sink freezes the selected state, input/schema identities, destination,
renderer/options when present, and publication operation identity. If the state
came from a repository revision, retain that source revision. If it has not yet
been published, retain its actual processing input/result identity. Do not
pretend every processing output already has a repository address.

After commit, record the returned asset/revision and save outcome as the sink
step's result. A crash between repository commit and checkpoint acknowledgement
requires reconciliation/replay of the same save intent, not a new publication
identity. Changed output under that identity is a conflict. Source checkpoint
cleanup must not silently invalidate a published asset's required bytes or
provenance; use the repository's retention and reference rules.

The generic provider discovery and repository-sink workflow remain planned:
[renderer SPI #817](https://git.rokkon.com/ai-pipestream/protomolt/issues/817),
[repository sink #818](https://git.rokkon.com/ai-pipestream/protomolt/issues/818),
[Parquet provider #819](https://git.rokkon.com/ai-pipestream/protomolt/issues/819),
and [console #820](https://git.rokkon.com/ai-pipestream/protomolt/issues/820).
The console's Save-as action and configured workflow sink should share the same
publication semantics. Neither requires every persisted step to become an asset.

## The bundle and its sinks

A `Bundle` is an insertion-ordered map of bundle-relative paths to bytes.
Paths are validated on entry (no absolute paths, no `..`), so no sink can be
steered outside its destination.

```java
Bundle bundle = Bundle.builder()
        .add("index.md", "# hello\n")
        .add("tables/orders.md", ordersDoc)
        .build();

new DirectorySink(Path.of("/srv/knowledge")).write(bundle);
new ai.protomolt.proto.emit.git.GitSink(Path.of("/srv/knowledge-repo"), "Update knowledge bundle").write(bundle);
byte[] zip = Bundles.zip(bundle); // deterministic, entirely in memory
```

`DirectorySink` is write-only: it creates and overwrites the bundle's own
files and never deletes anything else. `GitSink` opens (or initializes) a
repository, stages exactly the bundle's paths, and commits: an unchanged
bundle produces no commit, so it is safe to emit on every schema change.
An S3 sink is planned as the next destination.

## Open Knowledge Format bundles

[OKF v0.3](https://github.com/open-knowledge-format/open-knowledge-format/blob/main/SPEC.md)
is an open, vendor-neutral format for the curated knowledge agents and
data catalogs consume: plain markdown files with YAML frontmatter, one file
per concept, cross-linked into a knowledge graph.

ProtoMolt renders that straight off descriptors, because the schema already
carries the knowledge:

- every message, enum, and service becomes a concept document
  (`messages/<full.name>.md`, ...), with `type`, `title`, `description`, and
  `tags` frontmatter filled from the `ai.protomolt.proto.meta.v1`
  annotations;
- the `# Schema` table lists each field with its type, label, declared
  description, and sensitivity class, a column generic producers
  cannot offer because their metadata does not travel with the schema;
- message-typed fields become file-relative links to their type's concept
  document, so the descriptor graph *is* the knowledge graph;
- `index.md` files provide progressive disclosure, and the bundle root
  declares `okf_version: "0.3"`.

The `emit-okf` verb (available on gRPC, REST, MCP, and the registry's action
mount like every other verb) takes the standard schema envelope and returns
the bundle inline plus as one base64 zip:

```json
{"schema": {"sources": {"shop/v1/shop.proto": "..."}}, "title": "Shop schemas"}
```

Set `nested` to `true` to place the returned files in a subdirectory of a
larger bundle. Its index has no frontmatter, so the parent supplies the
bundle metadata. Links resolve from each containing file in either mode.

No destination rides in the request: a remote caller gets bytes, never a
say in server filesystem paths. Delivery is the caller's move through a sink.

### A whole registry as a knowledge bundle

`OkfRegistryBundles.render(store, options)` renders every subject in a
schema registry: each subject becomes a `Registry Subject` concept with its
version table, a `resource` link to the registry API, and links to the
message types its latest schema declares: which get the standard concept
documents. Pointed at a `GitSink` on the registry's own repository, the
documentation lives beside the schemas it describes and updates with them.

## Parquet

`protomolt-emit-parquet` writes protobuf messages: dynamic or generated,
only the descriptor matters: as Parquet, entirely in memory:

```java
byte[] parquet = ParquetEmitter.toBytes(descriptor, messages);
Bundle file = ParquetEmitter.bundle("readings.parquet", descriptor, messages);
```

Mapping: plain singular scalars are `required` (proto3 defaults are values),
`optional`-keyword scalars and message fields are `optional` and written only
when present, repeated fields are `repeated`, maps are repeated
`(key, value)` groups, enums are plain UTF-8 strings holding the value
name, and unsigned 32-bit values widen to `int64` so no value changes
sign. Empty message types (`google.protobuf.Empty`, `message Empty {}`, or
nested fields of an empty message type) have no leaf columns and are rejected
with the message type and field path named; recursive message types outside the
JSON well-known family (`Struct`, `Value`, `ListValue`) cannot exist in a
columnar schema and are rejected with the cycle named.

Every message is validated against the constraint and CEL rules its descriptor
declares before it is written, and the write fails on the first offending
message with every violation named. Opt out per export with
`ParquetExportOptions.NONE.withoutValidation()` (or on any other options
instance): for replaying rows that predate the rules, or when an upstream
stage already validated.

### Projection and masking on export

`ParquetExportOptions` controls what leaves in the file. Two independent tools:

```java
// Keep only some columns:
ParquetEmitter.toBytes(descriptor, messages, ids,
        ParquetExportOptions.project(Set.of("id", "amount")));

// Obscure sensitive fields, keeping every column:
ParquetEmitter.toBytes(descriptor, messages, ids,
        ParquetExportOptions.masking(Set.of("pii"), SensitivityMasker.Strategy.REDACT, null));
```

**Projection** drops columns from the file schema entirely (only top-level
column names are valid selectors; unknown or nested dotted names are rejected);
**masking** runs each
message through `SensitivityMasker` first, so fields carrying one of the named
sensitivity classes are redacted, encrypted, or cleared before they are written.
They compose. One distinction that matters: a proto3 plain scalar is a `required`
column, so `REMOVE` only clears it to its default: a zero still writes. To keep a
sensitive column *out* of the file, project it out; use `REDACT`/`ENCRYPT` to keep
the column and obscure the value. Masking reads the `sensitivity` field option, so
the descriptor must carry ProtoMolt's metadata extensions (as `compile` and
`reflect` produce) or nothing is masked. No Hadoop is added: the same
classloader-isolation test covers the export path.

The module depends on `parquet-hadoop` and `snappy-java`, with **zero Hadoop
jars**. Hadoop types appear only in `parquet-hadoop` method signatures
(compile-time), never at run time: the emitter supplies its own snappy-java
codec factory, so parquet's default `CodecFactory` (which materializes a
Hadoop `Configuration` and with it the 19 MB client-api jar plus the 34 MB
client runtime) is never touched. This is not an aspiration but a test:
`HadoopFreeParquetTest` runs the writer inside a classloader with every
Hadoop jar removed, so any regression fails naming the offending class. The
module is deliberately a leaf: depend on it only where Parquet output is
wanted.

### Landing files on S3

`protomolt-emit-parquet-s3` is the destination half: `S3ParquetSink` renders with
`ParquetEmitter` and uploads the bytes with one `putObject` per file, to any
S3-compatible store. `S3Clients` builds the client in the same idiom as
`protomolt-iceberg-s3`'s `S3Catalogs` - path-style with an endpoint override for
self-hosted stores (RustFS, SeaweedFS, Ceph), region-only for AWS S3:

```java
try (S3ParquetSink sink = new S3ParquetSink(
        S3Clients.pathStyle("http://localhost:9000", "us-east-1", accessKey, secretKey),
        "readings-lake")) {
    sink.put("readings/part-00000.parquet", descriptor, messages);
}
```

The bucket is fixed at construction and keys are validated as relative, so a caller
can name files but never steer the sink to another store. The Confluence connector's
`ParquetChangeSink` builds on it: crawl output buffers per entity kind and flushes to
`<prefix>/<entityType>/<runId>-part-<NNNNN>.parquet` once
`CONFLUENCE_PARQUET_S3_BUCKET` is set.

Alongside that raw archive, `ProjectedParquetChangeSink` (activated by
`CONFLUENCE_PROJECTED_PARQUET_S3_BUCKET`, same `CONFLUENCE_PROJECTED_PARQUET_S3_*`
option family) writes a derived dataset: every change is projected through the
`MessageProjection` engine into one flat `ConfluenceContentRow` (change id, operation,
content id and type, space, title, unified status, author, created_at, web URL,
version number, label names, storage-body length), where the page and blog post arms
of the entity oneof fill the same columns via the projection's candidate paths. Rows
land at `<prefix>/content/<runId>-part-<NNNNN>.parquet` (default prefix
`confluence-content-rows`), and DELETE changes appear as tombstone rows with only the
identity and operation columns set.

There is intentionally no `emit-parquet` verb: Parquet output is message
data, and this surface keeps message data out of server-side destination
arguments. Use the library API (or `S3ParquetSink` above) where
the caller is the operator.
