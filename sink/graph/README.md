# Trusted snapshot graph projection

## Implementation contract (recorded before edits)

Issue #752; branch `feat/752-jena-snapshot-projector`; clean starting commit
`bfcc7f816b2263cc6cd211ec40631e2a71ea32f7`, intentionally stacked on #747.
Owned scope: optional `sink/graph`, settings and BOM/catalog registration.

Behavior: an explicitly trusted caller supplies an authorized exact revision,
protobuf snapshot and genuine retained evidence. Replace one view (links, scheme
or concepts) of the document's derived graph, a named graph per view under one
revision guard, in one abortable Jena transaction. Refuse missing evidence, stale
revisions and conflicting same-revision replays. Delete using an authorized
tombstone; keep the guard to prevent stale resurrection.

Reuse: `SourceRevision`, full `NodeAddress`, `ListLinksResponse`,
`PartSchemaBinding`, `ResolvedOccurrence`, `DocumentManifest`, `ConceptScheme`,
`SkosConverter`, `ProtoValidator`/`ProtomoltRuleSource`, `MessageFingerprints`,
`Rfc3986` and Jena Dataset transactions. There is no existing snapshot projector.
No generic mapper is needed for this small explicit RDF relation mapping.

Verified read path: `AccessionGrpcService.listLinks` ->
`DocumentLinkReads.listLinks` -> `DocumentReads.coreLinks → DocumentCoreLinkDecoder.decode` ->
authorized retained CORE/schema reads -> `ListLinksResponse`. This response has
neither source address nor schema evidence. The caller must supply those from
that same authorized revision; this library cannot derive them from the response.
ConceptScheme likewise has no repository identity. The projector does not decode
an Any, consult a live registry or claim to verify retained descriptor artifacts.

Projection path: supplied protobuf + evidence -> explicit authorization callback
-> validation and derived model -> Jena WRITE transaction -> revision guard,
graph replacement and commit. Read with the caller-owned Dataset's READ
transaction. Failure aborts the graph and guard together; nothing writes back to
the repository.

Acceptance: actual Jena transaction tests for replacement, rollback after writes,
replay, stale refusal, deletion, account/address separation, exact large revision,
static mapping, occurrence identity, selectors, ignored reader-relative flags,
required evidence and authorization refusal. Focused converter/projector tests,
zero-regex/test-naming and BOM/catalog checks, repository runtime dependency check.

## Integration contract and limits

### Retained concept snapshots (#776)

`replaceConcepts(source, manifest, validation, parts, reader)` projects bound
`ConceptRef` occurrences from the exact revision's complete CORE and PARSED
fragments. The same mandatory authorization gate sees the manifest, full
`RevisionValidation`, and every `PartData` frame before artifact lookup or graph
mutation. The gate must establish their association with the authorized source,
including the retained opaque writer-grant checks performed by repository reads.
Neither a matching digest nor a caller-supplied validation record grants access.

The method requires a live (non-tombstone) manifest, an accepted
validation status (`VALIDATION_STATUS_TYPED_VALID` or
`VALIDATION_STATUS_OPAQUE_ACCEPTED`), and every PRESENT CORE/PARSED part named by
the manifest, in any input order, as one complete frame (offset zero,
`last=true`). Validation bindings or occurrences targeting a non-present CORE or
PARSED part are refused rather than silently dropped. `DocumentRetainedConcepts`
validates non-blank document identity, unknown fields, validation status, and stored
byte length and SHA-256, then delegates retained descriptor/metadata/source loading
and exact typed/opaque occurrence verification to the shared
`DocumentRetainedDefinitions.Verdict` path shared with accession reads and
catalog rebuilds. The ordered manifest must reproduce the admitted candidate
digest under the recognized validator profile. Replay checks confinement,
canonical links and tags, retained schemas and exact occurrence identities.
It trusts the original schema-rule verdict because a single fragment lacks
its siblings and the original evaluation instant (#1093, #1094). Standalone
reads without the complete manifest still evaluate rules. Authorization gates
inspect `Evidence.binding()` for CORE or PARSED. `core()` requires CORE. Missing,
corrupt, or inconsistent artifacts and payloads fail with `DataLoss` even when
fragment digests match; store outages, budget exhaustion, reservation failures,
and interruption/cancellation signals propagate without being masked by lease
cleanup. Opaque bytes remain undecoded.

`DocumentCandidateAdmission.Accepted.partConcepts()` exposes the already-validated
tags with their physical part and key, while `concepts()` remains the existing
CORE-only catalog output. This does not change catalog filters or save admission.
The graph records each tag's source revision, part, retained binding, field path,
ordinal, scheme ID and concept ID. Repeated equal values remain distinct
occurrences. Account-scoped derived concept resources join those occurrences via
`dcterms:subject`; these are identifiers derived from the stored IDs, not guessed
external SKOS IRIs. The graph records the verified candidate digest of the ordered
part selectors, states, lengths and hashes. It also records validation status,
part bindings, resolved occurrences and each opaque occurrence's locator,
type URL, digest and length. The authorization gate still receives the full
manifest and validation record. Part owners, writer grants, producing-step
provenance, rule results and read selection flags stay out of RDF and replay
identity. Graph/guard replacement, replay, stale refusal and rollback reuse the
existing transaction path.

This is an optional trusted snapshot library, not a new document RPC. It replaces
the document's concepts view; the links and scheme views of the same revision
stay beside it (see Views below). The caller supplies
read/admission reservations and limits. Complete fragment buffers and the Jena
candidate model remain in memory; this is not a large-document streaming claim.
The artifact reader returns buffered bytes and must enforce its own read limits
before allocation; this reader's reservations cover their subsequent lifetime.
Provider capability contracts live in `sink/graph-spi`, and live Outbox/Kafka
consumption, revision-zero purge fencing, and high-water-mark backfill live in
`sink/graph-worker`.

The tests use genuine admission-generated retained artifacts and actual Jena
transactions, covering both parts, repeated equal tags, opaque/typed separation,
missing/corrupt/unavailable artifacts, exact byte/occurrence refusal, complete
parts, authorization, cancellation, replay and stale snapshots. They do not
qualify a live repository event worker or provider durability.

### Shared snapshot contract

`SnapshotProjector` takes a dedicated caller-owned abortable Jena Dataset, an
explicit mapping version, a static relation -> absolute predicate URI table and
an `Authorization` gate. The gate is mandatory on **every** call, including replay
and deletion. It must verify access and the source/snapshot/evidence association
using its trusted exact-revision read context. The gate receives the selected
scheme occurrence as a separate argument (null for links and deletion), so it can
verify that precise payload association even when CORE holds several schemes. Throw to refuse; unavailable reads
must throw with their cause. An empty gate is suitable only for synthetic tests.
The API is not safe to expose directly to untrusted callers.

`replaceLinks(SourceRevision, ListLinksResponse, Evidence)` requires the response
revision to equal the source revision and a genuine retained CORE binding. Supply
resolved Any occurrences from the same revision when present. It does not infer
which Any contains a link from a text path. Link occurrences retain the repository
`field_path` and ordinal separately. Unknown static relations fail; there is no
URI guessing, inverse-edge generation or selector evaluation. Dynamic selectors
remain base64 literals of the existing binary `DynamicLinkSelector` protobuf.
Reader-relative availability/tombstone flags are intentionally excluded from the
view and replay identity; their changes do not change the stored source revision.

`replaceScheme` additionally requires the scheme's retained resolved occurrence
and a configured `SkosConverter`. The gate must verify that the typed scheme came
from this occurrence under the retained schema, including original payload digest
and length. The projector cannot verify original wire bytes from a generated
message: it does not pretend deterministic reserialization is original wire
identity. It reuses strict SKOS export and records a separate deterministic typed
snapshot fingerprint. This does not add a generic Any or tag reader. Original
protobuf remains authoritative; RDF has the converter's documented profile limits.

`delete(DocumentManifest)` requires an authorized positive-revision tombstone
(and passes null evidence to the gate). It removes all three view graphs for that source document. Incoming links remain references; no target state is asserted. The
control graph keeps its last revision, deletion flag and mapping version, so a
stale snapshot cannot resurrect it. This method does **not** accept revision-zero
purge events. Purge-event fencing belongs to a later live-feed implementation.

Document/graph URIs hash deterministic full `NodeAddress` protobuf (all four
components, including account). The graph URI is stable for replacement; subjects
and occurrence URIs include the exact revision. The graph records the full source
protobuf, exact int64 revision, mapping version, static relation table and retained
evidence as protobuf literals. An unpinned static target names the logical document;
a pinned target names its exact revision. Named graphs separate provenance, not ACLs.

One transaction checks the guard, replaces the view's graph and updates the guard.
Same-revision equivalent projection of a view is a replay; different content,
evidence or mapping is a conflict. Older revisions fail; later snapshots may jump
revisions.

### Views (#1106)

A document's derived graph is three named graphs, one per view:
`graphIri(address, View.LINKS)`, `graphIri(address, View.SCHEME)` and
`graphIri(address, View.CONCEPTS)`, each `documentIri + ":graph:" + kind`. The
single-argument graph IRI identifies the document revision guard, `graphIri(address)` in the control graph, which
records the revision, the deletion flag, the mapping version and which views are
present. The rules:

- All views of one revision must have the same mapping version and complete static
  relation-to-predicate table. The projector compares relation and predicate IRIs
  when adding a sibling view. Entry order has no effect. Replaying an existing
  view requires its entire graph to be isomorphic. Each view reads back from its
  own named graph.
- A view at a newer revision first removes every view of the older revision, so a
  document graph never mixes revisions; the other views of the new revision arrive
  with their own calls. Readers joining views must expect a view to be absent until
  its snapshot for that revision has been projected.
- A view at an older revision is stale. A view at a tombstoned revision, a tombstone
  at a live revision, and any other mapping version are conflicts.
- `delete` removes every view and keeps the guard, so a stale snapshot of any view
  cannot resurrect the document.

For a single-graph installation, rebuild authorized snapshots into a fresh
dedicated dataset. Update payload queries to use the view-qualified IRIs.
Switch readers after the new dataset is complete, including tombstones.
An existing single payload graph or a live guard without view markers blocks
replacement and deletion for that document. Keep the original dataset intact
during the rebuild.

Operators must rebuild into a fresh dedicated dataset for a mapping change;
there is no in-place migration API, and same-revision changes are refused. Do not modify projector graphs/control state externally.
The projector refuses an already active transaction rather than joining it.

This library buffers one snapshot and its derived RDF in memory. No document-size
ceiling, bounded-memory ingestion, durable disk store, crash recovery or native
image qualification is claimed. Jena is optional and is not wired into repo-service.
The tests use real in-memory Jena transactions; a commit failure is injected only
after graph and guard mutations, leaving actual abort/rollback to Jena.

### Jena TDB2, PB_RDF gRPC transport, and dataset-restricted SPARQL

Alongside `SnapshotProjector`, `sink/graph` implements `GraphProvider` from `sink/graph-spi`:

- `JenaGraphProvider`: wraps an abortable transactional Jena `Dataset`, supporting both
  `DatasetFactory.createTxnMem()` and persistent disk-backed TDB2 (`openTdb2(Path, GraphProviderCapabilities)`).
  Explicitly created empty named graphs are recorded in an internal ledger graph so TDB2
  distinguishes empty named graphs from absent named graphs across disk restarts.
- `JenaGrpcDatasetService` and `GrpcGraphProvider`: wire-compatible server and client over
  `org.apache.jena.grpc.v1.RdfDatasetService` and `PB_RDF` messages (`StreamRdf`, `WriteRdf`,
  `ExecuteQuery`, `ExecuteUpdate`, `Transaction`).
  `QUERY_RESULT_FORM_JSON` is rejected; `SELECT` streams `RDF_VarTuple` and `RDF_DataTuple`
  batches, including the variable header on zero-row results. Remote `repository-publication`
  runs guard checks, view replacements, revision-zero purge fences, and feed checkpoints
  inside one `Transaction` stream.
- Caller scope on the gRPC service: `ExecuteQuery` and `StreamRdf` see only the graphs the
  `SparqlVisibilityResolver` permits for the call. `StreamRdf` needs a named target graph or a
  quad pattern with a bound, permitted graph; a whole-dataset read, the default graph and the
  control graph are refused with `PERMISSION_DENIED`, before and after a revocation.
  `WriteRdf`, `ExecuteUpdate`, `Transaction`, `ApplyPatch`, `SubscribePatches` and any call
  inside a remote transaction are reserved for the trusted projector that
  `GraphControlPlaneAuthorizer` recognizes, usually from a principal an authenticating
  interceptor put in the gRPC `Context`. The constructors without an authorizer refuse every
  such call.
- A remote transaction holds the dataset's single writer, so it has an idle lease (30 seconds
  by default, set per service). A transaction with no call running for longer than the lease
  is aborted and its stream ends with `ABORTED`. A failed commit is aborted and ended on the
  transaction thread, and a failed abort is reported as an error, never acknowledged.
- Patch feed: the provider does not declare `GRAPH_CAPABILITY_PATCH_FEED`, refuses a
  capability declaration that includes it, and answers `SubscribePatches` and `ApplyPatch`
  with `UNIMPLEMENTED`. The earlier feed published uncommitted rows, missed deletes and could
  interleave writers; #1308 tracks a commit-ordered replacement.
- Operation identity: each publication, tombstone and purge records what its operation id
  wrote in the control graph, in the same transaction. Reusing an id for a different write
  fails with `FAILED_PRECONDITION`; a replay under another id reports the id that wrote it.
- `SparqlDatasetAuthorizer`: parses queries with Apache Jena's `QueryFactory` and `Algebra`
  compiler (zero regex), overrides query `FROM` and `FROM NAMED` with protocol dataset
  restrictions, rejects unauthorized named graphs and unapproved `SERVICE` federation with
  `PERMISSION_DENIED` before execution wherever a query carries a pattern (including sort
  conditions and aggregate arguments), refuses `SERVICE` in an update without the federation
  capability, never exposes the union of all named graphs as the
  default graph to a scoped caller, and applies ACL revocations on the next request.
  `GrpcGraphProvider` checks the graphs, the `SERVICE` clauses and the form of a query before it
  sends it, and finds the same IRIs in the text as the server. The rules below for functions and
  paths are those of the server. A server that is not ours has its own.
- `LOAD` in an update fetches a URL, or reads a file the server can read, into the dataset. It
  is refused with `PERMISSION_DENIED`, also with `SILENT`, unless the provider declares
  `GRAPH_CAPABILITY_SPARQL_LOAD`. The default capabilities do not declare it, and
  `GRAPH_CAPABILITY_SPARQL_FEDERATION` does not include it. Add it only where every caller that
  may send updates may also read what the server can reach. A file needs its full path. A name that
  would start in the working directory of the server, such as `FILE:x.ttl`, fails with
  `INVALID_ARGUMENT`.
- Relative IRIs: where Jena would take the working directory of the server, a query or update
  takes the made-up directory `file:///relative-iri.invalid/`. That is the case without a base, and
  with a `file:` base that has no absolute path, such as `file:data/`. Everything else resolves as
  usual, for example `file:/data/` to `file:///data/`. Jena keeps its default base for the whole
  process, so creating a `JenaGraphProvider` changes it for any other use of Jena in that process
  too. A process that uses only `GrpcGraphProvider` keeps it. If the program that runs the provider
  gave Jena a default base that is not a `file:` address, queries and updates take that one. The
  client cannot know it, so use full names for the graphs of such a server.
- Optimizer: `SparqlOptimizer` is Jena's own one, except for two things. A query with 30 `EXISTS`
  inside each other would keep a thread busy for minutes. And for some filters and groups, Jena gives
  rows twice, too few of them or some that do not exist, for example for `?s = <a> || ?o = <b>`. If the
  program that runs the provider has set an optimizer, with `Optimize.setFactory` or as
  `ARQConstants.sysOptimizerFactory` in the settings of Jena, queries and updates use that one, with
  the rows that it gives. Such a program has to protect itself. With an optimizer that is built on
  Jena's `OptimizerStd`, a query of a few hundred characters takes minutes again.
- Rows that are still wrong with Jena: `OPTIONAL { ... FILTER (?x = ?y) }`, if `?y` comes from another
  `OPTIONAL` and has no value, and a `SELECT DISTINCT` in a group, which joins equal rows in front of
  it only once. An `UNFOLD` fails on a TDB2 store if it has an `EXISTS`. `?x <p>* ?y FILTER (?y = <a>)`
  gives `<a>` as a row also if no triple has it. On a TDB2 store, a `GRAPH ?g { }` with nothing in it
  loses the rows of the patterns next to it.
- Slow filters: `FILTER (?s = <a>)` looks the value up, but it has to test each row if a value in
  the pattern could give other rows. That is so if `?s`
  - comes out of a group with a `LIMIT`,
  - is named by a `FILTER` or `BIND` of an inner group that gives it no value itself,
  - can have no value in one part of the query, as after `VALUES ?s { UNDEF <a> }`, or
  - is first named in one of several `OPTIONAL` at the start, and one of them has a group or an
    `EXISTS` in it, or the filter names two variables, as in `?s = <a> || ?n = 'x'`. If you write
    `VALUES ?s { <a> }` or `BIND (<a> AS ?s)` in front of the first `OPTIONAL` instead of the filter,
    the value is looked up.
- Cancellation: a query or update ends soon after its caller has gone or its deadline has passed, and
  gives back its thread and its transaction. Four things run to their end first: the plan that Jena
  makes for a query, a single `DROP`, one match of a regular expression, and the wait for the server
  behind a `SERVICE` or `LOAD`. A plan is ready within a few milliseconds as a rule, but it can take
  seconds for a query of more than 10,000 characters with many lists and `EXISTS`.
  An update or a write that waits for another writer leaves the line, and changes nothing. That does
  not hold for a writer that a program begins on `JenaGraphProvider.dataset()` itself: the next one
  waits for its end. `inWriteTransaction` is the way that takes part in the line.
  An update that ends early in a transaction of its caller may already have changed something there,
  as after any other failure, so abort that transaction. An update over gRPC without a transaction
  changes everything or nothing. If its caller goes while the answer is on its way, the caller gets
  `CANCELLED` or `DEADLINE_EXCEEDED` though the update is done. In a transaction the commit tells.
  If the program that runs the provider has set an executor with `QC.setFactory` in the settings of
  Jena, queries and updates use that one, and a long path or list runs to its end, too. A time limit
  from these settings ends with `CANCELLED`. An `UpdateEngineFactory` of that program is not used.
- Functions: `SparqlFunctions` lists the functions a query or update may call by IRI. They are all
  the casts, `fn:`, `math:`, `sparql:` and `cdt:` functions, aggregates and property functions of
  Jena, and those of its `afn:` and Leviathan libraries that only compute. Left out are
  `afn:print` and `afn:execTime` (write to the output of the server), `afn:wait` (holds a
  thread), `afn:nowtz` and `afn:system-timezone` (read its time zone), script functions, and
  `java:` IRIs, which would load any class on the class path. Naming one of them, or a function
  that the host process added to Jena, fails with `PERMISSION_DENIED` before anything runs. A
  function name that the query computes, as in `CALL(?f, 1)`, finds the listed functions only, or
  the text is refused where that cannot be ensured (see the next point).
- Jena evaluates two places with its own functions instead of the listed ones. They have stricter
  rules, and a text that breaks them fails with `PERMISSION_DENIED`. The `ORDER BY` of a `FOLD` may not compute the
  name of a function, may not call `sparql:now` or `afn:sprintf`, and may not have an `EXISTS`.
  A path below `DISTINCT(...)` or `MULTI(...)` may not have a `java:` predicate or a property
  function that is not listed. Elsewhere such a predicate is data.
- Time zone: `NOW()`, `afn:now()` and `sparql:now()` give the start of the query in UTC, whatever
  the time zone of the server is. Below `fn:apply`, use `sparql:now`: Jena cannot call `afn:now`
  there, and the query fails. `afn:sprintf` takes a date or time as its text, so `%s` works and
  `%tY` is an evaluation error; use `YEAR()` and the like. One trace of the server's zone is left:
  Jena subtracts two dates without a zone by the daylight saving rules of the server. Give such
  dates a zone.
- Language: `UCASE` and `LCASE` follow the default language of the server's Java, which matters for
  Turkish, Azeri and Lithuanian. A cast from one date type to another, such as `xsd:date(?dateTime)`
  or `xsd:gYear(?date)`, writes the digits of that language, for example Arabic digits with
  `ar-EG`. Run the server with a language that uses the digits 0 to 9.
- Log: Jena writes a warning for some errors of a query, such as a bad IRI, an unknown function or a
  value that an `ORDER BY` cannot convert. The warning repeats the value from the query, line breaks
  included. Use a log format that escapes line breaks, or set the loggers `SPARQL` and
  `org.apache.jena` to `ERROR`, where callers are not trusted.

`:protomolt-repo-service` remains completely independent of Jena.

## Verification

Run the SPI, projector, TDB2/Netty conformance, and live Kafka worker checks and inspect
repository runtime boundaries:

```bash
flock /work/.gradle-krick.lock ./gradlew :protomolt-graph-spi:check :protomolt-graph:check :protomolt-graph-worker:check --rerun-tasks --max-workers=2
flock /work/.gradle-krick.lock ./gradlew checkZeroRegex checkTestNaming :bom:checkBomCompleteness :bom:checkConsumerCatalog --max-workers=2
flock /work/.gradle-krick.lock ./gradlew :protomolt-repo-service:dependencies --configuration runtimeClasspath --max-workers=2
```
