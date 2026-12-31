# The registry

`protomolt-registry`, `protomolt-schema-registry-git`, and `protomolt-registry-service`
form a protobuf schema
registry whose storage is a Git repository: every registration is a commit,
history is `git log`, review and replication are whatever your Git hosting
already does. The server fronts that storage with the Confluent subjects
protocol, so existing serializers and clients: including ProtoMolt's own
[loader and publisher](publishing.md): work against it unchanged.

## The store

`SchemaRegistryStore` (`protomolt-registry`, `ai.protomolt.proto.registry`) is the
storage SPI: subjects, ascending versions,
global IDs, content-identity lookup, and per-subject compatibility
configuration falling back to a global default (`BACKWARD`). Two
implementations ship: `GitSchemaRegistryStore` in `protomolt-schema-registry-git`
(`ai.protomolt.proto.schema.registry.git`) and an in-memory store in
`protomolt-registry` for tests and embedding.

The same store owns compiled descriptor sets by lowercase SHA-256 fingerprint.
The Git implementation writes them under `descriptors/sha256/`. Writes verify
the hash, enforce a 16 MiB bound, parse the bytes as a non-empty
`FileDescriptorSet`, and are idempotent. Service profiles pin this fingerprint,
so reflection and registration send the descriptor once while later inspection
and invocation resolve it inside ProtoMolt.

```java
var store = GitSchemaRegistryStore.builder()
    .repositoryDir(Path.of("/var/lib/protomolt/registry"))
    .writeGate(new CompatibilityWriteGate())
    .build();
```

The Git layout is deliberately plain: `subjects/<subject>/vN.proto` with a
small metadata file per version. The repository is legible without any
tooling: `git log` and `git show` read the registry history directly.

The committed tree is the only authority. Writes insert blobs, trees and one
commit per logical change with JGit object APIs and advance `HEAD` by a
compare-and-swap ref update, so the working tree is never written or read:
stale, edited or absent working-tree files change nothing, and a non-bare
repository's working tree simply does not reflect registry state (a manual
`git reset --hard` restores it for inspection without affecting the store).
Reads come from an in-memory index rebuilt from `HEAD` on demand;
`refresh()` drops the index for commits made out of band, e.g. by a
`git pull`. Existing bare repositories are opened as-is and behave like
non-bare registries. `bareInit(true)` initializes a new repository bare;
non-bare remains the default.

Writes take a JVM lock plus a file lock on `registry.lock` (safe across
processes sharing a repository). The compare-and-swap refuses a write whose
`HEAD` moved after the write read it, so an external commit is never
overwritten. Failures before the ref update leave `HEAD` untouched
(unreachable objects are left for normal Git GC). A failure after the ref
update is ambiguous: re-read `HEAD` (`refresh()`) before retrying rather
than forcing or resetting.

Registration is gated three ways, in order: every schema reference must
already exist in the store; the schema must compile (with its transitive
references, through the shared [compiler](../core/descriptor-sources.md)); and the
write gate must pass.

## Documentation scores

Each newly registered version records a score out of 100 in its version metadata.
Read the breakdown with `StoredSchema.documentationScore()`. A version without
a recorded score returns an empty optional. A malformed score fails the read.

With `schema-read`, call the `documentation-score` action on the registry.
For example, on a demo registry send `POST /protomolt/actions/documentation-score`
with `Content-Type: application/json` and this body.

```json
{"subject":"demo/shop/v1/shop.proto","version":1}
```

The response echoes the exact subject and version. Its `score` contains the total,
component points and registration evidence. Proto3 JSON can omit zero and false
fields. An empty score object means a measured zero. An absent score means the
version has no snapshot. Unknown versions return HTTP 404. The console's Subjects
table shows the latest version's points. Select a version in the Schema tab to
inspect its counts and metadata.

| Component | Points | Rule |
| --- | --- | --- |
| Descriptions | 0–60 | Multiply the share of documented declarations by 60 and round down. An empty entry file earns zero. |
| File metadata | 0–30 | Award 10 each for nonblank `owner`, `license` and `version_notes` in the `ai.protomolt.proto.meta.v1.file` option. |
| Reuse | 0 or 10 | Award 10 if any other subject’s latest version directly references this subject. |

A declaration is a message, field or enum value in the entry file, including
nested declarations. Its corresponding `meta.v1` option must have a nonblank
`description`. A map counts as one field. Imported types and synthetic map
entries contribute nothing. Text uses the compiled entry file and binary
registrations use the linked entry descriptor.

Reuse counts distinct subjects with explicit registry references to any
version of this subject. Import names alone do not identify a registry
subject. Selective federation and scope promotion measure reuse at the
destination, including versions already staged there. The score is a snapshot.
Adding a dependent later leaves existing scores unchanged, as does replaying
an identical registration. Scores do not enter schema hashes or descriptor bytes.

## Compatibility gating

`CompatibilityWriteGate` connects [`protomolt-compat`](compatibility.md)
into the write path. The subject's effective mode decides the check:
non-transitive modes compare against the latest version, `*_TRANSITIVE`
modes against the whole history: which catches what latest-only checking
cannot, such as re-using a removed field number with a different type two
versions later. When either side is a binary version, both sides are reduced
to their entry file's import closure first. Violations reject the registration
with the rule, path, and reason, surfaced to HTTP clients as the standard 409.
Wire rules are the default; construct the gate with a configured
`CompatibilityChecker` to enforce JSON or source rules as well.
`reserved` statements count in text schemas as they do in binary sets: a new
field that takes a number the previous version reserved is refused, and with the
JSON rules so is one that takes a reserved name.

## The server

`SchemaRegistryServer` serves the store over HTTP (JDK `HttpServer`,
virtual threads) speaking the Confluent subjects protocol: subject and
version listing, version envelopes with references, registration,
content lookup, `/schemas/ids/{id}`, and global and per-subject config,
including the protocol's quirks (`compatibility` in PUT bodies,
`compatibilityLevel` in GET responses), verified against Confluent's error
codes. Native routes go beyond the Confluent protocol, all under the
configured native path prefix (`/protomolt` by default):

- `GET /protomolt/subjects/{subject}/descriptor-set[?version={n|latest}]`: the
  subject's pinned or latest version and its transitive references as a binary
  `FileDescriptorSet` (`application/x-protobuf`). When a version was registered
  as a binary descriptor set, the exact registered bytes are served verbatim;
  text-registered versions compile on read. This is the gRPC path: build-time
  consumers, runtime loaders, and reflection all speak descriptor sets, in any
  language.
- `POST /protomolt/subjects/{subject}/versions/descriptor-set[?file={entry}&operation_id={id}]`:
  registers a binary `google.protobuf.FileDescriptorSet` for `subject`, gated by
  `schema-write` and caller scope budgets. The request `Content-Type` may be
  `application/x-protobuf`, `application/protobuf`,
  `application/vnd.google.protobuf`, or `application/octet-stream` (a missing
  `Content-Type` is also accepted). The store
  validates wire framing, transitive import closure, `FileDescriptor` linkage,
  and compatibility against prior versions of the subject, commits the exact
  `FileDescriptorSet` bytes under `descriptors/sha256/<sha256>.pb`, and records
  optional operation identity (`X-Operation-Id`, `Idempotency-Key`, or
  `operation_id`) in the Git tree: replaying the same `operationId` with
  identical subject, entry file, and bytes returns the recorded registration
  (`replayed: true`), whereas reusing an `operationId` for a different subject
  or altered payload fails with HTTP 409. An entry file left out is resolved
  before it is compared, so it only replays a registration of the file it
  resolves to.

  The entry file and the operation id may come as a header (`X-Entry-File`,
  `X-Operation-Id`) or as a query parameter. A request header carries ASCII
  only; send any other name in the URL-encoded query parameter. In a response,
  both headers are percent-encoded UTF-8. An operation id is a file name in the
  Git tree; one whose encoded form is over 200 bytes is stored under its SHA-256
  as `operations/sha256/<hex>.json`, so the repository can still be cloned.

  What the binary path accepts and how it reads the set:
  - The schema is the entry file's transitive import closure, `import option`
    included. Every file in the set is validated and linked and the exact bytes
    are kept, but a file the entry never imports is not rendered, compared for
    compatibility, or federated. Without `file`, the entry is the file named
    like the subject, the only file, or the one non-well-known file nothing
    imports. protoc writes the files of an `import option` only for the files
    named on its command line, so a set in which an imported file lacks one is
    refused: name that file on the command line too.
  - A set whose text protoc would not compile is refused, and the answer names
    the element. protobuf-java links more than protoc accepts: enum aliases
    without `allow_alias`, a proto3 enum that does not start at zero, clashing
    JSON names, unknown syntaxes and editions, features outside their edition,
    and more. The rules are those of protoc 37. What protoc checks only in files
    it compiles, such as the field numbers 19000 to 19999, is checked in the
    entry file only.
  - `features.enforce_naming_style`, `features.default_symbol_visibility` and
    `features.enforce_proto_limits` exist only in source: protoc checks them and
    drops them from the sets it writes. When a file could not compile without
    such an opt-out, the derived text states it again.
  - A set may carry at most 4096 files and an import chain at most 256 files
    deep; cyclic imports are refused and named.
  - Proto2 `group` fields, and editions fields with
    `features.message_encoding = DELIMITED`, are refused for every binary
    registration: the `.proto` text the registry derives cannot express them,
    so accepting them would lose fields when the version is served as text or
    federated to a text-only registry. A default value in a proto3 file is
    refused for the same reason.
  - Options on an extension range (`extensions 4 to 9 [verification = ...];`)
    are refused, in binary sets and in text registrations: the text compiler
    cannot carry them. A set may still include a
    `google/protobuf/descriptor.proto` whose own ranges have them.
  - A file name must be a relative path without control characters.
  - Unknown fields are refused everywhere except inside `*Options` messages,
    where custom options live.
  - The derived `.proto` text writes every type and custom option name fully
    qualified with a leading dot, keeps custom options (including
    message-typed ones such as `buf.validate.field`) whether or not the set
    carries its own `google/protobuf/descriptor.proto`, and refuses the
    registration if an option does not decode, if no extension in the set
    defines it, or if it holds an enum value the enum does not name.
  - A text schema can reference a binary subject version only when that
    version's closure is the entry file alone: the reference contributes the
    entry's derived text, not the binary's own imports, so a multi-file binary
    referenced from text fails to compile.

  A text schema keeps what its source says: `reserved` numbers and names,
  `json_name`, defaults and escaped bytes are in the compiled descriptor set.
  A default, a `json_name` or a string option whose bytes are not valid UTF-8 is
  refused, and so is a string literal that `protoc` refuses.
- `GET /protomolt/subjects/{subject}/parquet-schema?message={fqn}[&version={n}]`:
  the Parquet schema of one message of the subject as canonical schema
  text (`text/plain`). The schema is a pure function of the descriptor, so
  it is derived on read and never stored; `message` (a fully qualified
  message name) is required because a subject's descriptor set can hold
  many messages, and `version` pins the schema version, defaulting to
  latest.
- `GET /protomolt/workflows` and `GET/PUT /protomolt/workflows/{name}`: named
  workflow definitions, versioned by Git commits, with `check-workflow` as the
  write gate when the action catalog is mounted.
- `GET /protomolt/actions` and `POST /protomolt/actions/{name}`: the
  [action catalog](../surface/actions.md) mounted on the registry: the list route
  returns each action with its input schema, the execute route runs one
  from a JSON body. Both routes exist only when a catalog is passed to the
  server; without one they 404 like any unknown path.
- `GET /protomolt/scopes`, `GET|POST|DELETE /protomolt/scopes/{scope}`,
  `POST /protomolt/scopes/{scope}/promote`, and the scoped subject, descriptor-set,
  and compatibility routes under `/protomolt/scopes/{scope}/...`: isolated
  branch-per-scope registry workflows backed by `refs/heads/scopes/<scope>` with
  atomic compare-and-swap promotion into `HEAD` (`main`).
- `POST /protomolt/maven/publish`: builds and optionally publishes bit-for-bit
  reproducible versioned Maven descriptor artifacts (`<groupId>:<artifactId>:<version>`)
  to an HTTP(S) Maven repository under `OutboundChannelPolicy`.

`GET /health` sits outside the prefix and is the only route an API token
does not guard.

```java
var server = new SchemaRegistryServer(config, store);
server.start();
```

## The acceptance test is the dogfood

The server's round-trip suite is `ConfluentSchemaPublisher` publishing a
reference-linked source set into the registry and
`ConfluentSchemaRegistryLoader` resolving the types back out: creation,
idempotent re-publish, and update discrimination all verified through the
same client code that talks to Confluent and Apicurio. If those pass
against us, we speak the protocol.

## Federation

A registry federates by treating another mesh's registry repository as an
ordinary git remote of its own. `RegistryFederation` (in `protomolt-schema-registry-git`,
over the Git store)
manages the remotes and runs sync; the composed Git registry role in
`protomolt-schema-registry-git-service` exposes it as
two [actions](../surface/actions.md): `registry-remotes` (list/add/remove;
remotes are node-local git config, never a commit) and `registry-sync`.

Sync is strictly pull: fetch the remote, read its `subjects/` and
`descriptors/sha256/` straight out of the fetched git objects (nothing is
merged into the working tree), and import through the normal registration
pipeline. That gives every imported version a local global ID, a compile
check, and a compatibility gate: the sync path is always gated by a
`CompatibilityWriteGate` under the target subject's effective local mode,
even when the store's own write gate is absent. A version that fails the
gate is reported with its violations and stops that subject's import;
other subjects continue.

Subjects carry their origin in the name: remote subject `s` imports as
`<remote>:<s>`, so a subject federated through two meshes reads as a
provenance chain (`b:a:s`). References between remote subjects are
rewritten to the namespaced names; the schema text (whose import paths are
reference *names*) is untouched. Reference versions are rewritten as well: two
remote binary versions that differ only in comments derive one text and land
on one local version. Descriptor artifacts are content-addressed and import
verbatim when missing. A version the remote records as binary but whose
descriptor it does not carry is an error in the report, and its subject is
skipped. Sync is idempotent, and a remote whose history diverged from what was
already imported is refused at the divergence point: local registry history is
append-only, federation included. The remote's global IDs, compatibility
modes, and workflows never sync: those are local concerns on both sides.

When a deployment mirrors only an explicit subset of subjects, two selective
paths avoid touching unselected subjects:

- **Git-to-Git selected subjects.** `RegistryFederation.pullSelected(remote,
  subjects)` and `pushSelected(remote, subjects)` fetch
  or push only the selected subjects and their transitive reference closure
  between Git-backed registries, preserving exact binary `FileDescriptorSet`
  bytes and SHA-256 descriptor artifacts while leaving unselected subjects in
  the destination Git tree untouched. A push records its operation ids in the
  remote, which then replays or refuses them like its own. It writes to the
  branch the remote's `HEAD` names, whatever it is called, because a registry
  opened there reads `HEAD`. An empty remote does not say which branch it waits
  for, so the push tries `main`, `master` and the local branch name in turn.
  A hosting service can take a moment to point `HEAD` at a new branch, so each
  name gets two seconds. When `HEAD` names one of them, the push removes the
  others and is done. When it names none, or when a remote has branches but its
  `HEAD` names none of them, the push fails and leaves the remote as it was. The
  first push to an empty remote whose `HEAD` is `master` therefore takes two
  seconds longer than one to `main`. A remote that forbids deletes keeps the
  branches that were tried: the push then fails, names them, and says whether
  the subjects arrived. Remove those branches on the remote, or avoid the search
  by creating the branch `HEAD` names before the first push. When someone else
  creates or moves the branch first, the push fails as a conflict and can be
  repeated. A sync and a selective pull read the branch `HEAD` names too.
- **Cross-registry selective federation.** `SelectiveRegistryFederation.mirror(
  source, target, options)` (in `protomolt-registry`) synchronizes an explicit
  subject set or predicate, together with transitive schema references of
  selected subjects, in either direction across `StoreFederationPeer`
  (`GitSchemaRegistryStore` or `InMemorySchemaRegistryStore`),
  `ConfluentFederationPeer` (`protomolt-schema-confluent`), and
  `ApicurioFederationPeer` (`protomolt-schema-apicurio`). All network peers
  route through `OutboundChannelPolicy` and sanitize credentials in target
  identifiers and diagnostics. Re-running synchronization for already-mirrored
  versions is an idempotent no-op. Versions are matched by content, not by
  number, because a destination stores equal text once: two binary versions that
  differ only in comments land on one text version. A file split out of a binary
  set takes the version that already holds its text and the same imports, then
  one whose compiled schema is equal, or is appended after the subject's own
  history. Imported files are compared in full, so a change in an option, a
  default, a `reserved` statement or a `json_name` of an imported file is a new
  version of every subject that imports it. A destination version that nothing in
  the selection accounts for counts as a diverged history, so mirror all subjects
  that share an imported file in one selection. Binary `FileDescriptorSet`
  payloads transfer byte-for-byte between binary-capable peers and, when
  targeting text-only registries, decompose into topologically ordered `.proto`
  files of the entry file's import closure with explicit references; and
  incompatible or diverged target subjects produce per-subject conflict reports
  without blocking other selected subjects. The decomposition is not lossless: bundled well-known
  files (`google/protobuf/*.proto`) are replaced by the target's own copies,
  and features the text form cannot carry (comments aside) are refused at
  registration rather than dropped. A binary version that no longer passes
  validation, a reference into another Apicurio group, or an unreadable
  descriptor-set or compatibility answer from a peer fails that subject or the
  run instead of being read as absent. So does a version recorded as binary
  whose bytes are missing: its derived text never stands in for it. When a
  write or its compatibility check fails at the peer, that subject is reported
  with the cause and the others go on. Only a subject that waits for a version
  that was not written stops there too, so that nothing takes the place of its
  own versions. The next run goes on with both once the cause is gone; as long
  as a version is in conflict, every subject that waits for it stays behind. An
  Apicurio subject or version listing holds every
  entry that is there during the whole read, also while others write to the
  registry. When it does not fit its own count, or too many entries disappear
  between two pages, the peer reads it again, up to five times in all, and
  then fails. An answer that is a redirect to something else, that has another
  successful status than 200, or that gives no text or no readable references
  fails as well. Apicurio does not give the text of a
  disabled version, so a subject with one cannot be read until the version is
  enabled; the error names it. The compatibility rule of an Apicurio subject is
  the one of its artifact, then of its group, then the global one. A write that
  loses a race on the peer (HTTP 409 with `error_code` 40902) is reported as a
  race, not as an incompatible schema. A `nativePathPrefix` the peer does not
  serve fails the read: taking its 404 for "no binary" would register printed
  text in place of every binary version. A `subjectMapper` that maps two source
  subjects to one destination subject is refused before any write, and binary
  operation ids longer than 256 characters are written as
  `<prefix>:sha256:<hex>`.

## Branch-per-scope workflows

`GitSchemaRegistryStore` implements `ScopedSchemaRegistryStore` (`protomolt-registry`),
mapping each validated single-segment scope name to an isolated Git reference at
`refs/heads/scopes/<scope>`. Scoped reads and writes run through
`store.forScope(scope)` using the same bare-compatible committed-tree object
plumbing and `RefUpdate` compare-and-swap updates as `HEAD`, without touching
`HEAD`, `.git/index`, the working tree, or sibling scope branches. Draft schemas
and per-scope compatibility overrides on `team-a` stay isolated from `main` and
`team-b`. Scope names are lowercase (ASCII letters, digits, `.`, `_`, `-`), so two
scopes cannot alias each other as loose refs on a case-insensitive filesystem.
The server reads and writes an existing scope through
`store.forExistingScope(scope)`: once a scope is deleted, a write that was already
in flight through it fails with `ConcurrentRegistrationConflictException` instead
of forking the scope again from `HEAD`. Checking that a scope exists reads only its
ref, not the registry index.

`promoteScope(ScopePromotionRequest)` promotes either an explicit subject subset
(with automatic transitive reference expansion) or all changed subjects from
`refs/heads/scopes/<scope>` onto `HEAD` in a single atomic compare-and-swap
commit. Every candidate version is checked against `HEAD`'s current history and
effective compatibility mode (plus `ProtoSourceCompiler` or
`BinaryDescriptorValidator` linkage), receives a fresh monotonic `globalId` on
`HEAD`, and preserves binary `FileDescriptorSet` bytes verbatim. Concurrent target
divergence or incompatible evolution fails closed with HTTP 409 without mutating
either ref. An explicit subject subset is seeded in sorted root subject order
and all candidate versions promote in deterministic reference order, so the same
request assigns the same `globalId`s on every run.

Promotion carries subject versions only. A scope's compatibility config, its
global compatibility mode and its workflows never reach `main`: set them on
`main` separately when they should apply there.

When `SchemaRegistryServer.builder(config, store).scopeAuthorizer(...)` is
configured alongside `CallerResolver`, each principal can be bound to explicit
`READ_SCOPE`, `WRITE_SCOPE`, `WRITE_MAIN`, `PROMOTE_TO_MAIN`, and `PUBLISH_MAVEN`
grants in addition to platform `schema-read`/`schema-write` scopes and budgets,
preventing a scope-restricted caller from mutating another scope or bypassing
review onto `main`. `WRITE_MAIN` also covers every action that commits to
`main` (`publish-config`, `registry-sync`, `registry-remotes`,
`promote-workflow`, `launch-accepted-workflow`, `service-register`,
`service-refresh`): the server adds the check to the [action
catalog](../surface/actions.md#gates) it mounts, so it holds for the same
catalog over HTTP, gRPC and MCP alike. The builder defaults to
`RegistryScopeAuthorizer.unrestricted()`, so any `schema-write` principal can
promote to `main` and publish to any configured `repositoryUrl` until the
operator sets an explicit authorizer. An unrestricted operator always passes; the
authorizer is not asked. The check a server adds to an action catalog stays there
after the server is closed, so give a server with other rules its own catalog: on
a shared one both sets of rules apply.

## Reproducible Maven descriptor publication

`MavenDescriptorArtifact` and `MavenDescriptorPublisher` (`protomolt-registry`)
package registered subjects (and their transitive reference closure) into
versioned, immutable release Maven coordinates (`<groupId>:<artifactId>:<version>[:<classifier>]`).
Snapshot versions are rejected with Maven Resolver's rule: a version ending in
`SNAPSHOT` in any case (`1.0-SNAPSHOT`, `1.0.SNAPSHOT`, `1.0SNAPSHOT`) or the
timestamped form `[<base>-]yyyyMMdd.HHmmss-<build>` (including bare
`20240101.120000-1`). Each build produces
deterministic, bit-for-bit reproducible artifacts:

- a normalized JAR with fixed ZIP timestamps, sorted entries, canonical
  `META-INF/MANIFEST.MF` attributes, `META-INF/protomolt/descriptor-set.pb`
  (topologically ordered `FileDescriptorSet`), `META-INF/protomolt/descriptor-metadata.json`,
  and every `.proto` source at its root-relative import path (a bundled
  subject that another one references appears once, under the path the import
  names) so both `MavenProtoGatherer` and binary-descriptor consumers resolve
  cleanly. Every entry is `STORED` (uncompressed, with its size and CRC-32 up
  front), so the JAR bytes depend only on this code and not on the zlib the
  JVM links: two replicas on different JDK builds produce the same
  `jarSha256`, and a retry on either is a replay rather than a conflict;
- a deterministic `<artifactId>-<version>.pom` that depends only on the
  coordinate, because one POM serves every classifier of a version. The
  descriptor SHA-256, the canonical `DescriptorFingerprints` digest and the
  subject provenance live in the JAR's manifest and metadata JSON;
- `.sha256`, `.sha1`, and `.md5` sidecars plus merged `maven-metadata.xml`.

The `Protomolt-Subjects` manifest attribute lists `<subject>@v<version>` labels.
Control characters, `,`, `@` and `%` in a subject name are percent-encoded, so a
subject cannot inject manifest headers. A descriptor set packaged without being
registered (`fromDescriptorSet`) is labelled `@unregistered` and recorded with
`"registered": false` and version 0 in the metadata JSON, rather than an invented
registry version.

`publishToDirectory(Path, MavenDescriptorArtifact)` writes a local Maven
repository layout; `publishToRemote(URI, MavenDescriptorArtifact)` (and
`POST /protomolt/maven/publish`) uploads over HTTP(S) exclusively through
`OutboundHttpClient` (`OutboundChannelPolicy`). A repository URI with a query or
a fragment is refused, because the file paths could not keep it. Both read
`maven-metadata.xml` first, then handle the POM, the JAR and the metadata entry
in turn. A file that already exists must hold the same bytes: re-publishing identical bytes returns
`replayed: true`, and different bytes (including a POM another tool wrote for the
same version) fail closed with `MavenPublicationConflictException` (HTTP 409).
Missing or stale checksum sidecars and a missing metadata entry are written on
every publish, so retrying a publication that failed part-way (a full disk, a
5xx on the metadata PUT) completes it instead of reporting a partial write as a
replay. An existing `<version>` that cannot be written back unchanged (an entity,
a character outside Maven's version alphabet) fails the publication before
anything is written, rather than being dropped from the rewritten metadata.

Publishes are serialized per repository and `groupId:artifactId` within one
JVM: by an in-JVM lock plus a file lock for directories, and by an in-JVM lock for
remote repositories, where the JAR is checked again right before its PUT. Across
processes, write-once on a remote repository rests on the repository refusing
redeploys of release versions.

`maven-metadata.xml` carries a fixed `lastUpdated` so identical publications
produce identical bytes. Maven Resolver merges metadata from several
repositories by preferring the newest `lastUpdated`, so another repository's
`latest`/`release` wins over this one's: pin versions rather than rely on
`LATEST` or `RELEASE` across repositories.
