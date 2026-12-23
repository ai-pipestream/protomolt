# Gathering proto sources

The gather modules acquire `.proto` source files from local directories,
jars, Git repositories, and Maven artifacts. They stage them
as a `ProtoSourceSet`: an import-path-keyed set of sources that the shared
compiler (`protomolt-sources`) turns into runtime descriptors, and
that the [schema publishers](../schema/publishing.md) can register with a registry.

The semantics deliberately match the
[quarkus-grpc-gatherer](https://github.com/ai-pipestream/quarkus-grpc-gatherer)
build plugin, which does the same job at build time for Quarkus code
generation. These modules are the runtime, framework-free equivalent.

| Artifact | Provides |
|---|---|
| `protomolt-acquire-gather` | The `ProtoGatherer` SPI; filesystem, jar, and import-map gatherers; composition; the `DescriptorLoader` adapter |
| `protomolt-acquire-gather-git` | Git repositories via JGit, with persistent clone caching |
| `protomolt-acquire-gather-maven` | Maven artifacts by coordinate, via Maven Resolver |

## The SPI

```java
public interface ProtoGatherer {
    ProtoSourceSet gather() throws GatherException;
    String origin();
    default boolean isAvailable() { return true; }
}
```

Every staged file carries its origin (`git:<repo>@<ref>`, `jar:<file>`,
`maven:<coordinate>`), so conflicts and compile errors name their source.

## Filesystem

```java
var gatherer = FilesystemProtoGatherer.builder()
    .root(Path.of("src/main/proto"))
    .scanRoot(Path.of(".."))          // optional: discover nested src/main/proto trees
    .failIfMissing(true)              // default; false skips absent roots
    .build();
```

Each root's `*.proto` files are staged with import paths relative to that
root. `scanRoot` walks a directory tree and picks up every nested
`src/main/proto` it finds, skipping hidden and `build` directories.

## Jars

```java
var gatherer = JarProtoGatherer.builder()
    .jar(Path.of("libs/common-protos-1.2.0.jar"))
    .includeEntries("common/**")               // optional glob filters
    .excludeEntries("**/internal/**")
    .includeGoogleWellKnownTypes(false)        // default: the compiler supplies WKTs
    .build();
```

Every `*.proto` entry is staged under its in-jar path. `google/protobuf/**`
entries are skipped by default because the compiler provides the well-known
types; including them from a jar risks shadowing the runtime's versions.

## Git

```java
var gatherer = GitProtoGatherer.builder()
    .repo("https://github.com/example/schemas.git")
    .ref("main")                                   // branch, tag, or commit SHA
    .subdir("proto")                               // default
    .token(System.getenv("GH_TOKEN"))              // or username/password
    .build();
```

Three layout modes, mutually exclusive and checked in this priority order:

- **`modules(List)`**: a monorepo where each named top-level module has its
  own `<module>/<subdir>` proto root; the per-module trees are flattened onto
  one shared root so cross-module imports resolve. A module without the
  subdir uses the module directory itself. Flatten collisions with identical
  content are tolerated; differing content is an error.
- **`paths(List)`**: specific files or directories relative to `subdir`.
- **Single subdir** (default): one proto tree under `subdir`.

Checkouts are cached persistently (default
`~/.cache/protomolt/gather/git/<repo-hash>`; override one repo's directory
with `cacheDir`, or move every per-repo cache under an operator-chosen root
with `cacheRoot`: `protomolt-serve` exposes the latter as `--gather-cache`
/ `PROTOMOLT_GATHER_CACHE`): the
first gather clones, later gathers fetch and hard-reset to the resolved ref.
`offline(true)` uses the cache only and fails when it is cold; in online
mode, a fetch failure over a warm cache (an unreachable remote, a timeout)
logs a warning and falls back to the cached checkout. A refusal by the
outbound policy does not fall back: it fails the gather, so a warm cache
never hides a remote that the policy no longer admits.

## Outbound policy and transfer budget

The Git and Maven gatherers reach remotes only through the shared outbound
policy ([outbound policy](../operations/grpc-channel-policy.md)). It refuses
`ssh://`, `git://`, SCP-style and `file:` remotes unless allowed, and refuses
loopback, private and link-local addresses unless `PROTOMOLT_GRPC_ALLOWED_CIDRS`
(or the builder's `outboundPolicy`) covers them. Packs, objects, POMs and jars
stream to disk under their own transfer budget instead of the gRPC message cap:
`PROTOMOLT_OUTBOUND_TRANSFER_MAX_BYTES` (default 2 GiB),
`PROTOMOLT_OUTBOUND_TRANSFER_IDLE_TIMEOUT_MS` (60 s) and
`PROTOMOLT_OUTBOUND_TRANSFER_DEADLINE_MS` (30 min), or
`transferLimits(OutboundTransferLimits)` on either builder.

## Maven

```java
var gatherer = MavenProtoGatherer.builder()
    .coordinate("com.example:common-protos:1.4.0")   // g:a:v, optional :classifier
    .repositories(List.of("https://repo1.maven.org/maven2/"))  // default: Central
    .transitive(false)                               // true scans the runtime graph
    .build();
```

Artifacts are resolved through Maven Resolver (using the standard local
repository at `~/.m2/repository` unless overridden, with every remote HTTP/HTTPS
exchange routed through `OutboundChannelPolicy`) and their jars are scanned with
the same extraction rules as `JarProtoGatherer`. A local `file:` repository
needs `allowLocalFileRepositories(true)`; that also admits `file:` repositories
declared inside fetched POMs. Descriptor artifacts published
by `MavenDescriptorPublisher` (see [The registry](../schema/registry.md#reproducible-maven-descriptor-publication))
carry both root-relative `.proto` entries for `MavenProtoGatherer` and a
canonical binary `FileDescriptorSet` at `META-INF/protomolt/descriptor-set.pb`.

## Offline import maps

`ImportMap` (in `protomolt-sources`) binds `.proto` import paths and
schema/ontology IRIs to local files so schemas resolve and compile offline
with deterministic SHA-256 integrity checks.

```json
{
  "imports": {
    "acme/common/v1/types.proto": {
      "path": "vendor/acme/common/v1/types.proto",
      "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    },
    "https://schemas.example.org/v1/taxonomy.proto": {
      "path": "vendor/ontology/v1/taxonomy.proto",
      "sha256": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a"
    },
    "acme/common/v1/unlocked.proto": "vendor/acme/common/v1/unlocked.proto"
  }
}
```

Format and validation rules:

- The root JSON object contains only `"imports"`. Unknown or duplicate fields
  at the root or inside an entry fail closed with `ImportMapException`.
- Each key under `"imports"` is the path the compiler looks up for a `.proto`
  `import` statement (such as `"acme/common/v1/types.proto"` or
  `"https://schemas.example.org/v1/taxonomy.proto"`). Every spelling of an
  import reaches its entry and lock: either quote style, escapes, adjacent
  literals, repeated slashes and `.` segments. A relative key that is not in its
  shortest form (`a//b.proto`, `./b.proto`) or a key ending in `/` could never be
  looked up, so it is rejected.
- A mapped `google/protobuf/*` file replaces the one the compiler bundles, and
  its lock applies wherever the import comes from: fallback files and bundled
  files such as `wire/extensions.proto` included. A file that sets options
  without importing `descriptor.proto` is compiled against the bundled one.
- Each entry value is either an object with required `"path"` and optional
  `"sha256"`, or a string shorthand for an unlocked `"path"`.
- `"path"` resolves relative to the import-map's base directory (for
  `ImportMap.load(Path)`, the JSON file's parent directory). By default,
  `ImportMap.load(Path)`, `ImportMap.parse(String, Path)`, and
  `ImportMap.builder(Path)` confine every resolved target (including symlink
  targets) to that base directory. Pass an explicit `confinedRoot` to widen or
  narrow the boundary, or call `ImportMap.loadUnconfined(Path)` /
  `ImportMap.Builder.unconfined()` to opt out when mapped files intentionally
  live outside the base directory. NUL bytes and blank keys or paths are
  rejected. The check runs before the file is opened, so lock entries with
  SHA-256 when another user can write below that directory.
- `"sha256"` must be 64 lowercase hexadecimal digits. When present, resolving
  the entry hashes the file bytes and fails closed with `ImportMapException`
  naming the import key, expected digest, and actual digest on any mismatch.
- Missing, unreadable, non-regular, root-escaping, or oversized mapped files
  (default cap 16 MiB per file) always fail closed immediately and never fall
  back to remote gatherers. Direct `ImportMap` and `ProtoSourceCompiler` calls
  throw `ImportMapException`; `ImportMapProtoGatherer.gather()` wraps
  resolution-time `ImportMapException` failures in `GatherException` (preserving
  `ImportMapException` as `getCause()`), which `GatheringDescriptorLoader`
  surfaces as `DescriptorLoadException`.

Direct in-memory compilation with `ProtoSourceCompiler`:

```java
ImportMap importMap = ImportMap.load(Path.of("schemas/import-map.json"));

CompiledProtos compiled = new ProtoSourceCompiler().compile(sources, importMap);
```

Offline gathering with `ImportMapProtoGatherer` and `GatheringDescriptorLoader`:

```java
ImportMap importMap = ImportMap.load(Path.of("schemas/import-map.json"));

ProtoGatherer gatherer = ImportMapProtoGatherer.builder()
    .source(FilesystemProtoGatherer.builder().root(Path.of("src/main/proto")).build())
    .importMap(importMap)
    .fallback(remoteGitGatherer) // consulted only when unmapped imports remain unresolved
    .build();

var loader = new GatheringDescriptorLoader(gatherer);
```

When every required import is satisfied by the primary gatherer and the
`ImportMap`, the `fallback` gatherer is never invoked. When unmapped imports do
remain, `ImportMapProtoGatherer` pulls only the needed transitive closure of
unresolved imports from `fallback` (ignoring unrelated files in the fallback
set) and keeps `ImportMap` authoritative for any mapped dependency transitively
imported by a fallback file. A missing `import weak` file is legal and does not
trigger the fallback; map it, or supply it with the sources, when its types are
used. `GatheringDescriptorLoader` also provides direct
`ImportMap` factories (`GatheringDescriptorLoader.fromImportMap(importMap)`,
`GatheringDescriptorLoader.withImportMap(primaryGatherer, importMap)`, and
`GatheringDescriptorLoader.withImportMap(primaryGatherer, importMap, fallbackGatherer)`).

## Composition and descriptors

`CompositeProtoGatherer` merges any number of gatherers in order; the same
import path arriving from two sources with different content fails with both
origins named.

`GatheringDescriptorLoader` adapts any gatherer to the
[`DescriptorLoader` SPI](../core/descriptor-sources.md): it gathers and compiles
lazily on first use, caches the result, resolves types by file name,
fully-qualified name, or simple name, and re-gathers on `refresh()`.

```java
var loader = new GatheringDescriptorLoader(gatherer);
registry.addLoader(loader);
```

In Spring and Quarkus, defining the loader as a bean is enough: both
integrations aggregate every `DescriptorLoader` bean into the registry (see
[Framework integrations](../surface/framework-integrations.md)).
