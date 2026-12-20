# ProtoMolt

ProtoMolt is a gRPC integration platform and a set of protobuf libraries for Java. A protobuf descriptor carries the schema and the rules for it. The libraries, services, gateways and agent interfaces in this repository read those declarations instead of keeping a separate configuration for each tool.

Version 0.1.0-SNAPSHOT. Apache License 2.0.

## Problems ProtoMolt addresses

**The same rules are written in several places.** A service validates a field, a search index declares its type, a Kafka consumer checks it again and an API document describes it. ProtoMolt keeps these declarations on the protobuf descriptor as options: validation (`validate.v1`, and `buf.validate` annotations as written), index hints, descriptive metadata and sensitivity classes, quality dimensions, projection provenance, metric membership and model instructions. `ProtoValidator`, gRPC interceptors, the Kafka serde and Connect transforms, the index mappers and the JSON Schema and OpenAPI generators all read the same options.

**Two services describe the same thing with different message shapes.** Text mapping rules (`target = source`), CEL expressions and `projection.v1` options describe how one message becomes another. A projection is declared on the target type, so one target can be built from differently shaped sources. A join can produce a protobuf type, emitted as `.proto` source, so the output of a join is itself a governed schema. Mapping rules are type-checked against descriptors before anything runs.

**Calling a gRPC service takes generated stubs and glue code.** `reflect` fetches a running server's schema through server reflection, and `grpc-invoke` calls any unary or streaming method from descriptors with no generated stubs. `service-register` stores a service profile so it can be called by name. The same verbs are served over gRPC with reflection, JSON/REST with OpenAPI and Swagger UI, MCP on stdio and streamable HTTP, ACP on stdio, and a command line with an interactive console, so applications, scripts and AI agents use one catalog.

**An integration that works once has to keep working.** A workflow is a checked sequence of gRPC calls with mappings, gates and deadlines. It can be verified without running, run as a probe that records redacted fixtures, replayed offline with a drift report, promoted to an immutable version in the registry, and submitted as a durable job whose state is held in Postgres.

**Schemas need history and compatibility checks.** The schema registry speaks the Confluent subjects protocol and stores each registration as one git commit, so history is `git log` and replication is a git remote. Compatibility checking reports typed differences with stable rule ids and applies the seven Confluent policies. Schemas can be gathered from git repositories, Maven artifacts, jars and the filesystem, and loaded from or published to Confluent and Apicurio registries.

**Documents have to become searchable, measurable data.** Intake authenticates callers and scopes what they may submit. The repository stores documents as parts in S3-compatible storage or Redis with a Postgres catalog. A parsing coordinator routes by content type to parser plugins. The search service answers lexical, vector and hybrid queries from index hints declared on the schema, and the metric service answers aggregate queries over the same index or over Iceberg tables. Index mappings for Lucene, OpenSearch, Solr and Qdrant are rendered from the same hints.

**Model output has to meet a contract.** Structured generation renders a prompt from a message descriptor, sends the JSON Schema as the output constraint, parses the reply as protobuf JSON, validates it against the declared rules and retries from the rejection feedback, up to three attempts. Every attempt is returned as provenance.

**Agent work needs evidence.** Delegation lets a coordinator offer a bounded task to registered workers. A worker submits a candidate with evidence reports, and the coordinator reviews it against checks declared with the task. Completed work can be exported as a signed work record that an external verifier, with no dependency on the platform, checks offline.

## What ProtoMolt is

The libraries operate on descriptors (`Descriptor` and `FileDescriptor`). They work with `DynamicMessage` values resolved from a registry at runtime and with generated protobuf messages, without application-specific types in the library code. You can depend on individual libraries from a Java application, or run the platform.

On top of the libraries sits one integration primitive. `ProtoAction` (`surface/actions/src/main/java/ai/protomolt/proto/actions/ProtoAction.java`) is a typed verb: it accepts and returns protobuf messages, requires an authorization scope, and lets each front derive a JSON Schema at its own edge. Hosts assemble catalogs of verbs and expose them through the fronts listed above. Around the catalog sit the services: document intake, a claim-check document store, a parsing coordinator, a Lucene search service, a metric service, a git-backed schema registry, a jobs worker and an inference service, plus Kafka Connect connectors and serdes.

## Capabilities

- **Validation:** `validate.v1` rules with CEL, the `buf.validate` vocabulary through a rule source on the classpath, and a conformance runner against buf's protovalidate suite. Enforced by gRPC interceptors, the Kafka serde and Connect transforms.
- **Mapping and projection:** a three-form text rule language, CEL filters and selectors, projections declared as target options, and shape synthesis for joins, unions and envelopes.
- **Schema management:** in-memory protoc-free compilation of `.proto` sources, a diff with 35 stable rule ids, the git-backed registry, and code generation for Java, Kotlin, Python, C++, C#, Ruby, PHP and Objective-C through protoc compiled to WebAssembly.
- **Surfaces:** gRPC with reflection, JSON/REST, OpenAPI 3, Swagger UI, MCP, ACP, a command line, the Connect protocol and a task console. See [Surfaces](docs/COMPONENTS.md#surfaces).
- **Authorization:** a closed scope vocabulary checked at every front, access-policy documents, OIDC token introspection and PostgreSQL-backed principals.
- **Search and metrics:** chunking with versioned boundary rules, embedding providers (Model2Vec, Text Embeddings Inference, OpenVINO Model Server), rerank providers, hybrid fusion, and a Lucene executor and an Iceberg executor for metrics.
- **Output:** Parquet, Iceberg, Kafka, OpenSearch, git bundles and Open Knowledge Format markdown.
- **Deployment:** a single-process server, a document platform that runs as one container or as role nodes, container images, and a native command-line binary built with GraalVM.

The full module list, action catalog, surfaces and annotation families are in [docs/COMPONENTS.md](docs/COMPONENTS.md). Maven artifact ids carry the `protomolt-` prefix, and Java packages use the `ai.protomolt.proto.*` namespace.

## Getting started

For a published, image-only workflow walkthrough, use the
[first-workflow walkthrough](docs/tutorials/first-workflow.md). Its qualified
AMD64/ARM64 prerelease includes pinned images and persistent storage; no host
JDK or image build is required. The example author is scripted and requires
no model-provider account.

To connect an existing gRPC endpoint, start with
[the MCP and ACP walkthrough](docs/tutorials/connect-grpc-service.md). To use
individual libraries in your own Java process, run the
[standalone protobuf toolkit example](examples/protobuf-toolkit/README.md),
then consult the [library guides](docs/README.md#core-and-schema).

### Single-process demo and source builds

Run one process that gives you gRPC with reflection, the same verbs over
JSON/REST, OpenAPI, Swagger UI, MCP, a task console and a git-backed registry:

```shell
docker run -p 8080:8080 -p 8081:8081 -p 9090:9090 pipestreamai/protomolt-serve --demo --grpc-allowed-cidrs 127.0.0.0/8,::1/128
```

That Hub image is a Docker Hardened Image
(`dhi.io/eclipse-temurin:25-debian13`, Debian 13 JRE, non-root uid 65532).
`--demo` needs a writable `/tmp` for the seeded registry; do not add
`--read-only` unless you mount a volume or tmpfs there.
`--grpc-allowed-cidrs` lets outbound gRPC reach loopback, where the demo
workflow's services answer; without it the server refuses outbound calls to
loopback, private, link-local and other special-use addresses
([outbound policy](docs/operations/grpc-channel-policy.md)). The NAS /
Portainer coordinator keeps pulling `ghcr.io/ai-pipestream/protomolt-serve`.

What you get, all from `apps/serve`
(`apps/serve/src/main/java/ai/protomolt/proto/serve/ProtoMoltServe.java`):

| Endpoint | Default | What it serves |
|---|---|---|
| gRPC | `localhost:9090` | `ProtoMoltService`, 45 typed RPCs, with server reflection |
| `POST /grpc-json/{Service}/{Method}` | `localhost:8080` | The same 45 RPCs as JSON over HTTP |
| `GET /openapi.json` | `localhost:8080` | OpenAPI 3.0.3 for the REST mount |
| `GET /docs` | `localhost:8080` | Swagger UI over that document |
| `GET /health` | `localhost:8080` | Liveness |
| `/mcp` | `localhost:8080` | MCP over streamable HTTP, with sessions and cancellation |
| `/console` | `localhost:8080` | Task console, plus `/api/tasks` |
| Registry HTTP | `localhost:8081` | Confluent subjects protocol, plus `POST /protomolt/actions/{verb}` |

Exercise it:

```shell
# Validate a message against the demo schema's declared rules:
curl -s -H 'content-type: application/json' \
  -d '{"schema": {"type": "demo.shop.v1.Order"}, "message": {"id": "not-a-uuid"}}' \
  http://localhost:8080/grpc-json/ProtoMoltService/ValidateMessage

# Any gRPC client sees a real, reflectable service:
grpcurl -plaintext localhost:9090 list

# Make an AI agent gRPC-aware with one command:
claude mcp add --transport http protomolt http://localhost:8080/mcp
```

Setting `--api-token` guards every operational surface (gRPC, the REST verbs,
MCP) while leaving the documentation surfaces (health, OpenAPI, Swagger UI)
open. With a token set and no task-console options, the browser surfaces are
replaced by a handler that says they are disabled.

From a clone, the images copy a Gradle distribution, so build the
distributions first, then bring the Compose stack up:

```shell
./gradlew :protomolt-serve:installDist :protomolt-acp-agent:installDist --max-workers=2
docker compose up
```

`docker compose run --rm acp` is the ACP agent an IDE drives over stdio;
`./scripts/serve-dhi-smoke.sh` builds the hardened Hub image and proves
`--demo`; `./scripts/docker-smoke.sh` brings the Compose stack up and proves
both the MCP and ACP surfaces answer. See [Running in Docker](docs/apps/docker.md).

Prefer a process over a container? Build runnable `protomolt-serve` and
`protomolt-mcp` distribution zips with
`./gradlew :protomolt-serve:distZip :protomolt-mcp:distZip --max-workers=2`
(JRE 25+ is the only prerequisite to run them), or run straight from this checkout:

```shell
./gradlew :protomolt-serve:installDist
apps/serve/build/install/protomolt-serve/bin/protomolt-serve --demo --grpc-allowed-cidrs 127.0.0.0/8,::1/128
```

To use the toolkit as a library, depend on the artifacts (or
`./gradlew publishToMavenLocal` from a clone):

```groovy
dependencies {
    implementation platform('ai.pipestream:protomolt-bom:0.1.0-SNAPSHOT')
    implementation 'ai.pipestream:protomolt-mapper-cel'
}
```

Map fields with text rules, or gate and select values with CEL:

```java
var registry = DescriptorRegistry.create();
var mapper = new ProtoFieldMapperImpl(registry);

mapper.mapInPlace(builder, List.of(
    "title = body",        // assign
    "tags += \"proto\"",   // append
    "-scratch"             // clear
));
```

Validate a message against rules declared on its descriptor:

```java
var result = ProtoValidator.forMessageType(Person.getDescriptor()).validate(person);
result.throwIfInvalid();
```

Serve JSON/REST over any descriptor source:

```java
var gateway = new ProtoRestGateway(methods, transcoder, tokenValidator);
var server = new JdkProtoRestServer(config, gateway);
server.start();
// POST /grpc-json/{service}/{method}, GET /openapi.json, GET /health
```

For the full document platform (ingest, store, parse, search, metrics) run
`apps/document-platform` instead and select roles with `PROTOMOLT_ROLES`; see
[Role nodes](#role-nodes).

### Native CLI (GraalVM)

`protomolt-cli` builds as a GraalVM native image that runs without a JRE on the target machine. Building it is the only task that requires a GraalVM JDK 25; every other build and test task runs on the pinned Java 25 toolchain, which the Foojay resolver downloads when the launching JDK is something else.

```shell
JAVA_HOME=<graalvm-home> ./gradlew :protomolt-cli:nativeCompile
apps/cli/build/native/nativeCompile/protomolt-cli list
```

Releases publish a multi-arch container (linux/amd64 and linux/arm64), built on a matching runner for each architecture and joined by a manifest:

```shell
docker run --rm ghcr.io/ai-pipestream/protomolt-cli list
```

The `generate-stubs` generators are one bundled WebAssembly module. In a native image it runs on Chicory's interpreter. `apps/serve` runs on the JVM.

## Role nodes

`apps/document-platform` boots one binary as any subset of twelve roles.
`PROTOMOLT_ROLES` selects them (comma-separated); `metrics` and `parser-text`
are accepted aliases for `metric` and `parse-text`; an unknown role is refused
at boot listing the known set. Absent roles are reached over
`PROTOMOLT_<ROLE>_TARGET`.

`DEFAULT_ROLES` is the full one-container preset, in canonical mount order:
`repo, parse-text, registry, parse, jobs, intake, playground, search, metric,
search-console`. `KNOWN_ROLES` adds `acquire-s3` and `acquire-jdbc`. Both sets
name each mounting module's own `ROLE` constant rather than repeating the
strings, so a renamed role renames them with it.

| Role | Mounted by | Port | Surface |
|---|---|---|---|
| `repo` | `repo/service` `RepoServiceModule` | 9090 gRPC, 8080 HTTP | gRPC serves the repository services, health and reflection. The binary protobuf gateway at `/connect` exposes only the procedures in [`ConsoleProcedures.ALL`](repo/service/src/main/java/ai/protomolt/proto/repo/service/ConsoleProcedures.java) from `DocumentService`, `DriveService`, `ArchiveService`, `ArchiveMutationService`, `RepositorySinkService` and `RepositoryAdminService`. HTTP also serves `POST /v1/documents:upload`, `POST /v1/archive:upload` when the archive is wired, and `/console` from `DOCUMENT_PLATFORM_CONSOLE_DIR`. Setting `DOCUMENT_PLATFORM_HTTP_PORT` to `0` or `off` disables all HTTP routes, including the gateway. |
| `intake` | `intake/service` `IntakeModule` | 9092 gRPC | `IntakeService`, API-key authenticated, plus the optional HTTP upload lane |
| `parse` | `parse/service` `ParseModule` | 9093 gRPC | `ParseCoordinatorService` |
| `parse-text` | `parse/text` `TextParserModule` | in-process | `ParserPluginService`, the reference parser |
| `search` | `search/service` `SearchServiceModule` | 9094 gRPC | `SearchService`, `SearchIndexService` |
| `metric` | `metric/lucene` `MetricServiceModule` | 9095 gRPC | `MetricService` |
| `registry` | `schema/registry/git/service` `RegistryModule` | 8081 HTTP | Confluent subjects protocol plus `/protomolt/actions` |
| `jobs` | `jobs/service` `JobsModule` | in-process plus Kafka and Postgres | The durable workflow worker and outbox relay; the five job verbs |
| `playground` | `parse/playground` `PlaygroundModule` | 8095 HTTP | The streaming parser playground |
| `search-console` | `search/console` `SearchConsoleModule` | 8096 HTTP | The search console |
| `acquire-s3` | `acquire/s3` `S3PullModule` | none | Contributes `pull-s3` |
| `acquire-jdbc` | `acquire/jdbc` `JdbcPullModule` | none | Contributes `pull-jdbc` |

Co-mounting constraints, because contributions travel in-JVM:

- `registry`, `jobs` and `parse` belong on one node. The job verbs, the
  parse-and-index workflow and `replay-documents` all ride the registry's
  actions route.
- The acquire roles belong with `intake`, which they require.
- **`metric` requires `search` on the same node and refuses to boot without
  it**, because the metric executor borrows the search service's live
  `LuceneSearchStore`.
- `repo` splits off cleanly, and that split is the proven topology
  (`deploy/document-platform/compose-roles.yml`, `PlatformRoleNodeIT`).

A remote read-only metrics node is `PROTOMOLT_ROLES=search,metric` with
`DOCUMENT_PLATFORM_SEARCH_READ_ONLY=true` and the
`DOCUMENT_PLATFORM_SEARCH_SNAPSHOT_S3_*` family pointing at the writer's bucket.
It restores from the bucket on boot, needs no repo role or target, answers
`UNIMPLEMENTED` on `SearchIndexService`, and never writes to the bucket.

Node-wide security: `PROTOMOLT_API_TOKEN` makes every network surface a serving
role exposes demand it, and makes the node's own remote-role channels present
it. `PROTOMOLT_ACCESS_POLICY` loads the principal document, and the same
document is re-scopable at runtime through the config-lane subject
`access-policy`.

See [role nodes](docs/apps/role-nodes.md) and
[the document platform](docs/apps/document-platform.md).

## Naming

`ProtoMolt` is the project and artifact name. Maven coordinates keep the
`ai.pipestream` group id: dependencies are `ai.pipestream:protomolt-*`. Java
packages and the wire-level proto namespace: package declarations and the
descriptor-option dialects, both use `ai.protomolt.proto.*`:
`ai.protomolt.proto.{meta,validate,llm,quality,metric,index.hints,projection,mesh}.v1`,
beside the vendored `buf.validate` compatibility dialect. Configuration
properties use the `protomolt.*` prefix and environment variables the
`PROTOMOLT_*` prefix. Module and package derivation is ADR-002 in
[AGENTS.md](AGENTS.md).

## Requirements

- JDK 25, the only supported runtime. The build pins a Java 25 toolchain
  (the Foojay resolver downloads it when needed; the Gradle wrapper needs
  JDK 17+ to launch, and GraalVM CE 25 works as the build JDK). The full
  list is in [building and testing](docs/operations/building.md)
- Gradle 9.6+ for building from source (wrapper included)
- GraalVM JDK 25 only when building the native CLI with
  `:protomolt-cli:nativeCompile`: the resulting binary needs no JDK at all

## Building

`./gradlew build` compiles everything and runs the full test suite. Versions are
derived from `v*` tags (Axion); an untagged checkout builds as a snapshot.
Integration tests against real schema registries are opt-in and skip
automatically when no registry is reachable. CI additionally runs `buf lint`,
`buf breaking` on pull requests, and buf's protovalidate conformance suite. See [building and testing](docs/operations/building.md).

## Runtime disk footprint

ProtoMolt never writes message data to disk from the toolkit modules. The only
runtime writes from `apps/serve` are declared schema storage at locations the
operator chooses: the registry's git repository (`--registry-git`, or a
temporary directory in `--demo` mode) and `gather-git`'s persistent clone cache
(`--gather-cache` / `PROTOMOLT_GATHER_CACHE`, defaulting to
`~/.cache/protomolt/gather/git`). Cache placement is server configuration, never
request input. Everything else, including compilation of `.proto` text to
descriptors, runs entirely in memory.

The document platform is different by design: `repo/service` writes document
parts and blobs to object storage and rows to Postgres, `search/service` writes
a Lucene index, and `jobs/service` writes to Postgres and Kafka. Those are the
services whose job is durable state.

## Documentation

The [component list](docs/COMPONENTS.md) covers every module. The [documentation index](docs/README.md) follows the repository's module
layout. Start with these workflows:

- [Connect an agent over MCP](docs/surface/mcp.md)
- [Install the agent skills plugin](docs/surface/mcp.md#install-the-agent-skills): `/plugin install protomolt --marketplace https://git.rokkon.com/ai-pipestream/protomolt.git`
- [Register and inspect a gRPC service](docs/surface/service-workspace.md)
- [Build, replay, and promote a workflow](docs/transform/workflows.md)
- [Run a checked streaming pipeline](docs/transform/pipeline.md)
- [Serve JSON/REST over protobuf](docs/surface/rest-gateway.md)
- [Index and search documents](docs/search/service.md)
- [Query metrics over the same index](docs/metric/metrics.md)
- [Split the platform into role nodes](docs/apps/role-nodes.md)
- [Pull documents from S3 or JDBC](docs/acquire/pull-connectors.md)
- [Generate a Python client without protoc](docs/tutorials/python.md)
- [Build and test ProtoMolt](docs/operations/building.md)

## License

[Apache License 2.0](LICENSE) (c) 2026 ai.pipestream

