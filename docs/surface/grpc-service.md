# The gRPC service

`protomolt-grpc-service` is the action catalog as a gRPC service, and
`protomolt-serve` is the one-process server that mounts it everywhere at
once: gRPC with server reflection, JSON/REST with a generated OpenAPI
document, Swagger UI, and optionally the git-backed registry: one catalog on
every surface. The generated [action inventory](../generated/action-inventory.json)
is the source of truth for the assembled name set.

The service is defined in protobuf, of course:
`ai.protomolt.proto.grpc.service.v1.ProtoMoltService`, one typed RPC per full-catalog
action in
[`protomolt_service.proto`](../../surface/grpc/service-contract/src/main/resources/ai/protomolt/proto/grpc/service/v1/protomolt_service.proto).
Each request and response message is designed so its canonical proto3 JSON
form is exactly the action's JSON envelope. That one decision makes every
surface identical: a `CheckCompatRequest` over gRPC, the JSON body of
`POST /grpc-json/ProtoMoltService/CheckCompat`, and the `check-compat` MCP
tool input are the same document.

## Served descriptor-natively

The server does not compile the proto to stubs. At startup it compiles
`protomolt_service.proto` with ProtoMolt's own runtime compiler, binds one
dynamic-message handler per method, and attaches the compiled file
descriptor so server reflection lists the service exactly as it would a
stub-generated one. The tool that manages the format is defined in the
format, served through its own machinery, and discoverable by its own
`reflect` verb.

```java
var catalog = ProtoMoltCatalog.full(ActionContext.create());

// Into your own grpc-java server:
serverBuilder.addService(ProtoMoltGrpcService.definition(catalog));

// Or standalone, reflection included:
try (var server = ProtoMoltGrpcServer.start(9090, catalog)) {
    server.awaitTermination();
}
```

## Running everything: protomolt-serve

Operator flags cover every disk location the server may touch:
`--registry-git` for the registry's Git repository and `--gather-cache`
(or `PROTOMOLT_GATHER_CACHE`) for `gather-git`'s clone caches, plus
`--service-workspace` (or `PROTOMOLT_SERVICE_WORKSPACE`) for durable gRPC
service profiles and descriptor artifacts. Placement is server
configuration, never request input.

When the console has been built (`cd apps/console && npm ci && npm run build`)
before `protomolt-serve`, its bundle rides inside the jar and is served at
`/console`: the durable task console, schema-registry browser, type explorer,
and connect-a-service wizard. The server bridges
`/api/protomolt/*` to the in-process registry and `/api/serve/*` back onto
its own REST mount, so the app needs no configuration. Docker images and
release zips ship with the console bundled.

```shell
docker run -p 8080:8080 -p 9090:9090 pipestreamai/protomolt-serve --demo --grpc-allowed-cidrs 127.0.0.0/8,::1/128
# NAS / Portainer still uses ghcr.io/ai-pipestream/protomolt-serve
# or, from a release zip or a clone:
./gradlew :protomolt-serve:installDist
apps/serve/build/install/protomolt-serve/bin/protomolt-serve \
    [--host <addr>] [--grpc-port <n>] [--http-port <n>] \
    [--registry-git <path> [--registry-port <n>]] \
    [--api-token <secret>] [--gather-cache <dir>] \
    [--service-workspace <dir>] [--workflow-workspace <dir>] [--demo]
```

`--help` (or `-h`) prints the complete flag set, including the optional jobs
and inference backends, and exits. Any unknown argument exits 2. The core and
service-workspace flags are:

| Flag | Environment variable | Default | Meaning |
|---|---|---|---|
| `--host` | none | `0.0.0.0` | Bind address for every listener: HTTP, gRPC, and the registry |
| `--grpc-port` | none | `9090` | Port for `ProtoMoltService` with server reflection |
| `--http-port` | none | `8080` | Port for the REST mount, OpenAPI, Swagger UI, MCP, and the console |
| `--registry-git` | none | none | Git repository for the registry; mounts the registry server when set |
| `--registry-port` | none | `8081` | Port for the registry server; used only when the registry is mounted (`--registry-git` or `--demo`) |
| `--api-token` | `PROTOMOLT_API_TOKEN` | none | Shared secret guarding every operational surface |
| none | `PROTOMOLT_TASK_CONSOLE_TOKEN` | none | Separate 32 to 1024 character login that enables the bounded task console in API-token mode |
| none | `PROTOMOLT_TASK_CONSOLE_SESSION_SECONDS` | `43200` | Task console browser session lifetime, from 1 through 604800 seconds |
| `--gather-cache` | `PROTOMOLT_GATHER_CACHE` | the library default under the process owner's home | Directory for `gather-git`'s per-repo clone caches |
| `--service-workspace` | `PROTOMOLT_SERVICE_WORKSPACE` | none | Directory for durable gRPC service profiles and content-addressed descriptor artifacts |
| `--workflow-workspace` | `PROTOMOLT_WORKFLOW_WORKSPACE` | none | Directory for content-addressed redacted fixtures and immutable run evidence |
| `--demo` | none | off | Seed the sample schema described below |

The delegation coordinator keeps its transcript in memory unless a repository
service endpoint is configured. Durable mode restores tasks, event cursors,
and worker sequence scopes across a server restart, so a re-registering
worker resumes where the record left off; in-memory mode loses the transcript
on restart and workers re-register as new.

| Flag | Environment variable | Default | Meaning |
|---|---|---|---|
| `--delegation-repo-endpoint` | `PROTOMOLT_DELEGATION_REPO_ENDPOINT` | none (in-memory) | Repository service gRPC target (`host:port`, or `in-process:<name>`) storing the delegation transcript |
| `--delegation-repo-tls` | `PROTOMOLT_DELEGATION_REPO_TLS` | `false` | Use TLS for the delegation repository channel |
| `--delegation-repo-drive` | `PROTOMOLT_DELEGATION_REPO_DRIVE` | `protomolt` | Repository drive of the transcript blob |
| `--delegation-transcript-object` | `PROTOMOLT_DELEGATION_TRANSCRIPT_OBJECT` | `delegation/serve/transcript.pb.enc` | Object key of the transcript blob |
| `--delegation-state-key-ref` | `PROTOMOLT_DELEGATION_STATE_KEY_REF` | `env:PROTOMOLT_TRANSCRIPT_KEY` | Reference resolving the transcript encryption key (a base64 32-byte key in the named variable) |

The coordinate flags require `--delegation-repo-endpoint`. The transcript is
encrypted in the serve process before it reaches the repository service; see
[Agent delegation](../transform/delegation.md) for the storage contract and
the restart semantics.

Outbound reflection, invocation, service refresh, and workflow execution share
one host-configured target, transport, address, deadline, and channel-concurrency
boundary. Loopback, private, link-local and other special-use addresses are refused,
whether written as a literal or resolved from a name, unless `--grpc-allowed-cidrs`
(or `PROTOMOLT_GRPC_ALLOWED_CIDRS`) allows a range that covers them; a local server
that calls services on the same machine passes `127.0.0.0/8,::1/128`. See
[Outbound gRPC channel policy](../operations/grpc-channel-policy.md) for its
launcher flags, environment variables, defaults, and embedding API.

Inference catalog entries use this repeatable form:

```text
--inference-model id|provider|endpoint[|backend[|label:value,...[|capability,...[|credential-ref]]]]
```

The capability tokens are `streaming`, `thinking`, and `structured-output`.
For example, an OpenAI-compatible model that accepts strict JSON Schema can be
registered as
`judge|openai|https://models.example.test|backend-name||structured-output`.
`PROTOMOLT_INFERENCE_MODELS` accepts the same entries separated by semicolons.

The optional credential reference is an opaque pointer the transport resolves
host-side at request time: today the `env:` scheme, resolved from the process
environment. For example,
`judge|openai|https://models.example.test|backend-name||structured-output|env:OPENAI_TOKEN`
sends `Authorization: Bearer $OPENAI_TOKEN` on every request to that model;
a model without the segment sends no authorization header. The reference is
validated at startup, an unset or empty variable fails the request before any
HTTP call, and neither the reference nor the resolved value ever enters a
request body or an error message. The catalog specification accepts no
credential material itself; credentials remain host-owned and must never be
placed in model labels. Resolved values are bounded to 16 KiB and must use
RFC 6750 bearer-token characters before the HTTP client can construct a
header.

`--demo` seeds a sample order-management schema (validation rules, indexing
hints, metadata, a service) into a temp-directory registry and registers its
types, so `{"type": "demo.shop.v1.Order"}` resolves on every verb the moment
the process is up: Swagger's try-it, grpcurl, and MCP all have material
with zero setup.

```
ProtoMolt serving:
  gRPC  0.0.0.0:9090   ai.protomolt.proto.grpc.service.v1.ProtoMoltService (reflection on)
  REST  http://0.0.0.0:8080/grpc-json/ProtoMoltService/{Method}
  API   http://0.0.0.0:8080/openapi.json
  Docs  http://0.0.0.0:8080/docs
  MCP   http://0.0.0.0:8080/mcp   (streamable HTTP)
```

With `--registry-git`, the Confluent-protocol registry server joins the
same process on its own port, so one binary serves schemas, verbs, and
documentation together. The path does not need to exist: the store creates
and initializes the repository on first use, so first startup requires no
`git init`.

The `/mcp` endpoint is the [MCP server](mcp.md) on the streamable HTTP
transport: any MCP client on the network becomes gRPC-aware with
`claude mcp add --transport http protomolt http://host:8080/mcp`: no
local install, and the registry resources ride along when mounted.
With `--service-workspace`, the same endpoint also publishes registered
service and method contracts as bounded MCP resources. See
[gRPC service workspaces](service-workspace.md).

### Authentication

`--api-token <secret>` (or the `PROTOMOLT_API_TOKEN` environment variable)
guards every operational surface with one shared secret, compared in
constant time:

- **gRPC**: every call, reflection included, must carry `api_token`
  metadata or an `authorization: Bearer` credential
  (`grpcurl -H 'api_token: ...'`).
- **REST**: every `/grpc-json` method requires the `api_token` header and
  answers 401 without it. The OpenAPI document declares the security
  scheme, so Swagger UI's Authorize button works.
- **MCP**: `/mcp` requires the same header:
  `claude mcp add --transport http protomolt http://host:8080/mcp --header "api_token: ..."`.
- **Registry**: when mounted, every registry route requires the same
  header or bearer credential; only its `/health` stays open.
- **Console**: disabled in token mode unless
  `PROTOMOLT_TASK_CONSOLE_TOKEN` is set. With that separate login, static
  console assets and the bounded task API are available while the general
  registry and serve browser proxies stay disabled. The login creates an
  HttpOnly, Secure, SameSite=Strict cookie and never exposes the process API
  token to browser JavaScript. See [Task console](../apps/task-console.md).

`--access-policy <file>` (or `PROTOMOLT_ACCESS_POLICY`) mounts an
[access policy](../design/authorization-scopes.md) beside the operator
token: a credential the policy names authenticates as its principal
and every surface scope-checks it — gRPC and REST refuse a missing
scope by name (`PERMISSION_DENIED` / 403, while 401 keeps meaning not
authenticated), MCP sessions pin the caller at initialize and serve
the filtered tool manifest, and the registry splits reads from
writes. The operator token keeps every scope, and a policy requires
it — the credential that can correct a bad policy must exist.

`--host` constrains every listener: HTTP, gRPC, and the registry alike.
Documentation surfaces (`/health`, `/openapi.json`, `/docs`) stay open.
Without the flag every surface is open: fine on a trusted network, not
beyond it.

## The gRPC surface

Reflection is on, so any gRPC client works with no schema in hand:

```shell
$ grpcurl -plaintext localhost:9090 list
ai.protomolt.proto.grpc.service.v1.ProtoMoltService
grpc.reflection.v1.ServerReflection

$ grpcurl -plaintext -d '{"sources": {"shop/v1/order.proto":
    "syntax = \"proto3\";\npackage shop.v1;\nmessage Order { string id = 1; }"}}' \
    localhost:9090 ai.protomolt.proto.grpc.service.v1.ProtoMoltService/Compile
{
  "ok": true,
  "files": ["shop/v1/order.proto"],
  "descriptor_set_base64": "CjsKE3Nob3AvdjEvb3JkZXIucHJvdG8SB3Nob3Au..."
}
```

Action failures map to gRPC statuses: client-repairable codes
(`invalid-input`, `unknown-type`, …) become `INVALID_ARGUMENT`,
`unknown-action` becomes `UNIMPLEMENTED`, `delegation-unavailable` becomes
`UNAVAILABLE` because the same request can succeed later, a used-up budget
(`resource-exhausted`) and a request over the caller's size limit
(`request-too-large`) become `RESOURCE_EXHAUSTED`, and internal faults
become `INTERNAL`. The status description carries `code: message`; trailers carry
the stable code (`protomolt-error`) and, when present, the details document
(`protomolt-error-details-bin`).

And because the service is discoverable and stub-free, ProtoMolt operates
itself: the `GrpcInvoke` RPC of one server can call the `ListTypes` RPC of
another (or the `reflect` verb can discover it), using the service's own
`.proto` as the schema: a case the test suite pins.

## The REST surface

Every RPC is `POST /grpc-json/ProtoMoltService/{Method}` with the same
envelope as the JSON body:

```shell
$ curl -s -H 'content-type: application/json' \
    -d '{"schema": {"sources": {"t.proto": "syntax = \"proto3\"; message T { int32 n = 1; }"}},
         "message": {"n": 6}, "expression": "input.n * 7"}' \
    http://localhost:8080/grpc-json/ProtoMoltService/EvalCel
{
  "result": 42.0,
  "resultType": "int"
}
```

`GET /openapi.json` documents all operations with schemas derived
from the same descriptors, and `GET /docs` serves Swagger UI over that
document: a browsable, try-it console with no frontend build. Action
failures with client-repairable codes return 400 with the code in the body,
`permission-denied` returns 403 and `request-too-large` returns 413;
internal faults return 500 with details kept server-side.

Two proto3 JSON semantics to know:

- Absent means default: a `false`/`0`/empty field may be omitted from
  responses (standard proto3 JSON). `valid` missing means `false`.
- `EvalCel` results ride a `google.protobuf.Value`, whose numbers are JSON
  numbers (doubles): `42.0` above. The `resultType` label preserves what
  CEL actually produced.

## One catalog, four surfaces

| Surface | Module | Transport |
|---|---|---|
| Java | `protomolt-actions` | `catalog.execute(name, json)` |
| MCP | `protomolt-mcp` | JSON-RPC over stdio or streamable HTTP (`/mcp`), tools + resources |
| gRPC | `protomolt-grpc-service` | `ProtoMoltService`, reflection on |
| REST | `protomolt-serve` | `/grpc-json`, OpenAPI, Swagger UI |

The registry server's native mount (`POST /protomolt/actions/{name}`)
remains available where the registry is the primary surface.

## Related

- [Actions](actions.md): the verbs and their envelopes
- [MCP server](mcp.md): the same catalog as agent tools
- [REST gateway and servers](rest-gateway.md): the gateway underneath the REST surface
- [The registry](../schema/registry.md): the optional third port
