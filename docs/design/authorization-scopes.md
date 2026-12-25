# Authorization scopes

Status: design of record for separating authentication from
authorization. Anything implemented here changes this chapter first.
The planned-work entry ([security and operations](planned-work.md))
states the gap this closes; this chapter states the decisions.

## The gap

Authentication answers who is calling; authorization answers what that
caller may do. Every guarded surface today stops at the first
question: one shared secret (`PROTOMOLT_API_TOKEN`), compared in
constant time, unlocks the entire process — all forty-plus catalog
verbs, the registry's writes as well as its reads, every workflow and
delegation verb. The one authorization decision the server can express
is all-or-nothing: supplying the token disables the browser console
and its proxies entirely, because a page that could hold the process
credential would hold total authority.

The consequences reach beyond the surfaces themselves. The metric
mapping's row-level security and compile-time query rewrite are
explicitly sequenced behind this layer; a masking policy that derives
classes from the caller instead of trusting the caller to ask needs a
caller identity to derive from; scoped console sessions need something
narrower than the process credential to put in a cookie.

## What a scope is

A **scope** is a named unit of authority over a family of operations.
A **principal** is a named caller holding a set of scopes. A request
is refused unless the principal holds the scope the operation
declares. Scopes only gate; they never transform a request, and a
caller can never widen what a scope grants by phrasing the request
differently.

This generalizes the intake service's model, which is the in-tree
precedent: a credential resolves to an authority object, requests may
only narrow within it, and anything outside it is `PERMISSION_DENIED`
by name. The account service's `IdentityResolver` seam was declared
for exactly this arrival; this layer is its first consumer surface.

## The scope vocabulary

Scopes are kebab-case slugs. The vocabulary is closed: a policy
document naming a scope outside it is refused at load, so a typo in a
policy is a loud failure, not a silently dead grant.

| Scope | Grants |
|---|---|
| `schema-read` | Reading schemas and every pure computation over caller-supplied or registered schemas: compilation, validation, diffing, compatibility, rendering, inference, metadata extraction, masking transforms, CEL evaluation, mapping, joins, merges, shape synthesis |
| `schema-write` | Registry mutation: publishing subjects and configuration, federation sync that pushes |
| `service-invoke` | Calling other services through the platform: reflection-driven invocation, chain execution and submission, job inspection and completion, model inference |
| `workflow-run` | Workflow and pipeline execution and their evidence verbs: recording, replay, promotion, work-record export and evaluation |
| `workflow-author` | Preparing a workflow candidate under the authenticated principal's current delegation lease and pinned policy; does not grant promotion, launch, arbitrary artifact access or acceptance |
| `workflow-launch` | Looking up accepted authored workflows, preparing input under their pinned descriptors, and launching through trusted acceptance and evidence checks; excludes general artifact access and direct workflow execution |
| `artifact-access` | Reading and writing the artifact repository outside a workflow run's own recording |
| `worker-coordinate` | The delegation and mesh coordination surfaces: offering tasks, accepting checkpoints, steering workers, node registration and capacity |
| `search-query` | Querying a search service |
| `search-index` | The search service's workflow-driven indexing, deletion, and replay verbs |
| `metrics-query` | Querying a metric service: describing mappings and running aggregate queries |
| `metrics-rebuild` | Rebuilding a metric service's rollup tables |

Every scope in the vocabulary guards at least one live operation, and
every guarded operation names exactly one required scope. Operations
that only describe the server to its caller — health, OpenAPI, the
tool manifest's shape — stay behind authentication alone, as today.

## Declaring requirements

The action catalog is the single dispatch point for gRPC, REST, MCP,
the CLI, and the ACP agent, and the RPC-to-action-to-tool mapping is a
pure name transform. The required scope is therefore declared once, on
the action:

```java
public interface ProtoAction {
    /** The scope this action requires, from the closed vocabulary. */
    default String requiredScope() { return ""; }
    // name(), description(), inputSchema(), execute(...)
}
```

Every built-in action declares its scope. An action that declares none
is served normally when no access policy is mounted and refused by
name when one is: a plugin author who has not thought about
authorization gets a working action on an open server and a loud,
attributable refusal — never a silent grant — on a scoped one.

Surfaces that are not catalog verbs carry their own declarations in
the same vocabulary: the registry server's routes split into
`schema-read` and `schema-write` at the route table, with its action
endpoint dispatching through the scoped catalog so each verb's own
declaration applies; the search and metric services declare their
scopes per gRPC service, with method overrides where one verb differs.

## The access policy document

Authorization is configuration, and it follows the platform's
configuration rules: a protobuf document, validated before it takes
effect, versioned by its commit when it travels the config lane, and
carrying **no secrets** — credentials appear only as SHA-256 digests.

```protobuf
package ai.protomolt.proto.authz.v1;

message AccessPolicy {
  repeated Principal principals = 1;  // named, non-empty, unique names
}

message Principal {
  string name = 1;                        // slug, unique in the policy
  repeated string credential_sha256 = 2;  // lowercase hex; several during rotation
  repeated string scopes = 3;             // from the closed vocabulary, unique
}
```

A presented credential is hashed and looked up; the match yields the
principal and its scopes. Several digests on one principal make
rotation-with-grace a property of the model rather than a feature: the
current and the outgoing credential resolve to the same authority
until the old digest is removed.

A policy is refused at load — naming the defect — when a principal
name is duplicated or not a slug, a digest is duplicated anywhere in
the document or is not 64 lowercase hex characters, a scope is outside
the vocabulary or duplicated on a principal, or a principal holds no
scopes. On the config lane the refusal keeps the previous policy live,
exactly as the trust-snapshot and postal mounts behave.

The document reaches the server two ways: a file named by
`PROTOMOLT_ACCESS_POLICY` (JSON or binary `AccessPolicy`), read at
startup, for standalone serving; and the config-lane subject
`access-policy` for platform deployments, verify-then-swap, so a
running fleet re-scopes without a restart.

## The operator credential

`PROTOMOLT_API_TOKEN` keeps its meaning: the process credential,
holding every scope, always. Mounting a policy adds narrower
principals; it never narrows the operator, because whoever can set the
process environment already owns the process, and because a policy
must not be able to revoke the only credential that could correct it.
A deployment that wants no unrestricted credential in circulation
treats the operator token as it treats a root password: set at
provisioning, stored in the secret manager, never distributed.

Callers therefore fall into exactly three cases: the operator token
(every scope), a credential whose digest a mounted policy names (that
principal's scopes), and everything else (`UNAUTHENTICATED`, as
today). Local process-boundary surfaces — the CLI and the stdio MCP
server — run with the operating-system user's authority and hold every
scope; the boundary there is process ownership, not a header.

## Enforcement

Resolution happens once per request (or once per MCP session, at
initialization), at the transport edge where the credential is
presented. The resolved caller travels explicitly — a `Caller` value
passed to the catalog, a gRPC `Context` key inside the serving roles —
never a thread-local guessed at later.

| Surface | Where |
|---|---|
| gRPC service | The token interceptor resolves the caller onto the call context; the per-method handler checks the action's scope before dispatch |
| REST gateway | The per-route token check resolves the caller; a missing scope is `403` with the same named refusal (`401` stays what it means: not authenticated) |
| MCP over HTTP | A session is bound to the principal that opened it at `initialize`; each later request is authenticated again, refused with HTTP 401 when its credential no longer resolves and with HTTP 403 when it resolves to a principal other than the session's (the operator token included), and otherwise runs with the scopes its credential resolves to at that moment, so a narrowed or widened policy applies from the next request; a `resources/list` or `resources/templates/list` cursor records the collections visible when it was issued and is refused with `-32602` when that set has changed; `tools/list` serves only tools whose scope the caller holds; `tools/call` refuses the rest by name. Resource collections declare their scope the same way actions do (`McpResources.requiredScope()`): `resources/list` and `resources/templates/list` serve only visible collections, and `resources/read` outside the scope is refused by name before any contents are produced, as JSON-RPC error `-32050` with a message starting `permission-denied:`; the refusal is decided from the URI namespace alone, so it reads no store and does not reveal whether the addressed resource exists — registry documents under `schema-read`, service profiles under `service-invoke`, delegation workers/tasks/transcripts under `worker-coordinate`. A collection declaring no scope is refused to scoped callers; only the workspace bootstrap, which describes the server and the caller's own tool inventory, stays behind authentication alone |
| Registry server | Route-table split before dispatch: reads, writes, and action execution each name their scope |
| Search and metric services | An identity interceptor beside the validating one, mounted only when the service is started with a resolver; a service without one stays an open, trusted-network surface, as today |
| Console sessions | A console login issues an HttpOnly session bound to a principal's scopes, never to the operator token, through the shared `ConsoleSessions` mechanism: serve's task console and the search console both use it, and a session retains the credential it presented so a console can hand it to guarded peers |
| Repository console sign-in | The repository host signs a browser in at an OpenID provider (authorization code with PKCE, `OidcConsoleSessions`); the session's principal and scopes are what introspecting the provider's access token answers, so the account bindings key on the same name a bearer token would carry. The session rides a Strict, HttpOnly cookie; the Connect gateway resolves it through the `RequestCallerResolver` seam beside the bearer rule and runs each call under the same context keys as the gRPC interceptor |
| Repository writes from a binding | An account binding may list `intake_writers`: intake owners (account, datasource, optional connector, create or update only) its principal saves as. The repository host gives that principal one writer credential under the `repo-account-bindings` issuer and one intake writer grant per owner, reconciled with the binding each time it changes, so a console session or an access-policy principal writes through the same grant check as any credential-bound caller. A principal's own credential from a caller store is never replaced. Without `intake_writers` the principal reads only |
| Repository administration (`RepositoryAdminService`) | Exposed on the repository host over gRPC and `/connect`. Process authority (`PROTOMOLT_API_TOKEN`) administers every account and credential issuer. Scoped principals must hold explicit administrative grants in `AccountBinding`: `admin_account_ids` (each required to appear in `account_ids`) gates account-scoped writer grant, operation outcome, and outbox summary RPCs, and `admin_credential_issuers` gates writer credential registration, listing, rotation, and revocation. Unprivileged readers, intake writers, and machine-to-machine writer credentials receive `PERMISSION_DENIED` |

The refusal is uniform everywhere: error code `permission-denied`,
gRPC `PERMISSION_DENIED`, HTTP `403`, message naming the principal,
the missing scope, and the operation —
`caller 'ci-reader' does not hold 'schema-write', which publish-config
requires`. The credential itself never appears in a refusal, a log
line, or an error detail; principals are named, credentials are not.

## The platform's roles

The document platform wires this layer through role selection, so a
node's security posture is one environment decision, not per-service
assembly:

- `PROTOMOLT_API_TOKEN` set makes the node guarded: the registry's
  HTTP surface and the search and metric gRPC servers all demand a
  credential, and the node's own outbound calls — remote-role
  channels, the boot publish of the platform contracts, the config
  lane's registry pulls — present the same token, so a split-role
  fleet stays whole when every node is guarded. Unset, the node is the
  open, trusted-network surface it always was.
- `PROTOMOLT_ACCESS_POLICY` names a policy file read at boot; the
  config-lane subject `access-policy` re-scopes a running node without
  a restart, behind the same verify-then-swap gate as every other
  mount, so a malformed document keeps the previous policy live. A
  guarded registry node publishes the `AccessPolicy` contract at boot
  beside the document model, which is what lets the config gate
  validate policy documents. A policy without the operator token
  refuses at boot, naming both variables.
- The intake role keeps its own account-bound resolver: tenancy and
  operator scoping stay separate layers, as below. The in-process
  channels between co-mounted roles stay inside the process trust
  boundary; the guard sits on the network edges.
- A guarded node's search console demands a browser login: a credential
  the policy names signs in and gets an HttpOnly session bound to that
  principal — never to the operator token, which does not log in. The
  console checks `search-query` itself before its in-process search
  bridge (that lane sits inside the trust boundary and cannot refuse
  for it) and presents the session's own credential to the guarded
  registry's actions route, which stays the authority over which
  operations the principal may run.

## External caller stores

The policy document's digest table is one resolver; the seam admits
two external stores beside it, composed first-match-wins behind the
policy, both mirroring the intake service's key stores and both
requiring the operator token (a store is a reason to be guarded, never
a substitute for it):

- **OIDC introspection** (`protomolt-authz`): a credential is an
  IdP-issued opaque token, asked about through RFC 7662. The principal
  name comes from the `username` claim (falling back to `sub`), the
  scopes from a `protomolt_scopes` claim (array or space-delimited),
  each from the closed vocabulary. Rotation, revocation, and expiry
  are the IdP's policy and take effect on the next call. An active
  token that names no principal, holds no scopes, or names a scope
  outside the vocabulary is a misconfigured grant and refuses loudly
  instead of authenticating; an unreachable or failing endpoint is a
  store failure, never a bad-credential verdict. Configuration:
  `PROTOMOLT_AUTHZ_OIDC_INTROSPECTION_URL` with
  `PROTOMOLT_AUTHZ_OIDC_CLIENT_ID` and
  `PROTOMOLT_AUTHZ_OIDC_CLIENT_SECRET`.
- **The JDBC caller store** (`protomolt-authz-jdbc`): for air-gapped
  deployments with no IdP, principals live in the operator's own
  PostgreSQL, keyed by the lowercase hex SHA-256 of the credential —
  raw material never lands in the table, so a dump authenticates
  nobody. Revocation is a timestamp, and two live rows resolving to
  the same principal IS the rotation-grace window. The store never
  mints the operator. Configuration:
  `PROTOMOLT_AUTHZ_KEYS_JDBC_URL` with `..._USERNAME` and
  `..._PASSWORD` (required by name, no localhost fallback — an
  authentication authority must point at the database you mean).

Both mount at the serve layer and on the document platform's guarded
nodes, where every surface this chapter guards — gRPC, REST, MCP, the
registry, search and metric services, console logins — resolves
IdP-issued and database-minted credentials exactly like policy
principals. The access-policy lane keeps re-scoping the digest half
live; the external stores are boot configuration.

## Per-scope budgets

A scope says what a principal may do; a budget says how much,
following the intake scope's per-key caps. The policy document
declares them per principal, per scope:

```protobuf
message ScopeBudget {
  string scope = 1;                // one the principal holds
  uint32 requests_per_minute = 2;  // 0 = unlimited
  uint64 max_payload_bytes = 3;    // 0 = uncapped
}
```

A budget naming a scope the principal does not hold, duplicated on a
principal, or capping nothing is refused at load by name. The limits
ride the resolved `Caller`, so every enforcement point that already
checks scopes — the action catalog behind gRPC, REST, MCP, and the
CLI; the scope interceptor on the search and metric services; the
registry's route table; the search console's login boundary — consults
the ledger where it already checks the scope, and a policy re-scoped on
the config lane re-budgets the same way. The operator is never
budgeted, and an unbudgeted scope is untouched.

The ledger is one per node, not one per surface: a budget a caller
could take again by switching transport would bound nothing. The node
builds a single `ScopeBudgets` and hands it to every enforcement point
it wires — the composer shares it as a node contribution, the registry
server takes the ledger of the catalog it mounts, and a forked catalog
keeps the ledger it forked from. Enforcement points constructed
without one keep a private ledger, which is correct only for a surface
that is the node's sole enforcement point.

Rate is a fixed one-minute window per principal and scope: admitted
requests count, refusals do not. Payload caps apply on surfaces that
know their request size (the catalog's JSON input, a gRPC request
message, an HTTP body's declared length). An oversize refusal
spends no rate, with one exception: the size of the catalog's JSON
input is known only once it has been read, and reading it can cost a
load of the stored transcript. So there the request counts first. A
JSON request over the cap costs one request of the rate, and when the
rate is used up, the answer is `resource-exhausted` and not
`request-too-large`. A compressed gRPC message is inflated at most one
byte past the cap, so its refusal names the cap ("more than N
bytes") rather than the message's full size. The message of a refusal names
the principal, the scope, and the limit, never a credential.

The two limits have different error codes, because only one of them passes:

| Limit | Error code | gRPC | Registry and workflow console HTTP | REST gateway |
|---|---|---|---|---|
| The rate is used up; the same request can be sent again later | `resource-exhausted` | `RESOURCE_EXHAUSTED` | 429 | 400 |
| The request is over the payload cap; it is refused every time | `request-too-large` | `RESOURCE_EXHAUSTED` | 413 | 413 |

gRPC has one status for both, as it has for a message over its own size limit.
On the catalog's gRPC service the trailer `protomolt-error` carries the error
code. The scope interceptor of the search and metric services sends no error
code, only the message, so the search console answers 429 for both.

## What this layer does not do

- **Scopes are not row-level security — the policy's metric access
  is.** A scope gates operations, not rows. The metric mapping's
  compile-time rewrite consumes the caller identity this layer
  establishes and its own `metric_access` section on the policy
  document: denied members disappear from descriptions and refuse
  queries (and caller CEL predicates referencing them) by name, and
  per-principal row filters (`equals`, `range`, `long_range`,
  `double_range`, and boolean `cel` predicates over the subject's
  rows) are validated against the mapping schema and ANDed into every
  reduction before aggregation, with invalid policy rules, rollup
  subjects, and the rebuild verb fail-closed for restricted principals
  — see [the metric mapping design](metric-mapping.md).
- **It does not issue credentials.** There is no token mint, no
  expiry, no JWT parsing. A credential is an opaque string whose
  digest a policy names; issuance and distribution belong to the
  operator or an external IdP. The resolver is a seam, and the same
  stores the intake service resolves keys against mount through it —
  see the external caller stores above.
- **It does not authenticate workers.** A delegation worker's id is an
  application-level claim inside an already-authorized coordinator
  stream; `worker-coordinate` gates who may open that stream, not
  which worker id it may assert.
- **MCP resources carry no per-account partitioning.** Resource reads
  are scope-checked like tool calls, but the underlying stores
  (registry, service profiles, delegation bridge) are node-global:
  a principal holding the collection's scope sees the whole
  collection, exactly as with the corresponding actions. Account
  boundaries inside a collection would be tenancy, below.
- **It is not tenancy.** The intake service's account-bound scope, with
  its per-account axes, stays exactly as it is; this vocabulary gates
  the operator-facing surfaces. Mapping external principals onto
  accounts remains the account service's `IdentityResolver` seam.
- **Masking still masks what it is asked to mask.** This layer lets a
  future policy derive the classes from the caller; the derivation
  rule itself is deliberately not designed here.

## The testing contract

The planned-work sentence is the contract: test every route and every
action against its required scope.

- An inventory test walks every registered action in every shipped
  catalog and asserts its declared scope is in the vocabulary — an
  action without one cannot land.
- A matrix test executes every catalog action as a principal holding
  everything except the required scope and asserts the named
  refusal arrives before the action runs; and as a principal holding
  only that scope, asserting the refusal does not.
- Route-level tests on each surface (the secured-serve pattern) pin
  the observable behavior: status codes, refusal text, no credential
  echo, `tools/list` filtering, and the unchanged open surfaces.
- Policy validation tests refuse each malformed-document case by
  name, and the config-lane test proves a refused policy keeps its
  predecessor live.

## Composable later, deliberately not in v1

- Signed scope assertions (a receipt-layer trust snapshot vouching for
  an external issuer's scope claims) — the verification machinery
  exists; binding it to call credentials is its own decision.
- The metric mapping's row-level rewrite, which starts from the
  `Caller` this layer establishes.
