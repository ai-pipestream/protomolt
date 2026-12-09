# gRPC service workspaces

A service workspace gives a live gRPC endpoint a stable identity. ProtoMolt
reflects the endpoint once, persists its service profile, and stores its
descriptor set in the schema registry,
and exposes bounded service and method contracts to MCP clients. An agent can
inspect the service again after either process restarts without carrying a
large base64 descriptor through model context.

## Configure storage

Both runnable servers accept the same option:

```shell
protomolt-serve --service-workspace /srv/protomolt-services
protomolt-mcp --service-workspace /srv/protomolt-services
```

Set `PROTOMOLT_SERVICE_WORKSPACE` instead when the host supplies configuration
through the environment. The directory is created on first use. Profiles are
stored as binary protobuf messages under `profiles/`. When `--registry-git` is
configured, reflected descriptor sets are stored under `descriptors/sha256/`
in that Git repository. Existing artifacts under the service workspace are
migrated into the registry when first read. A standalone service workspace
without a registry retains the legacy artifact store for compatibility.
Profile replacements are atomic.

Without configured storage, `service-register`, `service-list`,
`service-inspect`, `service-refresh`, and `service-invoke` stay discoverable
but return the
structured `unavailable` error and the required launcher option.

## Register a reflected service

This example registers a plaintext development endpoint through the REST
surface. The same JSON is the `service-register` MCP tool input.

```shell
curl -sS -H 'content-type: application/json' \
  -d '{
    "profile": {
      "name": "orders-local",
      "description": "Local order service",
      "endpoints": [{
        "name": "local",
        "host": "127.0.0.1",
        "port": 50051,
        "transport": "TRANSPORT_PLAINTEXT"
      }]
    },
    "endpoint": "local",
    "deadlineMs": 5000
  }' \
  http://localhost:8080/grpc-json/ProtoMoltService/ServiceRegister
```

Registration validates the profile before opening the network connection,
uses gRPC server reflection, fingerprints the returned `FileDescriptorSet`,
and stores it as a content-addressed registry artifact. The response includes service
and method summaries but never the descriptor bytes.

Every service workspace connection goes through the host's
[outbound gRPC channel policy](../operations/grpc-channel-policy.md). It refuses
loopback, private, link-local, shared (`100.64.0.0/10`, tailnets included),
unique-local, multicast, reserved and unspecified addresses unless an allowed
CIDR covers them, both when the endpoint host is an
IP literal and for every address a host name resolves to, on the first connect
and on every later re-resolution. When outbound gRPC routes through an HTTP
CONNECT proxy, the proxy's resolved IP address must be explicitly covered by an
allowed CIDR (even when public), any resolved or IP-literal target must pass the
same CIDR rule, and `localhost`/`*.localhost` target names require both IPv4 and
IPv6 loopback CIDRs before general DNS resolution is delegated to the admitted
proxy. The example endpoint is loopback, so start
`protomolt-serve` with `--grpc-allowed-cidrs 127.0.0.0/8,::1/128` (or
`PROTOMOLT_GRPC_ALLOWED_CIDRS`) to register it; without that the call fails
with an error that names the endpoint, the refused address class and the
setting. `protomolt-mcp` takes the same flag and variable.

ProtoMolt tries the stable `grpc.reflection.v1` protocol first. It falls back
to `grpc.reflection.v1alpha` only when the endpoint reports that the stable
protocol is unimplemented. Both attempts share the caller's reflection
deadline.

Profile names and endpoint names are stable identifiers. Each endpoint makes
the transport explicit and separates `host` from `port`. TLS uses the JDK's
normal trust configuration when no custom reference is present. Credential,
custom-trust, and client-certificate fields contain only opaque host references,
never secrets.

A host supplies `EnvProfileCredentialResolver` to
`ServiceWorkspaceActions.register` or `ProtoMoltCatalog`. Each allowed binding
pins the profile name, endpoint name, host, port, transport, and `env:`
reference; changing any of them requires a new host-approved binding. The
resolver reuses the inference SPI's environment resolver and bearer validation.
Without a host resolver, or when the referenced environment variable is unset,
empty, or invalid, `credential_ref` fails closed with `credential-unavailable`
before a channel opens.

Custom trust and client-certificate references need a TLS endpoint and a host
TLS resolver; otherwise every path refuses them with `unsupported-transport`
before a channel opens. `FileProfileTlsResolver` is the bundled one.
`protomolt-serve`, `protomolt-mcp`, `DocumentPlatform`, and the standalone parse
coordinator (`ParseCoordinatorMain`) mount it from a `ProfileTlsConfig` file
(`.json`, `.binpb`, or `.pb`) when `--profile-tls-config <path>` or
`PROTOMOLT_PROFILE_TLS_CONFIG` is set:

```shell
protomolt-serve --service-workspace /srv/protomolt-services \
  --profile-tls-config /etc/protomolt/profile-tls.json
protomolt-mcp --service-workspace /srv/protomolt-services \
  --profile-tls-config /etc/protomolt/profile-tls.json
```

`DocumentPlatform` and `ParseCoordinatorMain` resolve parser service profiles
(`DOCUMENT_PLATFORM_PARSE_PROFILES` + `DOCUMENT_PLATFORM_PARSE_PROFILE_ENDPOINT`)
through the same `PROTOMOLT_PROFILE_TLS_CONFIG` document (and
`--profile-tls-config <path>` on `ParseCoordinatorMain`) eagerly at coordinator
startup, so missing or malformed PEM material fails boot before any parse
request runs.

Relative PEM paths in `trust_bundles` and `client_certificates` resolve against
`root_directory` when declared, or against the configuration file's parent
directory otherwise. In `protomolt-serve`, the mounted TLS resolver composes
through `ProfileCredentialResolver.withTls` alongside bearer bindings such as
the correction starter, so bearer-authenticated profiles and mTLS profiles run
together on the same server.

Each binding pins the profile name, endpoint name, host, port, `trust_ref`, and
`client_certificate_ref`. The host maps each trust reference to a PEM bundle of
CA certificates, which replaces the JDK roots for that endpoint, and each
client-certificate reference to a PEM certificate chain (leaf first) and an
unencrypted PKCS#8 PEM key. Every PEM file is bounded at 1 MiB
(`FileProfileTlsResolver.DEFAULT_MAX_PEM_BYTES`) before parsing; oversized
files fail closed with `credential-unavailable`. Resolved trust/key managers
and `ChannelCredentials` are cached by `(realPath, fileKey, mtime, size)`, and
`ChannelFactory.pooled` reuses healthy TLS channels across calls while still
enforcing `OutboundChannelPolicy` active-channel leases per invocation. When a
mounted PEM file changes on disk, the next resolution rebuilds the TLS
credentials and evicts the pooled channel for the rotated credentials so the
next call dials with the new material; server shutdown closes all pooled
channels. An unapproved endpoint, an unknown reference, or a file that is
missing, oversized, or does not parse fails with `credential-unavailable`
before a channel opens; the refusal names neither the files nor their contents.
Registration, refresh, inspection, `service-invoke`, and the reflected verbs
all present the same material. A channel factory that cannot carry TLS channel
credentials refuses instead of opening a default channel.

Registration, refresh, unary and server-streaming `service-invoke`, and the
reflected verbs attach the bearer token through gRPC `CallCredentials`, which
re-resolves the reference on every call, so rotated material is picked up and
nothing is cached on a channel. A server that rejects the token fails the call
with `UNAUTHENTICATED`; there is no anonymous fallback. Authenticated calls
surface only the upstream status code — descriptions, causes, and trailers are
withheld because an endpoint can echo the presented credential or client
identity in its refusal —
while unauthenticated calls keep their diagnostics. Credential values never
appear in profiles, descriptor artifacts, replies, or errors — only the opaque
reference does.

## Inspect and refresh

List and inspect profiles without contacting their targets:

```json
{}
```

is the `service-list` input. To filter by name:

```json
{"name": "orders-local"}
```

is the `service-inspect` input. Inspection returns the persisted connection
profile plus each reflected method's fully qualified name, streaming flags,
input and output types, and top-level field shapes. It still never contacts the
target, but it resolves each endpoint's credential reference locally, so a
profile whose reference no longer resolves fails inspection with
`credential-unavailable` instead of describing a service the next call cannot
reach.

Refresh only when the deployed schema may have changed:

```json
{"name": "orders-local", "endpoint": "local", "deadlineMs": 5000}
```

`service-refresh` re-runs reflection, advances the stored schema identity, and
returns `changed: true` only when the descriptor fingerprint differs.

## Invoke a registered service

Use the profile identity after registration. The target, TLS mode, and pinned
descriptor are resolved inside ProtoMolt:

```json
{
  "name": "orders-local",
  "method": "orders.v1.Orders/GetOrder",
  "request": {"id": "order-123"},
  "endpoint": "local",
  "deadlineMs": 5000
}
```

This is the `service-invoke` input. The descriptor set is never part of the MCP
or REST request. ProtoMolt verifies the registry artifact against the profile's
SHA-256 fingerprint before parsing the request or opening a channel. The action
supports unary and server-streaming methods and makes one attempt. A configured
method deadline is enforced as a ceiling. Methods marked as requiring approval
are refused because a tool call cannot approve itself.

## MCP resources

Once a workspace is configured, service contracts are available as JSON MCP
resources in addition to tools:

| URI | Contents |
|---|---|
| `protomolt://services` | All registered identities and schema fingerprints |
| `protomolt://services/{profile}` | One profile and all reflected service/method contracts |
| `protomolt://services/{profile}/methods/{full-method}` | One method contract |

Profile and method path segments are URL-encoded. Resources and inspection
responses deliberately omit raw descriptor bytes and credential material.
Resource discovery lists the root and profile URIs only; read a profile to
discover its exact method names, then address an individual method URI.

The intended agent loop is `service-register` once, inspect the stored method
contract, invoke the exact method with `service-invoke`, verify its status, and
refresh only on an explicit schema-change boundary. Use raw `reflect` for
short-lived exploration and `grpc-invoke` for unregistered targets.

## Current boundary

Reflection-enabled services can be registered and invoked. Registry subjects
and uploaded descriptor sources are represented in the profile contract but
are not yet registration inputs. Service profiles also carry health-probe and
per-method operational policy fields. Invocation enforces approval and deadline
policy. Automatic retries and health probes are not executed yet.

Descriptor artifacts are immutable and saved before the profile that points to
them, so a process failure cannot create a profile with a missing artifact. A
failure between those writes can leave an unreferenced artifact. Registry
maintenance may remove unreferenced artifacts later.

See the [gRPC workflow workbench plan](../transform/workflows.md) for the
workflow, run-evidence, structured-inference, and standalone-application phases.
