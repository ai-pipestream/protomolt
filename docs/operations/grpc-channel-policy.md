# Outbound gRPC channel policy

`protomolt-grpc-channel-policy` provides the host-owned guardrail shared by outbound gRPC
actions, pipeline transports, and HTTP(S) schema-gathering and registry clients.
`ChannelFactory.standard(policy)` validates a gRPC target before schema or network work,
enforces plaintext/TLS and deadline limits, caps message sizes, checks every address it
connects to, and leases a bounded channel slot until shutdown. `OutboundHttpClient` applies
the same `OutboundChannelPolicy` target, resolved-address, redirect, deadline, payload, and
concurrency rules to Git, Maven, Confluent, and Apicurio outbound traffic. Target validation
is syntactic and does not perform DNS resolution; the address rule below runs again on every
resolution.

## Address rule

The policy refuses loopback (`127.0.0.0/8`, `::1`), link-local (`169.254.0.0/16`, which holds
the `169.254.169.254` cloud metadata address, and `fe80::/10`), private (`10.0.0.0/8`,
`172.16.0.0/12`, `192.168.0.0/16` and the deprecated site-local `fec0::/10`), shared
carrier-grade NAT (`100.64.0.0/10`, which some clouds use for metadata and which Tailscale
numbers tailnets from), unique-local (`fc00::/7`), multicast, reserved (`240.0.0.0/4`, which
holds the broadcast address) and unspecified (`0.0.0.0/8`, `::`) addresses unless an allowed
CIDR covers them. Every other address is admitted.

IPv4-mapped (`::ffff:127.0.0.1`) and IPv4-compatible IPv6 addresses are judged as the IPv4
address they carry, so only an IPv4 CIDR admits them. A NAT64 (`64:ff9b::/96`) or 6to4
(`2002::/16`) address is judged by the IPv4 address it translates to: `64:ff9b::7f00:1` is
refused as loopback, while a DNS64 answer for a public host passes. Only an IPv6 CIDR that
covers such an address as written admits it, so an IPv4 allowance never opens a translated
path. The local-use NAT64 prefix `64:ff9b:1::/48` is refused as private.

- An IP literal target (`10.0.0.5:443`, `ipv4:127.0.0.1:9090`, `[::1]:443`) is checked by
  `validateTarget`, before any channel opens.
- A host name is checked when it resolves. `open` hands the opener a `protomolt-outbound://`
  target whose name resolver wraps DNS and filters the answer on every result, including the
  re-resolution gRPC runs after a lost connection or an idle period, so a name whose answer
  changes from a public address to `127.0.0.1` is refused on the next connect. Refused
  addresses are dropped and the call uses the rest; when none survive, the call fails
  `UNAVAILABLE` with an error naming the target and the refused address classes, never the
  addresses or credentials, and nothing falls back to another resolver.
- When the JVM routes gRPC or `OutboundHttpClient` HTTP(S) traffic through an HTTP CONNECT proxy
  (`-Dhttps.proxyHost`, `-Dhttp.proxyHost`, an explicit `Proxy`, or a channel `ProxyDetector`
  returning `HttpConnectProxiedSocketAddress`), proxying stays off (fail-closed) by default: the
  proxy's resolved IP address must be explicitly covered by an allowed CIDR in
  `OutboundAddressRule` (`PROTOMOLT_GRPC_ALLOWED_CIDRS` / `--grpc-allowed-cidrs`), even when the
  proxy IP is a public IPv4 or IPv6 address (`proxy address not in allowed outbound CIDRs`, or
  `proxy <class>` such as `proxy loopback` / `proxy private` for special-use proxy IPs). Once the
  proxy endpoint is covered by an allowed CIDR, any pre-resolved target IP address or canonical
  IP literal target host must still pass the address rule (`proxied target <class>` or
  `target IP literal <class>`), so `CONNECT` to `169.254.169.254` or `10.0.0.1` through an
  admitted proxy still fails closed unless a CIDR covers the target too. RFC 6761 `localhost` and
  `*.localhost` target names (case-insensitive, with or without a trailing dot) are refused as
  `proxied target loopback` unless both `127.0.0.1` and `::1` are admitted by the address rule.
  Other unambiguous DNS target host names delegate DNS resolution to the operator-admitted proxy.
- Any address the policy still cannot inspect (such as an unresolved direct address, a non-IP
  socket address, a non-HTTP-CONNECT `ProxiedSocketAddress`, an unresolved proxy endpoint, or a
  non-canonical unresolved host string) is refused `UNAVAILABLE` whatever CIDRs are allowed,
  without offering a CIDR hint.
- gRPC's DNS resolver caches a successful answer for the JVM's `networkaddress.cache.ttl`
  (30 seconds by default). A channel whose every address was refused stays `UNAVAILABLE` at
  least that long, and a long-lived channel may not look again until it next leaves idle;
  the per-call channels the actions open each start a new resolver.

Openers must build their channel with `ManagedChannelBuilder.forTarget` or an equivalent that
uses the default name resolver registry, and must not parse the target string.

```java
OutboundChannelPolicy local = OutboundChannelPolicy.builder()
        .allowCidr("127.0.0.0/8")
        .allowCidr("::1/128")
        .allowanceSetting("--grpc-allowed-cidrs")   // named in refusals
        .build();
```

A CIDR's host bits below the prefix must be zero (`10.0.0.1/8` is refused), and an IPv4-mapped
IPv6 range is refused in favour of the IPv4 range it carries.

## Configuration

Every call on a policy channel carries the policy's message limits, 4 MiB in each direction by
default (`maxInboundMessageBytes`, `maxOutboundMessageBytes`). A caller can lower them through
`CallOptions` but cannot raise them. An oversized response fails the call with
`RESOURCE_EXHAUSTED`. An oversized request whose marshaller reports its length, which every
protobuf request does, is refused with `RESOURCE_EXHAUSTED` naming both sizes before any of it
is framed or sent.

```java
OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
        .allowedSchemes(Set.of("dns"))
        .allowedHosts(Set.of("*.internal.example"))
        .allowedPorts(Set.of(443))
        .allowPlaintext(false)
        .maxDeadline(Duration.ofSeconds(20))
        .maxActiveChannels(32)
        .maxInboundMessageBytes(8 * 1024 * 1024)
        .maxOutboundMessageBytes(1024 * 1024)
        .build();

ChannelFactory channels = ChannelFactory.standard(policy);
```

Pass that factory to `ServiceWorkspaceActions.register`, `GrpcInvokeAction`, and
`ReflectAction`, or pass the policy to `WorkflowRunner` and the policy-aware
`ProtoMoltCatalog.full` overload. `OutboundChannelPolicy.defaults()` and the `standard()`
factories admit DNS/IP targets with any host and port, either transport, a 60-second maximum
deadline, 4 MiB messages and 64 active channels, and apply the address rule with no CIDR
allowance.

`protomolt-serve` builds one policy per process and shares it with catalog actions and the workflow
job worker. The policy can be configured with command-line options or matching environment
variables (`PROTOMOLT_GRPC_ALLOWED_SCHEMES`, `PROTOMOLT_GRPC_ALLOWED_HOSTS`,
`PROTOMOLT_GRPC_ALLOWED_PORTS`, `PROTOMOLT_GRPC_ALLOWED_CIDRS`, `PROTOMOLT_GRPC_ALLOW_PLAINTEXT`,
`PROTOMOLT_GRPC_ALLOW_TLS`, `PROTOMOLT_GRPC_MAX_DEADLINE_MS`,
`PROTOMOLT_GRPC_MAX_ACTIVE_CHANNELS`, `PROTOMOLT_GRPC_MAX_INBOUND_MESSAGE_BYTES`, and
`PROTOMOLT_GRPC_MAX_OUTBOUND_MESSAGE_BYTES`). Allowlist values are comma-separated; booleans must be
`true` or `false`. Invalid values fail startup before any server is opened.

`--grpc-allowed-cidrs` has no built-in value: unset or empty, serve admits no special-use
range, and every address refusal names the flag and the variable. The startup banner prints
the allowed ranges. A local server that calls services on the same machine passes
`--grpc-allowed-cidrs 127.0.0.0/8,::1/128`, as `scripts/protomolt-serve.sh`, the root
`docker-compose.yml` and the documented `--demo` commands do; the starter Compose files allow
Docker's default address pools for their own services.

`protomolt-mcp`, the local ACP agent, `protomolt-cli` and the document platform's jobs worker
read the same `PROTOMOLT_GRPC_ALLOWED_CIDRS` through `OutboundAllowedCidrs`, and the first two
also take `--grpc-allowed-cidrs`, which replaces the variable. None has a built-in range.

The composer's remote role targets, `DOCUMENT_PLATFORM_REFLECTED_SCHEMA_TARGETS`, the ACP
`--remote-target`, the `grpc-invoke` module's `PROTOMOLT_GRPC_TARGET`, registry federation
(`RegistryModule` / `RegistryFederation`), Kafka serde registry lookups (`ProtoMoltSerdeConfig`,
overridable per serde via `protomolt.outbound.allowed.cidrs`), and the Apicurio CDI producer
(`ProtoToolsApicurioConfig`, overridable via `protomolt.apicurio.allowed-cidrs`) also use this
variable. Set it in the dialing process to admit the private subnet or loopback address of the
configured peer.

## Pipelines and schema gathering

- **Pipelines:** `DynamicPipelineTransport.policyBacked(...)` and
  `ServiceProfilePipelineTransport` open every outbound step channel through
  `OutboundChannelPolicy`, enforcing scheme, host, port, plaintext/TLS toggles, per-resolution
  address filtering, deadline ceilings, request and response byte caps (`RESOURCE_EXHAUSTED`),
  and active-channel leases. The `DynamicPipelineTransport(ChannelResolver)` constructor remains
  available as an explicit in-process/unit-test seam.
- **Git gathering and federation:** `GitProtoGatherer`, `GatherGitAction` (`gather-git`), and
  `RegistryFederation` (`registry-remotes` / `registry-sync`) route HTTP(S) remotes through
  `OutboundHttpClient` and refuse `file://`, `ssh://`, `git://`, and SCP-style remotes by
  default (`allowScheme("file")` opts in to local filesystem repositories with empty authority).
- **Maven gathering:** `MavenProtoGatherer` registers only a policy-backed Maven Resolver
  `TransporterFactory` over `OutboundHttpClient`, refusing unallowed schemes, hosts, ports,
  private/loopback/link-local resolved addresses, redirects to unadmitted targets, oversized
  artifacts, and embedded userinfo with no fallback to unguarded HTTP transports. Local
  `file:` repositories, including ones declared inside fetched POMs, need
  `allowLocalFileRepositories(true)` or a policy that allows the `file` scheme; the local
  repository cache location does not admit them.

### Transfer budget

Git packs, loose objects and ref advertisements, and Maven POMs and jars are transfers, not
messages. `OutboundHttpClient.executeTransfer` streams their bodies to the destination (JGit's
pack parser, Maven Resolver's file writer) with a running byte count, so a transfer is never
held in memory whole and is not bounded by the gRPC message cap or deadline. It has its own
budget, `OutboundTransferLimits`:

| Variable | Default | Bounds |
|---|---|---|
| `PROTOMOLT_OUTBOUND_TRANSFER_MAX_BYTES` | 2 GiB | the body of one transfer |
| `PROTOMOLT_OUTBOUND_TRANSFER_IDLE_TIMEOUT_MS` | 60 s | connecting, and every single read |
| `PROTOMOLT_OUTBOUND_TRANSFER_DEADLINE_MS` | 30 min | one transfer from connect to its last byte |

Every other rule still applies to a transfer and to each of its redirect hops: scheme, host,
port, TLS, the address rule with its CIDR allowance, proxy admission, and the active-channel
budget (a transfer holds its slot until the body is read or closed). A response outside 2xx
(an error page, a redirect that is not followed) is a message again and is read whole under
`PROTOMOLT_GRPC_MAX_INBOUND_MESSAGE_BYTES`. `GitProtoGatherer.Builder.transferLimits`,
`MavenProtoGatherer.Builder.transferLimits` and `OutboundJGitTransport(client, limits)` take an
explicit budget; without one they read the three variables.

### JVM proxy settings

`OutboundHttpClient` honors `ProxySelector.getDefault()`, which reads `http.proxyHost`,
`https.proxyHost` and `http.nonProxyHosts`. The Confluent and Apicurio registry clients used
the JDK `HttpClient` and a Vert.x adapter before they moved to `OutboundHttpClient`, and both
ignored those JVM properties. A deployment that sets proxy properties for other traffic and
reaches its registry directly must now list the registry in `http.nonProxyHosts`; otherwise
the request goes to the proxy, and the proxy is refused unless a CIDR allowance covers its
address ("proxy address not in allowed outbound CIDRs"). This fails closed: no request bypasses
the policy.
- **Confluent and Apicurio registry clients:** `ConfluentSchemaPublisher`,
  `ConfluentSchemaRegistryLoader`, `ConfluentDescriptorSource`, `ApicurioSchemaPublisher`, and
  `ApicurioDescriptorLoader` execute HTTP(S) requests over IP-pinned sockets validated by
  `OutboundHttpClient`, re-validating every redirect hop against the policy and stripping
  credential headers across origins.

Credential, trust, and client-certificate references are opaque to the policy. The service
workspace resolves them through host resolvers
([service workspace](../surface/service-workspace.md)) and passes finished TLS
`ChannelCredentials` to `ChannelFactory.open(target, credentials)`, which opens the channel
under the same target validation and channel lease. Secret values are kept out of profiles and
logs. Custom factories remain a compatibility seam and are not
automatically bounded; migrate them to the policy-aware factory when outbound traffic is in
scope.

## Confluence and Microsoft Graph

By default, `ConfluenceClient`, `GraphClient` and `GraphAuth` build an
`OutboundHttpClient` with `OutboundAllowedCidrs.policyFromEnvironment()`.
Set `PROTOMOLT_GRPC_ALLOWED_CIDRS` in the connector process to admit a
special-use address, including one returned by DNS. Hosts can instead pass
an `OutboundHttpClient` with their own policy. The default request and
response limits are 4 MiB each, including attachments, file transfers,
OAuth responses and operation monitors.

Allowing an address does not authorize sending credentials to it. Confluence
Basic authentication stays on the tenant origin, including pagination and
attachment downloads. Graph bearer tokens stay on the configured Graph
origin. Both clients reject cross-origin page links, comparing scheme, host
and effective port. Entra forms go only to the configured authority. These
clients do not follow HTTP redirects. Graph polls async operation locations
without a bearer token, even on the Graph origin, and applies the same
outbound policy to each poll.
