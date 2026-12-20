---
name: protomolt-mcp
description: Connect to and operate a ProtoMolt MCP server over stdio or streamable HTTP. Use when discovering live tools and catalog fingerprints via protomolt://workspace, browsing registry or service resources, registering or invoking gRPC service workspaces, or querying delegation workers and transcripts.
---

# ProtoMolt MCP Discovery and Service Workspaces

ProtoMolt exposes its action catalog to AI agents over the Model Context Protocol (MCP) as a JSON edge adapter generated from Protobuf descriptors. Services inside ProtoMolt communicate in binary Protobuf over gRPC; JSON is used strictly at outward-facing MCP, ACP, REST, and CLI boundaries.

## Connecting to ProtoMolt

- **Streamable HTTP (`protomolt-serve`):** Mounts `/mcp` next to gRPC and REST with the full action catalog and live delegation coordinator.
  ```shell
  claude mcp add --transport http protomolt http://127.0.0.1:8080/mcp
  ```
- **Local stdio (`protomolt-mcp`):** Runs the standalone host-independent catalog over newline-delimited JSON-RPC 2.0.
  ```shell
  ./gradlew :protomolt-mcp:installDist
  claude mcp add protomolt -- surface/mcp/build/install/protomolt-mcp/bin/protomolt-mcp \
    --registry-git /srv/schemas.git \
    --service-workspace /srv/protomolt-services \
    --workflow-workspace /srv/protomolt-workflows
  ```
- **CLI parity (`protomolt-cli`):** Every MCP tool name accepts the exact same JSON argument object on the command line via `protomolt-cli <verb> '<json>'`.
- **Outbound gRPC policy:** `reflect`, `grpc-invoke`, `service-*`, and live workflow steps refuse loopback and private addresses unless explicitly permitted with `--grpc-allowed-cidrs` or `PROTOMOLT_GRPC_ALLOWED_CIDRS` (for local development: `127.0.0.0/8,::1/128`).

## Bootstrap and Resource Discovery

Always read `protomolt://workspace` or inspect `_meta` on `tools/list` first to confirm the server identity, catalog SHA-256 fingerprint, and live tool roster without guessing names.

### List live MCP tools

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 101,
  "method": "tools/list",
  "params": {}
}
```

### Read the workspace bootstrap resource

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 102,
  "method": "resources/read",
  "params": {
    "uri": "protomolt://workspace"
  }
}
```

### List mounted MCP resources

When `--registry-git` or `--service-workspace` is mounted, registry subjects and persisted service profiles appear alongside `protomolt://workspace` and the delegation resources:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 103,
  "method": "resources/list",
  "params": {}
}
```

### List URI templates for deep resource reads

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 104,
  "method": "resources/templates/list",
  "params": {}
}
```

## Service Workspaces and Delegation State

For durable gRPC operation across sessions, prefer `service-register` -> `service-inspect` -> `service-invoke` (and `service-refresh` when upstream schemas change) over repeating raw `reflect` + `grpc-invoke` calls. When reflection is disabled on an upstream server, load `.proto` sources with `gather-git` or `compile` and generate native clients in eight languages with `generate-stubs`.

### List persisted gRPC service profiles

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 105,
  "method": "tools/call",
  "params": {
    "name": "service-list",
    "arguments": {}
  }
}
```

### List delegation workers on a serve node

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 106,
  "method": "tools/call",
  "params": {
    "name": "delegation-worker-list",
    "arguments": {}
  }
}
```

## Documentation

- [MCP server (`docs/surface/mcp.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/surface/mcp.md): transports, session headers, resources, and the gRPC agent workflow.
- [Actions (`docs/surface/actions.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/surface/actions.md): complete verb catalog, error codes, and authorization scopes.
- [Service workspaces (`docs/surface/service-workspace.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/surface/service-workspace.md): durable service profiles and pinned descriptor artifacts.
- [Command line (`docs/apps/cli.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/apps/cli.md): running the same catalog verbs from a shell.
- [Outbound gRPC policy (`docs/operations/grpc-channel-policy.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/operations/grpc-channel-policy.md): CIDR allowances, TLS, deadlines, and concurrency limits.
- [Agent delegation (`docs/transform/delegation.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/delegation.md): coordinator and worker lifecycle on `protomolt-serve`.
- [Generated action inventory (`docs/generated/action-inventory.json`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/generated/action-inventory.json): canonical action names across default, standalone MCP, and full catalogs.
