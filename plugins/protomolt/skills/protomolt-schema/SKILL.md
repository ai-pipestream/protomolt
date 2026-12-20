---
name: protomolt-schema
description: Compile, introspect, validate, diff, compatibility-check, infer, and render Protobuf schemas with ProtoMolt MCP tools or protomolt-cli. Use when working with .proto files, FileDescriptorSet payloads, message validation rules, JSON Schema or prompt generation, and backward or forward schema compatibility checks.
---

# ProtoMolt Schema Compilation, Validation, and Compatibility

Every schema-consuming verb in ProtoMolt accepts a `schema` object in **exactly one** of three forms:

1. `{"type": "fully.qualified.Message"}`: resolved from the host's mounted descriptor registry.
2. `{"sources": {"path/file.proto": "syntax = \"proto3\"; ..."}, "root": "optional/root.proto"}`: compiled inline in-process with option extensions preserved.
3. `{"descriptorSetBase64": "<base64 FileDescriptorSet>"}`: binary descriptor set returned by `compile`, `reflect`, `gather-git`, or `infer-schema`.

Supplying zero or multiple forms in one `schema` object returns `invalid-input` with pointer `/schema`.

## Executable Examples

All `arguments` objects below work identically through MCP `tools/call`, `POST /protomolt/actions/{name}`, and `protomolt-cli <name> '<arguments>'`.

### 1. Compile inline `.proto` sources (`compile`)

Returns `ok: true`, compiled file names, and a `descriptorSetBase64` artifact ready for downstream verbs (`ok: false` with compiler diagnostics when sources fail to compile):

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 201,
  "method": "tools/call",
  "params": {
    "name": "compile",
    "arguments": {
      "sources": {
        "catalog/v1/item.proto": "syntax = \"proto3\"; package catalog.v1; message Item { string sku = 1; string title = 2; int64 price_cents = 3; }"
      }
    }
  }
}
```

### 2. Ground exact message, enum, and service names (`list-types`)

Run `list-types` before constructing payloads so field names, numbers, labels, and full type names come directly from descriptors:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 202,
  "method": "tools/call",
  "params": {
    "name": "list-types",
    "arguments": {
      "schema": {
        "sources": {
          "catalog/v1/item.proto": "syntax = \"proto3\"; package catalog.v1; message Item { string sku = 1; string title = 2; int64 price_cents = 3; } service CatalogService { rpc GetItem(Item) returns (Item); }"
        }
      }
    }
  }
}
```

### 3. Validate a proto3 JSON message (`validate-message`)

Parses the candidate strictly as proto3 JSON for the target descriptor and checks declared validation constraints (`ai.protomolt.proto.validate.v1`, `buf.validate`, and `google.api.field_behavior`):

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 203,
  "method": "tools/call",
  "params": {
    "name": "validate-message",
    "arguments": {
      "schema": {
        "sources": {
          "catalog/v1/item.proto": "syntax = \"proto3\"; package catalog.v1; message Item { string sku = 1; string title = 2; int64 price_cents = 3; }"
        }
      },
      "type": "catalog.v1.Item",
      "message": {
        "sku": "SKU-100",
        "title": "Field Notebook",
        "priceCents": "1499"
      }
    }
  }
}
```

### 4. Gate schema evolution across wire and JSON rules (`check-compat`)

Compares `old` and `new` schemas under a compatibility mode (`COMPATIBILITY_MODE_BACKWARD` by default) and optionally enforces canonical proto3 JSON and generated-source rules:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 204,
  "method": "tools/call",
  "params": {
    "name": "check-compat",
    "arguments": {
      "old": {
        "sources": {
          "catalog/v1/item.proto": "syntax = \"proto3\"; package catalog.v1; message Item { string sku = 1; string title = 2; }"
        }
      },
      "new": {
        "sources": {
          "catalog/v1/item.proto": "syntax = \"proto3\"; package catalog.v1; message Item { string sku = 1; string title = 2; int64 price_cents = 3; }"
        }
      },
      "mode": "COMPATIBILITY_MODE_BACKWARD",
      "includeJsonRules": true
    }
  }
}
```

### 5. Render JSON Schema 2020-12 from descriptors (`render-json-schema`)

Translates the message descriptor and its supported validation annotations into a draft 2020-12 JSON Schema document (use `render-prompt`, `render-index-mappings`, `extract-metadata`, or `emit-okf` for LLM instructions, search mappings, metadata bags, or OKF bundles):

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 205,
  "method": "tools/call",
  "params": {
    "name": "render-json-schema",
    "arguments": {
      "schema": {
        "sources": {
          "catalog/v1/item.proto": "syntax = \"proto3\"; package catalog.v1; message Item { string sku = 1; string title = 2; int64 price_cents = 3; }"
        }
      },
      "type": "catalog.v1.Item"
    }
  }
}
```

### 6. Infer a `.proto` contract from JSON samples (`infer-schema`)

Synthesizes registrable `.proto` source and a linked `descriptorSetBase64` from sample JSON documents while preserving original keys via `json_name`:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 206,
  "method": "tools/call",
  "params": {
    "name": "infer-schema",
    "arguments": {
      "name": "catalog.v1.SampleItem",
      "samples": [
        {
          "sku": "SKU-100",
          "title": "Field Notebook",
          "tags": [
            "paper",
            "grid"
          ],
          "price_cents": 1499
        }
      ]
    }
  }
}
```

## Documentation

- [Descriptor sources (`docs/core/descriptor-sources.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/core/descriptor-sources.md): descriptor loading, linking, and hygiene checks.
- [Gathering proto sources (`docs/acquire/gathering.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/acquire/gathering.md): filesystem, JAR, Git (`gather-git`), and Maven acquisition.
- [Validation (`docs/transform/validation.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/validation.md): rule dialects, protovalidate conformance, and runtime enforcement.
- [Compatibility checking (`docs/schema/compatibility.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/schema/compatibility.md): wire, JSON, and source compatibility plus release baselines.
- [JSON Schema generation (`docs/schema/json-schema.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/schema/json-schema.md): draft 2020-12 rendering rules.
- [Schema metadata (`docs/schema/metadata.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/schema/metadata.md): ownership, sensitivity annotations, and `extract-metadata`.
- [Registry (`docs/schema/registry.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/schema/registry.md): Git-backed schema registry, compatibility gates, and federation.
