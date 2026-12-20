---
name: protomolt-workflow
description: Suggest step mappings, statically check, compile, record, replay, promote, and verify descriptor-grounded gRPC workflows and signed work records through ProtoMolt MCP tools or protomolt-cli. Use when composing multi-step gRPC workflows or verifying run evidence and receipts.
---

# ProtoMolt Workflows, Runs, and Signed Work Records

ProtoMolt workflows compose unary gRPC calls (and optional descriptor-validated structured-generation steps) where every method, field mapping, boolean CEL `when` gate, and deadline is statically verified against Protobuf descriptors before execution.

## Safe Authoring Lifecycle

Follow the workbench sequence advertised by `protomolt-mcp`:

1. **Ground schemas:** Reflect or load service descriptors (`service-inspect`, `reflect`, `compile`, or `list-types`).
2. **Propose candidate rules (`suggest-mappings`):** Generate conservative, type-checked `target=source.path` candidates between `input` / prior step outputs and the next step's request message.
3. **Verify statically (`check-workflow`):** Confirm every method resolves and is unary, step names are valid scope identifiers, `when` gates are boolean CEL, and every mapping rule compiles against `input` plus earlier steps.
4. **Compile (`compile-workflow`):** Produce the canonical `Workflow` contract and its 64-character SHA-256 `workflowFingerprint`.
5. **Execute, replay, and promote:** Run synchronously (`run-workflow`), record redacted fixtures and run evidence (`record-workflow-run` when `--workflow-workspace` is mounted), verify offline drift (`replay-workflow`), store immutable versions (`promote-workflow` when `--registry-git` is mounted), or submit durable asynchronous runs (`submit-workflow`, `get-job`, `list-jobs`).
6. **Sign and verify receipts:** Project recorded evidence into an Ed25519 signed work record (`export-work-record`) and verify offline (`verify-work-record`, `evaluate-work-record`).

## Executable Examples

### 1. Propose verified step-to-step mappings (`suggest-mappings`)

Returns unambiguous or competing `target=source.path` candidates without guessing across incompatible field types:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 401,
  "method": "tools/call",
  "params": {
    "name": "suggest-mappings",
    "arguments": {
      "sources": [
        {
          "name": "tokenize",
          "schema": {
            "sources": {
              "nlp/v1/pipeline.proto": "syntax = \"proto3\"; package nlp.v1; message Text { string text = 1; } message Tokens { repeated int64 ids = 1; } message EmbedRequest { repeated int64 ids = 1; } message Embedding { repeated double vector = 1; }"
            }
          },
          "type": "nlp.v1.Tokens"
        }
      ],
      "target": {
        "schema": {
          "sources": {
            "nlp/v1/pipeline.proto": "syntax = \"proto3\"; package nlp.v1; message Text { string text = 1; } message Tokens { repeated int64 ids = 1; } message EmbedRequest { repeated int64 ids = 1; } message Embedding { repeated double vector = 1; }"
          }
        },
        "type": "nlp.v1.EmbedRequest"
      }
    }
  }
}
```

### 2. Statically lint a multi-step gRPC workflow (`check-workflow`)

Verifies method resolution, step scope visibility (`input` on step 1, `input` + `tokenize` on step 2), boolean CEL `when` gates, and mapping types without opening any network connection:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 402,
  "method": "tools/call",
  "params": {
    "name": "check-workflow",
    "arguments": {
      "workflow": {
        "name": "embed-text",
        "schema": {
          "sources": {
            "nlp/v1/pipeline.proto": "syntax = \"proto3\"; package nlp.v1; message Text { string text = 1; } message Tokens { repeated int64 ids = 1; } message EmbedRequest { repeated int64 ids = 1; } message Embedding { repeated double vector = 1; } service Tokenizer { rpc Tokenize(Text) returns (Tokens); } service Embedder { rpc Embed(EmbedRequest) returns (Embedding); }"
          }
        },
        "inputType": "nlp.v1.Text",
        "deadlineMs": 15000,
        "steps": [
          {
            "name": "tokenize",
            "target": "tokenizer.internal:9090",
            "method": "nlp.v1.Tokenizer/Tokenize",
            "rules": [
              "text=input.text"
            ]
          },
          {
            "name": "embed",
            "target": "embedder.internal:9090",
            "method": "nlp.v1.Embedder/Embed",
            "when": "size(tokenize.ids) > 0",
            "rules": [
              "ids=tokenize.ids"
            ]
          }
        ]
      }
    }
  }
}
```

### 3. Compile a checked workflow into its deterministic contract (`compile-workflow`)

Produces the normalized `workflow` message and its deterministic `workflowFingerprint` ready for `record-workflow-run`, `promote-workflow`, or `submit-workflow`:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 403,
  "method": "tools/call",
  "params": {
    "name": "compile-workflow",
    "arguments": {
      "workflow": {
        "name": "embed-text",
        "schema": {
          "sources": {
            "nlp/v1/pipeline.proto": "syntax = \"proto3\"; package nlp.v1; message Text { string text = 1; } message Tokens { repeated int64 ids = 1; } message EmbedRequest { repeated int64 ids = 1; } message Embedding { repeated double vector = 1; } service Tokenizer { rpc Tokenize(Text) returns (Tokens); } service Embedder { rpc Embed(EmbedRequest) returns (Embedding); }"
          }
        },
        "inputType": "nlp.v1.Text",
        "deadlineMs": 15000,
        "steps": [
          {
            "name": "tokenize",
            "target": "tokenizer.internal:9090",
            "method": "nlp.v1.Tokenizer/Tokenize",
            "rules": [
              "text=input.text"
            ]
          },
          {
            "name": "embed",
            "target": "embedder.internal:9090",
            "method": "nlp.v1.Embedder/Embed",
            "when": "size(tokenize.ids) > 0",
            "rules": [
              "ids=tokenize.ids"
            ]
          }
        ]
      }
    }
  }
}
```

## Documentation

- [Workflows and run evidence (`docs/transform/workflows.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/workflows.md): compilation, recording, offline replay, promotion, and structured steps.
- [Workflow manager (`docs/transform/workflow-manager.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/workflow-manager.md): checked serial compositions of unary gRPC calls.
- [Pipelines (`docs/transform/pipeline.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/pipeline.md): in-process execution across unary and streaming gRPC shapes.
- [Signed work records (`docs/design/receipts.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/design/receipts.md): portable Ed25519 receipts projected from recorded evidence.
- [Record verifier (`docs/apps/record-verifier.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/apps/record-verifier.md): zero-dependency offline verification of signed work records.
- [First workflow tutorial (`docs/tutorials/first-workflow.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/tutorials/first-workflow.md): end-to-end walkthrough of authoring and running a workflow.
