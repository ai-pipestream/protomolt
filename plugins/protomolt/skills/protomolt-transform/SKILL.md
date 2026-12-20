---
name: protomolt-transform
description: Evaluate CEL expressions, apply and dry-run field-mapping rules, synthesize projection or union shapes, join or merge messages, and mask sensitive fields using ProtoMolt MCP tools or protomolt-cli. Use whenever transforming, filtering, joining, or redacting Protobuf messages against their descriptors.
---

# ProtoMolt Message Mapping, CEL, Joins, and Masking

ProtoMolt transforms messages over typed Protobuf descriptors and `DynamicMessage` builders rather than untyped JSON traversal. JSON serves only as the external MCP/CLI request and response envelope.

## Rule Dialects

- **In-place dialect (`map-message`, single-source `check-rules`):** Unscoped target and source field paths on one message (`"note = id"`, `"-legacy_field"` to clear), plus `celRules` (`{filter?, selector?, target, fallback?}`) where `input` binds the typed message.
- **Scoped join dialect (`join-messages`, multi-source or targeted `check-rules`, workflow steps):** Multiple named sources (`order`, `customer`) mapped onto an authored or synthesized target (`"id = order.id"`, `"note = customer.name"`), with boolean CEL `filters` evaluated across all bound source variables.
- **Sensitivity masking (`mask-message`):** Applies `MASK_STRATEGY_REMOVE`, `MASK_STRATEGY_REDACT`, `MASK_STRATEGY_ENCRYPT`, or `MASK_STRATEGY_DECRYPT` to fields annotated with matching `ai.protomolt.proto.meta.v1.field.sensitivity` classes, recursing into nested messages, maps, and resolvable `google.protobuf.Any` payloads.

## Executable Examples

### 1. Evaluate a typed CEL expression (`eval-cel`)

Binds the parsed message as `input` and returns both `result` and `resultType`:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 301,
  "method": "tools/call",
  "params": {
    "name": "eval-cel",
    "arguments": {
      "schema": {
        "sources": {
          "shop/v1/order.proto": "syntax = \"proto3\"; package shop.v1; message Order { string id = 1; int64 qty = 2; int64 unit_cents = 3; }"
        }
      },
      "type": "shop.v1.Order",
      "message": {
        "id": "ord-42",
        "qty": "3",
        "unitCents": "500"
      },
      "expression": "input.qty * input.unit_cents"
    }
  }
}
```

### 2. Transform a message with path and CEL rules (`map-message`)

Applies field-path assignments first, followed by conditional CEL rules:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 302,
  "method": "tools/call",
  "params": {
    "name": "map-message",
    "arguments": {
      "schema": {
        "sources": {
          "shop/v1/order.proto": "syntax = \"proto3\"; package shop.v1; message Order { string id = 1; int64 qty = 2; string note = 3; }"
        }
      },
      "type": "shop.v1.Order",
      "message": {
        "id": "ord-42",
        "qty": "3"
      },
      "rules": [
        "note = id"
      ],
      "celRules": [
        {
          "filter": "input.qty > 1",
          "selector": "input.qty * 10",
          "target": "qty"
        }
      ]
    }
  }
}
```

### 3. Statically verify and dry-run scoped join rules (`check-rules`)

Always run `check-rules` before deploying mappings. When every source includes a sample `message` and static checks pass (`findings: []`), `check-rules` also executes a dry run and returns the mapped `message` plus boolean `filterResults`:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 303,
  "method": "tools/call",
  "params": {
    "name": "check-rules",
    "arguments": {
      "sources": [
        {
          "name": "order",
          "schema": {
            "sources": {
              "shop/v1/order.proto": "syntax = \"proto3\"; package shop.v1; message Order { string id = 1; int64 qty = 2; string note = 3; }"
            }
          },
          "type": "shop.v1.Order",
          "message": {
            "id": "ord-42",
            "qty": "3"
          }
        },
        {
          "name": "customer",
          "schema": {
            "sources": {
              "crm/v1/customer.proto": "syntax = \"proto3\"; package crm.v1; message Customer { string id = 1; string name = 2; }"
            }
          },
          "type": "crm.v1.Customer",
          "message": {
            "id": "cust-7",
            "name": "Ada"
          }
        }
      ],
      "target": {
        "schema": {
          "sources": {
            "shop/v1/order.proto": "syntax = \"proto3\"; package shop.v1; message Order { string id = 1; int64 qty = 2; string note = 3; }"
          }
        },
        "type": "shop.v1.Order"
      },
      "rules": [
        "id = order.id",
        "note = customer.name",
        "qty = order.qty"
      ],
      "filters": [
        "order.qty > 0 && customer.name != ''"
      ]
    }
  }
}
```

### 4. Synthesize a derived projection shape (`synthesize-shape`)

Derives a registrable `.proto` output type, `descriptorSetBase64`, and `impliedRules` (`SHAPE_MODE_PROJECTION`, `SHAPE_MODE_ENVELOPE`, or `SHAPE_MODE_UNION`) ready for `join-messages`:

```json protomolt-mcp-example
{
  "jsonrpc": "2.0",
  "id": 304,
  "method": "tools/call",
  "params": {
    "name": "synthesize-shape",
    "arguments": {
      "sources": [
        {
          "name": "order",
          "schema": {
            "sources": {
              "shop/v1/order.proto": "syntax = \"proto3\"; package shop.v1; message Order { string id = 1; int64 qty = 2; }"
            }
          },
          "type": "shop.v1.Order"
        },
        {
          "name": "customer",
          "schema": {
            "sources": {
              "crm/v1/customer.proto": "syntax = \"proto3\"; package crm.v1; message Customer { string id = 1; string name = 2; }"
            }
          },
          "type": "crm.v1.Customer"
        }
      ],
      "mode": "SHAPE_MODE_PROJECTION",
      "name": "derived.v1.OrderSummary",
      "fields": [
        {
          "name": "order_id",
          "from": "order.id"
        },
        {
          "name": "customer_name",
          "from": "customer.name"
        }
      ]
    }
  }
}
```

## Documentation

- [Field mapping (`docs/transform/mapping.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/mapping.md): path operators (`=`, `+=`, `-`) and CEL mapping rules.
- [Joins and derived shapes (`docs/transform/join-shapes.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/join-shapes.md): `synthesize-shape`, `join-messages`, `merge-schemas`, and `check-rules`.
- [Projections (`docs/transform/projection.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/projection.md): descriptor-declared message-to-message projections and derived `FieldMask`s.
- [Field masking (`docs/transform/masking.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/masking.md): sensitivity classes and remove, redact, encrypt, and decrypt policies.
- [Quality scoring (`docs/transform/quality.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/transform/quality.md): CEL quality dimensions and weighted message scoring.
- [Actions (`docs/surface/actions.md`)](https://github.com/ai-pipestream/protomolt/blob/main/docs/surface/actions.md): full catalog input/output contracts and error envelopes.
