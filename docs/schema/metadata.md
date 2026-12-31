# Schema metadata

ProtoMolt supports two complementary kinds of metadata: descriptive metadata
declared on schemas as descriptor options, and runtime metadata extracted
from message contents with CEL selectors.

## Declared metadata (`protomolt-protobuf-metadata`)

Use `ai.protomolt.proto.meta.v1` to describe a file, message, field or
enum value. File metadata records who maintains the schema, the license
and what changed in the current version. Import `documentation.proto` for
file and enum value options. Message and field options use `metadata.proto`.

```protobuf
import "ai/protomolt/proto/meta/v1/documentation.proto";
import "ai/protomolt/proto/meta/v1/metadata.proto";

option (ai.protomolt.proto.meta.v1.file) = {
  owner: "search-platform"
  license: "Apache-2.0"
  version_notes: "Added the document state"
};

enum State {
  STATE_UNSPECIFIED = 0;
  STATE_READY = 1 [(ai.protomolt.proto.meta.v1.enum_value) = {
    description: "The document can be indexed"
  }];
}

message Doc {
  option (ai.protomolt.proto.meta.v1.message) = {
    owner: "search-platform"
    sensitivity: "internal"
  };
  string doc_id = 1 [(ai.protomolt.proto.meta.v1.field) = {
    description: "Stable id"
    sensitivity: "public"
  }];
}
```

`DescriptorMetadata` reads the options back at runtime. When descriptors are
parsed from a `FileDescriptorSet`, register the extensions first so the
options materialize:

```java
DescriptorMetadata.registerExtensions(extensionRegistry);
var file = Doc.getDescriptor().getFile();
var metadata = DescriptorMetadata.file(file);
var state = file.findEnumTypeByName("State").findValueByName("STATE_READY");
var valueMetadata = DescriptorMetadata.enumValue(state);
var coverage = DocumentationCoverage.measure(file);
Map<String, Object> bag = DescriptorMetadata.asBag(Doc.getDescriptor());
```

`coverage.documented()` counts messages, message fields and named enum
values with a nonblank description. `coverage.total()` counts all such
declarations, including nested declarations and each enum alias. Each map
counts as one field. Synthetic map entries and imported declarations are
excluded. An empty file has zero eligible declarations. File metadata stays
separate from description coverage and from the message and field bag.

## Extracted metadata (`protomolt-mapper-metadata`)

`MetadataExtractor` builds a named metadata bag from a message instance
using CEL selector expressions: for example, pulling routing keys or audit
fields out of arbitrary payloads. Selectors are validated eagerly against a
typed CEL environment per descriptor, results are cached per descriptor,
and environments warm up in parallel on virtual threads.

Declared metadata describes the schema; extracted metadata describes a
message. They compose: a pipeline can annotate documents with both the
schema's ownership tags and values selected from the message itself.

## Metadata propagation policy

`ai/protomolt/proto/meta/v1/propagation.proto` (`field_propagation = 59100561`
on `FieldOptions`, `message_propagation = 59100562` on `MessageOptions`) and
`MetadataPropagation` classify how field and message options cross projection,
merge, join, structured inference, fan-out, and search indexing boundaries.
Both option messages carry dual-dialect `validate.v1` and `buf.validate`
constraints.

```protobuf
import "ai/protomolt/proto/meta/v1/metadata.proto";
import "ai/protomolt/proto/meta/v1/propagation.proto";

message CustomerRecord {
  option (ai.protomolt.proto.meta.v1.message_propagation) = {
    default_field_classification: PROPAGATION_CLASS_TRANSFERABLE
    sensitivity_order: ["public", "internal", "confidential", "pii", "restricted", "secret"]
  };

  string email = 1 [
    (ai.protomolt.proto.meta.v1.field) = { sensitivity: "pii" },
    (ai.protomolt.proto.meta.v1.field_propagation) = {
      classification: PROPAGATION_CLASS_TRANSFERABLE
    }
  ];

  string steward_team = 2 [
    (ai.protomolt.proto.meta.v1.field) = { owner: "crm-platform" },
    (ai.protomolt.proto.meta.v1.field_propagation) = {
      classification: PROPAGATION_CLASS_CONTEXTUAL
    }
  ];

  string signing_key = 3 [
    (ai.protomolt.proto.meta.v1.field_propagation) = {
      classification: PROPAGATION_CLASS_PROHIBITED
      prohibited_operations: [
        PROPAGATION_OPERATION_INDEXING,
        PROPAGATION_OPERATION_INFERENCE
      ]
    }
  ];
}
```

### Propagation classes

- **`TRANSFERABLE`:** travels intact with a 1:1 copied or projected field value
  (sensitivity, transferable validation rules, indexing hints). Stability tiers
  and other contextual attributes are stripped, not copied. If a destination
  declares a weaker sensitivity tier or enables indexing on a source field that
  restricts indexing, verification fails closed. A destination that keeps
  validation rules but weakens them also fails closed, including for fields that
  are TRANSFERABLE only by default. A destination that drops validation rules
  entirely fails closed only when the source field is explicitly classified
  `PROPAGATION_CLASS_TRANSFERABLE`. Fields that are TRANSFERABLE by default
  (unclassified fields, or fields governed by a message's
  `default_field_classification`) pass when the target declares no rules, so
  classify the field explicitly to get the drop-rejection guarantee.
- **`CONTEXTUAL`:** bound to the enclosing message context. Contextual option
  attributes (such as `FieldMeta.owner`, metric bindings, LLM prompt hints, and
  custom `json_name`) are stripped when synthesizing derived schemas so target
  schemas do not inherit stale ownership, while fields explicitly classified
  `PROPAGATION_CLASS_CONTEXTUAL` (or governed by a message's
  `default_field_classification: PROPAGATION_CLASS_CONTEXTUAL`) are rejected on
  cross-message projection, join, inference grounding, fan-out, or `IndexShape`
  projection unless the destination declares `allow_contextual_rebind: true` or
  lists the origin in `contextual_sources`.
- **`DERIVED`:** computed, aggregated, coalesced, or inferred outputs (CEL
  expressions, multi-rule joins, coalesced `SchemaMerger` fields, and grounded
  structured LLM outputs). A derived target inherits the strictest sensitivity
  ceiling across all contributing source fields (`SensitivityLattice.join`) and
  records derived provenance (`derived_output: true`). Incomparable custom
  sensitivity labels or targets below the required ceiling fail closed.
- **`PROHIBITED`:** blocks a field or message globally (when
  `prohibited_operations` is empty) or for specific `PropagationOperation`
  boundaries (`PROJECTION`, `MERGE`, `JOIN`, `INFERENCE`, `FAN_OUT`,
  `INDEXING`) before execution.

### Enforcement boundaries

- **Projection (`MessageProjection`):** validates path, fallback, and CEL field
  provenance against `MetadataPropagation` and exposes resolved per-field
  policies via `MessageProjection.fieldPolicies(Descriptor)`.
- **Derived shapes, merges, and joins (`ShapeSynthesizer`, `SchemaMerger`,
  `RuleChecker`, `MessageJoiner`, `StreamJoiner`):** strips contextual options
  from synthesized shapes, computes `DERIVED` lattice ceilings and checks
  validation/indexing agreement on coalesced merge fields, and gates scoped
  join and stream-join rules.
- **Workflows, pipelines, and structured inference (`WorkflowVerifier`,
  `PipelineChecker`, `StructuredGenerator`):** enforces fan-out/unnest/collect
  propagation and checks that structured-generation target schemas preserve the
  grounding message's sensitivity ceiling before any model call.
- **Search indexing (`IndexMappingFactory`, `ProtobufIndexer`, `IndexShapeCompiler`):**
  refuses `PROHIBITED` indexing fields and conflicting catalog overrides of
  schema `SKIP` hints, propagates ancestor sensitivity onto expanded nested
  index fields, and gates declarative [index shapes](../search/index-shapes.md).
