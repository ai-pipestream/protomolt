# Declarative index shapes (`protomolt-search-index-shape`)

`IndexShape` (`ai/protomolt/proto/search/index/shape/v1/index_shape.proto`) is
the binary protobuf contract for projecting one source protobuf message into
one or many search index documents, including repeated-element splitting and
deterministic `map<K, V>` carving. The contract carries dual-dialect
`validate.v1` and `buf.validate` rules and compiles through
`IndexShapeCompiler` into an immutable `CompiledIndexShape`.

## Contract overview

An `IndexShape` declares:

- **`shape_id` and `target_index`:** stable slug identity of the shape and the
  target index or `ServedMapping` subject name.
- **`source_type` and `parent_id`:** fully-qualified source protobuf message
  name and an `IndexValueSource` resolving the non-blank parent document ID.
- **`splits` (`repeated IndexSplitRule`):** ordered one-to-many split rules.
  - `INDEX_SPLIT_KIND_REPEATED` binds `<binding>` to each element and
    `<binding>_index` (`int64`) to its zero-based ordinal.
  - `INDEX_SPLIT_KIND_MAP` iterates `map<K, V>` entries in canonical sorted key
    order (UTF-8 lexical for strings, `false < true` for booleans, numeric for
    signed integers, unsigned numeric for `uint32`/`uint64`/`fixed32`/`fixed64`)
    and binds `<binding>` (map entry), `<binding>_key`, `<binding>_value`, and
    `<binding>_index`.
  - Split rules chain: a later split path may start from `source` or from any
    earlier message-valued split binding (for example `chapters` followed by
    `ch.facets`).
  - Derived child document IDs follow `<parent_id>#<shape_id>#<sub_1>#...` (or
    `<parent_id>` when `splits` is empty), where each `<sub_i>` defaults to the
    canonical map key or repeated ordinal unless overridden by `sub_id`.
    Duplicate derived IDs within one parent projection fail closed.
- **`filter_cel`:** optional boolean CEL predicate evaluated at the innermost
  split scope to keep or omit individual carved records.
- **`fields` (`repeated IndexShapeField`):** target index fields, each pairing
  an `IndexValueSource` (`field_path`, type-checked `cel`, or `literal`) with
  an optional `FieldIndexHint` (analyzers, sub-fields, docValues, vectors, or
  chunking policy) and explicit propagation controls.
- **`metadata_policy` (`IndexMetadataPolicy`):** governs sensitivity handling
  (`INDEX_SENSITIVITY_MODE_STRICT_MATCH` by default, or
  `INDEX_SENSITIVITY_MODE_INHERIT` to stamp each field's lattice-joined source
  sensitivity ceiling onto the synthesized `IndexMapping`), optional
  `allowed_sensitivities` clearance, and optional custom `sensitivity_order`.

## Compile-time checks and metadata propagation

`IndexShapeCompiler.compile(shape, sourceDescriptor)` (or with a
`DescriptorRegistry`) validates everything before any document is indexed:

1. Validates the `IndexShape` message against both `validate.v1` and
   `buf.validate` rules.
2. Resolves every `field_path` against `source` and active split bindings,
   refusing traversal across an unsplit `repeated` or `map<K, V>` field.
3. Compiles and type-checks every CEL value expression and `filter_cel`
   predicate against the exact protobuf descriptors in scope, statically
   extracting all referenced protobuf fields (`CelFieldReferences`).
4. Enforces [metadata propagation](../schema/metadata.md#metadata-propagation-policy)
   across `parent_id`, split paths, `sub_id`, `filter_cel`, and every projected
   field:
   - Any contributor marked `PROHIBITED` for `PROJECTION` or `INDEXING` fails
     compilation.
   - Any `CONTEXTUAL` contributor fails compilation unless the target
     `IndexShapeField` sets `allow_contextual_rebind: true`.
   - Any source field declaring `INDEX_FIELD_TYPE_SKIP`, `MAP_MODE_SKIP`, or
     `indexed: false` fails compilation if projected into an active index field.
   - CEL and multi-input fields are classified `DERIVED` and inherit the
     strictest sensitivity ceiling across all contributing fields.
5. Synthesizes a linked record `Descriptor` (with reserved keyword lineage
   fields `_doc_id`, `_parent_doc_id`, and `_shape_id`) and a standard
   `IndexMapping` consumable by `ProtoLuceneMapper`,
   `OpenSearchDocumentMapper`, `SolrDocumentMapper`, and `ProtoNdjsonWriter`.

## Indexing and querying carved records in `LuceneSearchStore`

`ShapedSubjectIndexer` in `protomolt-search-service` mounts a
`CompiledIndexShape` directly as a `ServedMapping`:

```java
CompiledIndexShape shape = IndexShapeCompiler.compile(shapeProto, registry);
ServedMapping served = ShapedSubjectIndexer.servedMapping(shape);

try (LuceneSearchStore store = new LuceneSearchStore(indexDir, Map.of("kb", served))) {
    List<LuceneSearchStore.IndexResult> results =
            ShapedSubjectIndexer.index(store, shape, sourceDocument);

    // Re-indexing the same parent prunes any previously carved child IDs
    // (<parent_id>#<shape_id>#*) that are no longer emitted.
    ShapedSubjectIndexer.deleteParent(store, shape, "kb-1");
}
```

When an `IndexShapeField` carries a `ChunkingPolicy` in its `FieldIndexHint`,
`ShapedSubjectIndexer.servedMapping` wires the `ServedMapping.ChunkLane`
automatically, and `LuceneSearchStore` enforces its mount-time
`VectorizationPolicy` against the field's propagated or derived sensitivity
ceiling.
