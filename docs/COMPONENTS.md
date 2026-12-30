# ProtoMolt components

This file lists the Gradle modules in the ProtoMolt repository, grouped by
top-level directory, followed by the action catalog, the surfaces a verb or
service can be reached through, and the descriptor-option annotation families.
The [project README](../README.md) describes what ProtoMolt does and how to run
it, and the [documentation index](README.md) links the guides for each area.

Each module row gives the Gradle project name, its directory and an entry point
relative to the repository root. Maven artifact ids carry the `protomolt-`
prefix, and Java packages use the `ai.protomolt.proto.*` namespace.

- [Modules by directory](#modules-by-directory)
  - [core/](#core)
  - [protobuf/](#protobuf)
  - [transform/](#transform)
  - [mesh/](#mesh)
  - [search/](#search)
  - [metric/](#metric)
  - [sink/](#sink)
  - [surface/](#surface)
  - [acquire/](#acquire)
  - [schema/](#schema)
  - [inference/](#inference)
  - [asset/](#asset)
  - [repo/](#repo)
  - [account/](#account)
  - [intake/](#intake)
  - [parse/](#parse)
  - [jobs/](#jobs)
  - [host/](#host)
  - [apps/](#apps)
  - [Build and test modules](#build-and-test-modules)
- [Action catalog](#action-catalog)
- [Surfaces](#surfaces)
- [Annotation families](#annotation-families)

## Modules by directory

### core/

Descriptor lookup, `.proto` compilation, string formats, code generation, compatibility checking, CEL and the ACP core.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-descriptors` | `core/descriptors` | Descriptor lookup by full and simple name, with a loader SPI, negative caching, and the Google well-known types registered at construction. `DescriptorCatalog` is the preferred alias for the same type. | `core/descriptors/src/main/java/ai/protomolt/proto/descriptors/DescriptorRegistry.java` |
| `protomolt-helpers` | `core/helpers` | `Any` packing and unpacking, type conversion between messages, primitives and `Struct`, field-level message diff, dotted-path field enumeration, and schema hygiene checks that reject cross-file FQN redefinitions and illegal identifiers inside binary descriptors. | `core/helpers/src/main/java/ai/protomolt/proto/helpers/PayloadCodec.java` |
| `protomolt-sources` | `core/sources` | The `.proto` source-set model and its compiler: Square Wire's schema library on an in-memory filesystem, no protoc binary. Also the publisher SPI and subject naming strategies. | `core/sources/src/main/java/ai/protomolt/proto/sources/ProtoSourceCompiler.java` |
| `protomolt-formats` | `core/formats` | RFC-accurate string format parsers behind the validation string rules: email, hostname, IP and CIDR, RFC 3986 URI, dates, media types, hex and base64, slug, GTIN check digit, postal masks, link relations (`link_relation`). Zero runtime dependencies and no `java.util.regex` anywhere. | `core/formats/src/main/java/ai/protomolt/proto/formats/Formats.java` |
| `protomolt-codegen` | `core/codegen` | Runs protoc's own generators as one bundled WebAssembly module: java, kotlin, grpc-java, python, cpp, csharp, ruby, php, objc. No native toolchain. Provides the `generate-stubs` verb. | `core/codegen/src/main/java/ai/protomolt/proto/codegen/WasmProtoc.java` |
| `protomolt-compat` | `core/compat` | Breaking-change detection: `SchemaDiff` observes typed differences with 35 stable rule ids and five impact classes; `CompatibilityChecker` applies the seven Confluent policies over them. | `core/compat/src/main/java/ai/protomolt/proto/compat/CompatibilityChecker.java` |
| `protomolt-acp` | `core/acp` | Agent Client Protocol core: newline-delimited JSON-RPC 2.0 on virtual threads, a blocking client, and an agent runtime, with no reactive runtime. | `core/acp/src/main/java/ai/protomolt/proto/acp/AcpAgent.java` |
| `protomolt-cel` | `core/cel` | Shared CEL environments, compilation and evaluation without mapping dependencies. | `core/cel/src/main/java/ai/protomolt/proto/cel/CelEvaluator.java` |

### protobuf/

Descriptor-option dialects and their readers, prompt rendering, and shared structural types.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-protobuf-metadata` | `protobuf/metadata` | The `meta.v1` dialect: description, display name, owner, sensitivity class, labels, and a `json_name` that survives text round-trips. `SensitivityMasker` acts on the sensitivity class. | `protobuf/metadata/src/main/java/ai/protomolt/proto/meta/DescriptorMetadata.java` |
| `protomolt-protobuf-quality` | `protobuf/quality` | The `quality.v1` dialect: CEL-scored dimensions declared as a message option, composed as a weighted mean, with `exp` and `clamp` helpers. Compile failures are schema errors; evaluation failures mark a dimension failed rather than taking the data path down. | `protobuf/quality/src/main/java/ai/protomolt/proto/quality/QualityScorer.java` |
| `protomolt-protobuf-llm` | `protobuf/llm` | The `llm.v1` dialect: per-field and per-message fill instructions, safeguards, and a volatility flag. The renderer lives in `protobuf/prompt`. | `protobuf/llm/src/main/java/ai/protomolt/proto/llm/DescriptorLlm.java` |
| `protomolt-protobuf-metric` | `protobuf/metric` | The `metric.v1` dialect: measures, dimensions, aggregates, row filters, calculated members and synthetic members declared as field and message options. | `protobuf/metric/src/main/proto/ai/protomolt/proto/metric/v1/metric.proto` |
| `protomolt-protobuf-prompt` | `protobuf/prompt` | Renders a descriptor into a complete LLM form-filling briefing: `meta.v1` descriptions, `validate.v1` constraints, `quality.v1` dimensions and `llm.v1` instructions in reading order, plus the JSON Schema the answer must satisfy and the rejection feedback for a retry. | `protobuf/prompt/src/main/java/ai/protomolt/proto/prompt/PromptRenderer.java` |
| `protomolt-protobuf-validation` | `protobuf/validation` | The `validate.v1` dialect and the engine behind it: eager per-type rule compilation, 37 string rule tags, taxonomy and postal gates, and a neutral rule-source SPI so other dialects plug in. | `protobuf/validation/src/main/java/ai/protomolt/proto/validate/ProtoValidator.java` |
| `protomolt-protobuf-validation-protovalidate` | `protobuf/validation-protovalidate` | The vendored `buf.validate` dialect as a ServiceLoader-registered rule source. Putting the jar on the classpath makes protovalidate-annotated schemas validate through the same `ProtoValidator`. | `protobuf/validation-protovalidate/src/main/java/ai/protomolt/proto/validate/protovalidate/ProtovalidateRuleSource.java` |
| `protomolt-protobuf-validation-conformance` | `protobuf/validation-conformance` | Drives `ProtoValidator` against buf's protovalidate conformance suite, pinned at v1.2.2. | `protobuf/validation-conformance/src/main/java/ai/protomolt/proto/validate/conformance/ConformanceRunner.java` |
| `protomolt-protobuf-seo` | `protobuf/seo` | The search-metadata standard: Dublin Core plus one Google structured-data entity, carrying validation, metadata and indexing-hint options on every field. | `protobuf/seo/src/main/java/ai/protomolt/proto/seo/SeoIndexing.java` |
| `protomolt-protobuf-types` | `protobuf/types` | Well-known structural types whose invariants ride the schema: `DateRange`, `LongRange`, `DoubleRange`, `TreePath`, `Taxonomy`, `PostalCodePack`, `ScreeningConfig`, and the `authz.v1` `AccessPolicy` family. | `protobuf/types/src/main/proto/ai/protomolt/proto/types/v1/ranges.proto` |

### transform/

Mapping, projections, shapes, workflows, pipelines, delegation, screening and signed work records.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-mapper` | `transform/mapper/core` | Path-based field access on one message plus a three-form text rule language (`target = source`, `target += source`, `-target`), with `Any` auto-unpacking and a machine-readable absent-versus-broken error category. | `transform/mapper/core/src/main/java/ai/protomolt/proto/mapper/ProtoFieldMapper.java` |
| `protomolt-mapper-cel` | `transform/mapper/cel` | CEL filters and selectors applied through the protobuf field mapper. | `transform/mapper/cel/src/main/java/ai/protomolt/proto/mapper/cel/CelProtoMapper.java` |
| `protomolt-mapper-metadata` | `transform/mapper/metadata` | Extracts named metadata from message contents at runtime with CEL selectors, eagerly type-checked in two environments before anything evaluates. Distinct from the `meta.v1` annotations. | `transform/mapper/metadata/src/main/java/ai/protomolt/proto/mapper/metadata/MetadataExtractor.java` |
| `protomolt-shapes` | `transform/shapes` | Joins, unions and derived shapes. A synthesized shape is a real linked protobuf type (envelope, projection, or tagged union) emitted as `.proto` source with true import paths, so a join's output contract becomes a governed schema. Also schema merging, struct-to-proto inference, rule checking and mapping suggestion. | `transform/shapes/src/main/java/ai/protomolt/proto/shapes/ShapeSynthesizer.java` |
| `protomolt-projection` | `transform/projection` | Self-describing message-to-message projections: per-field provenance (candidate paths, CEL, literals, plus a `default_from` fallback) declared as options on the target, so one target joins differently-shaped sources. | `transform/projection/src/main/java/ai/protomolt/proto/projection/MessageProjection.java` |
| `protomolt-pipeline` | `transform/pipeline` | The compiled, streaming-aware form of a workflow: typed edges, an offline checker with a cardinality discipline, and an in-process executor covering every gRPC streaming shape plus structured generation, unnest, collect and bounded fan-out. | `transform/pipeline/src/main/java/ai/protomolt/proto/pipeline/PipelineExecutor.java` |
| `protomolt-pipeline-proto` | `transform/pipeline/proto` | The pipeline wire contract: the compiled Pipeline and the durable pipeline run state, without the checker or the executor. | `transform/pipeline/proto/src/main/proto/ai/protomolt/proto/pipeline/v1/pipeline.proto` |
| `protomolt-delegation` | `transform/delegation` | The coordinator and worker bidirectional contract (`AgentDelegationService.Delegate`), an offline lifecycle reducer, an admission policy, a candidate reviewer, encrypted transcript persistence, and the `delegation-*` verbs. | `transform/delegation/src/main/java/ai/protomolt/proto/delegation/DelegationBridge.java` |
| `protomolt-screening` | `transform/screening` | Model-driven detection over `meta.v1` sensitivity classes with mask, tag or refuse policy, the model manifest version as evidence, and unresolvable `Any` payloads reported rather than passed. The only module that pulls OpenNLP. | `transform/screening/src/main/java/ai/protomolt/proto/screening/Screener.java` |
| `protomolt-receipt` | `transform/receipt` | Canonical signed work records: Ed25519 keys in portable raw encodings, deterministic manifest bytes with a detached issuer signature, artifacts carried by digest, a trust snapshot, and a strict offline verifier. | `transform/receipt/src/main/java/ai/protomolt/proto/receipt/RecordSigner.java` |
| `protomolt-workflow` | `transform/workflow` | Checked serial gRPC compositions with gates, deadlines, named registry storage and keyed or zip joins over two live streams, plus run recording, offline replay, drift reporting and the bridge into the receipt layer. | `transform/workflow/src/main/java/ai/protomolt/proto/workflow/WorkflowRunner.java` |
| `protomolt-workflow-authoring` | `transform/workflow/authoring` | Coordinates validated workflow authoring tasks, candidate preparation, review, and recoverable launch of accepted workflows. | `transform/workflow/authoring/src/main/java/ai/protomolt/proto/workflow/authoring/WorkflowAuthoringReviewer.java` |
| `protomolt-delegation-proto` | `transform/delegation/proto` | Defines delegation task, offer, candidate, review, and action protobuf contracts. | `transform/delegation/proto/src/main/proto/ai/protomolt/proto/delegation/v1/delegation.proto` |
| `protomolt-delegation-contract` | `transform/delegation/contract` | Validates delegation messages, review records, and caller-defined typed deliverables without coordinator or persistence dependencies. | `transform/delegation/contract/src/main/java/ai/protomolt/proto/delegation/contract/DeliverableContracts.java` |
| `protomolt-delegation-lifecycle` | `transform/delegation/lifecycle` | Replays delegation task lifecycles offline and defines the transcript storage interface. | `transform/delegation/lifecycle/src/main/java/ai/protomolt/proto/delegation/lifecycle/DelegationReducer.java` |
| `protomolt-delegation-repository` | `transform/delegation/repository` | Persists encrypted delegation transcripts through the repository document service. | `transform/delegation/repository/src/main/java/ai/protomolt/proto/delegation/repository/RepositoryServiceTranscriptRepository.java` |
| `protomolt-delegation-receipt` | `transform/delegation/receipt` | Projects delegation transcripts into canonical signed-work-record manifests. | `transform/delegation/receipt/src/main/java/ai/protomolt/proto/delegation/receipt/DelegationRecordProjector.java` |

### mesh/

The protobuf mesh profile: envelopes, the contract gate and the cluster directory.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-mesh-proto` | `mesh/proto` | The mesh core contract: `EntityEnvelope`, `EntityHeader`, `SchemaReference`, claim checks, and the `mesh.v1` processing options. | `mesh/proto/src/main/proto/ai/protomolt/proto/mesh/v1/entity.proto` |
| `protomolt-mesh-contracts` | `mesh/contracts` | The contract gate: fail-fast envelope validation, canonical descriptor-set fingerprinting, and the schema-identity resolver. | `mesh/contracts/src/main/java/ai/protomolt/proto/mesh/MeshGate.java` |
| `protomolt-mesh-cluster` | `mesh/cluster` | The memory-resident cluster directory: a deterministic reducer emitting an event log without gaps, fenced presence and capacity, replay-validate-then-install persistence through repo-service with an AES-256-GCM encrypted log, and the six `mesh-*` verbs. | `mesh/cluster/src/main/java/ai/protomolt/proto/mesh/cluster/ClusterDirectory.java` |

### search/

Index mappings, chunking, embeddings, rerank and the Lucene search service.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-search-index-spi` | `search/index/spi` | The `index.hints.v1` dialect and the mapping factory: hint sources chained catalog, then options, then inference; `IndexMapping` with two naming vocabularies; the `Any` payload gate; `TreePath` ancestor chains and range bound resolution. | `search/index/spi/src/main/java/ai/protomolt/proto/search/index/spi/IndexMappingFactory.java` |
| `protomolt-search-chunk` | `search/chunk` | The deterministic chunker: one strategy (`sentence-packed`) over pinned, versioned boundary rules, so two corpora agree on chunk boundaries exactly when their policy digests agree. | `search/chunk/src/main/java/ai/protomolt/proto/search/chunk/SentencePackedChunker.java` |
| `protomolt-search-proto` | `search/proto` | The search contract: `SearchIndexService` (index, delete) and `SearchService` (search, list subjects). Three lanes the caller must choose between (lexical, vector, hybrid), `k` capped at 10000 and refused rather than clamped, and typed `StoredValue` hits so a caller never re-parses a rendered string. | `search/proto/src/main/proto/ai/protomolt/proto/search/v1/search_service.proto` |
| `protomolt-search-service` | `search/service` | A Lucene-backed query and indexing gRPC service over mapping subjects, gated by mapping membership, running the chunk-and-embed lane at index time, with hybrid fusion by reciprocal rank at a fixed k of 60. Contributes its live store to co-mounted roles so the metric executor borrows its searchers. Provides the `search` and `replay-documents` verbs. Role `search`, gRPC port 9094. | `search/service/src/main/java/ai/protomolt/proto/search/service/SearchGrpcServices.java` |
| `protomolt-search-snapshot-s3` | `search/snapshot-s3` | An S3 implementation of the search service's `SnapshotStore` seam: commit-point index snapshots in a bucket, which is what a read-only remote search node restores from. | `search/snapshot-s3/src/main/java/ai/protomolt/proto/search/snapshot/s3/S3SnapshotStore.java` |
| `protomolt-search-console` | `search/console` | A framework-free product page over the search service: subjects, lanes and hits, with an operations panel riding the actions route and sessions shared with the other guarded consoles. Role `search-console`, port 8096. | `search/console/src/main/java/ai/protomolt/proto/search/console/SearchConsoleServer.java` |
| `protomolt-search-index-ndjson` | `search/index/ndjson` | Engine-agnostic protobuf to newline-delimited JSON encoding. | `search/index/ndjson/src/main/java/ai/protomolt/proto/search/index/ndjson/ProtoNdjsonWriter.java` |
| `protomolt-search-index-lucene` | `search/index/lucene` | Lucene document mapper plugin, ServiceLoader-registered as engine `lucene`, plus the field-spec rendering behind `render-index-mappings`. | `search/index/lucene/src/main/java/ai/protomolt/proto/search/index/lucene/ProtoLuceneMapper.java` |
| `protomolt-search-index-opensearch` | `search/index/opensearch` | OpenSearch document mapper and mapping generator (`knn_vector` with HNSW parameters, sub-fields, sensitivity-driven field-level security), plus a thin HTTP sink and a reranked semantic search composed over it. | `search/index/opensearch/src/main/java/ai/protomolt/proto/search/index/opensearch/OpenSearchDocumentMapper.java` |
| `protomolt-search-index-solr` | `search/index/solr` | Solr document mapper and managed-schema generator: field types, fields and copy fields, with a synthesized `solr.DenseVectorField` for vectors. | `search/index/solr/src/main/java/ai/protomolt/proto/search/index/solr/SolrDocumentMapper.java` |
| `protomolt-search-index-qdrant` | `search/index/qdrant` | Qdrant point mapper, vector and payload-index schema generator, and a thin gRPC sink. | `search/index/qdrant/src/main/java/ai/protomolt/proto/search/index/qdrant/QdrantPointMapper.java` |
| `protomolt-search-index-protobuf` | `search/index/protobuf` | The descriptor-driven indexer and its `google.protobuf.Any` payload gate, which binds a packed payload to the declared rules of its own type. | `search/index/protobuf/src/main/java/ai/protomolt/proto/search/index/protobuf/ProtobufIndexer.java` |
| `protomolt-search-embedding` | `search/embedding/core` | The embedding provider SPI (ServiceLoader) and the mapping-driven embedder that fills a document's VECTOR field from its TEXT field, refusing restricted content by sensitivity class. | `search/embedding/core/src/main/java/ai/protomolt/proto/search/embedding/MappingEmbedder.java` |
| `protomolt-search-embedding-model2vec` | `search/embedding/model2vec` | In-process Model2Vec static embeddings backed by the OpenNLP embeddings module. | `search/embedding/model2vec/src/main/java/ai/protomolt/proto/search/embedding/model2vec/Model2VecEmbeddingProvider.java` |
| `protomolt-search-embedding-tei` | `search/embedding/tei` | Remote embeddings from Hugging Face Text Embeddings Inference over gRPC. | `search/embedding/tei/src/main/java/ai/protomolt/proto/search/embedding/tei/TeiEmbeddingProvider.java` |
| `protomolt-search-embedding-ovms` | `search/embedding/ovms` | Remote embeddings from OpenVINO Model Server over the KServe v2 gRPC prediction protocol. | `search/embedding/ovms/src/main/java/ai/protomolt/proto/search/embedding/ovms/OvmsEmbeddingProvider.java` |
| `protomolt-search-embedding-harness` | `search/embedding/harness` | Pairwise cosine-equivalence certification: two providers serving one model must agree before they may be mixed. | `search/embedding/harness/src/main/java/ai/protomolt/proto/search/embedding/harness/EmbeddingEquivalence.java` |
| `protomolt-search-rerank` | `search/rerank/core` | The rerank provider SPI: score a query's candidate texts so a pipeline can re-order hits. | `search/rerank/core/src/main/java/ai/protomolt/proto/search/rerank/RerankProvider.java` |
| `protomolt-search-rerank-tei` | `search/rerank/tei` | Rerank over Hugging Face Text Embeddings Inference. | `search/rerank/tei/src/main/java/ai/protomolt/proto/search/rerank/tei/TeiRerankProvider.java` |
| `protomolt-search-rerank-ovms` | `search/rerank/ovms` | Rerank over the OpenVINO Model Server REST rerank endpoint. | `search/rerank/ovms/src/main/java/ai/protomolt/proto/search/rerank/ovms/OvmsRerankProvider.java` |
| `protomolt-search-rerank-harness` | `search/rerank/harness` | Ranked-list equivalence certification (Kendall tau-b plus top-1 agreement) for two providers serving one model. | `search/rerank/harness/src/main/java/ai/protomolt/proto/search/rerank/harness/RerankEquivalence.java` |
| `protomolt-search-embedding-turboembed` | `search/embedding/turboembed` | Revision-pinned Turboembed embeddings over the KServe protobuf contract. | `search/embedding/turboembed/src/main/java/ai/protomolt/proto/search/embedding/turboembed/TurboembedEmbeddingProvider.java` |

### metric/

Descriptor-declared measures and aggregates over the search index and the Iceberg lake.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-metric-proto` | `metric/proto` | The metric contract: `MetricService` with `DescribeMapping`, `QueryMetrics` and `RebuildRollup` over a mapping subject, with an explicit backend selector that is never a silent pick. | `metric/proto/src/main/proto/ai/protomolt/proto/metric/v1/metric_service.proto` |
| `protomolt-metric-spi` | `metric/spi` | Builds a metric mapping from `metric.v1` declarations, compiles a bounded aggregate query, refuses what a backend cannot run by name, and declares the executor seam engines implement. | `metric/spi/src/main/java/ai/protomolt/proto/metric/spi/MetricMappings.java` |
| `protomolt-metric-lucene` | `metric/lucene` | The interactive executor: aggregate collectors over the doc values the search service already writes, no copy and no ETL. Also `MetricServiceModule`, the mount that binds the `metric` role's port 9095. | `metric/lucene/src/main/java/ai/protomolt/proto/metric/lucene/MetricServiceModule.java` |
| `protomolt-metric-service` | `metric/service` | `MetricService` over served subjects with the validating interceptor mounted from day one, the per-principal member deny and row-filter rewrite, rollup rebuild under an exact-or-refuse group budget, and the `describe-mapping`, `query-metrics` and `rebuild-rollup` verbs. | `metric/service/src/main/java/ai/protomolt/proto/metric/service/MetricGrpcService.java` |
| `protomolt-metric-iceberg` | `metric/iceberg` | The lake-native executor: one `SELECT ... GROUP BY` rendered from the compiled query and run by DuckDB over the Parquet files the Iceberg sink wrote. The rendered SQL is returned as the physical plan. Also the rollup sink and the `rollup:<table>` subject naming. | `metric/iceberg/src/main/java/ai/protomolt/proto/metric/iceberg/IcebergMetricExecutor.java` |

### sink/

File bundles, Parquet, Iceberg, Kafka Connect and graph projection.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-emit` | `sink/emit/core` | Bundles of rendered files (ordered path to bytes, path-safety validated) and the sinks that deliver them: directory, git (JGit, honest about a no-op commit), and an in-memory deterministic zip helper. | `sink/emit/core/src/main/java/ai/protomolt/proto/emit/BundleSink.java` |
| `protomolt-emit-okf` | `sink/emit/okf` | Renders a descriptor set or a whole registry as an Open Knowledge Format v0.3 markdown bundle, one concept per message, enum and service, with YAML frontmatter from `meta.v1`. Provides the `emit-okf` verb. | `sink/emit/okf/src/main/java/ai/protomolt/proto/emit/okf/OkfRenderer.java` |
| `protomolt-emit-parquet` | `sink/emit/parquet` | Descriptor-driven Parquet from `Descriptor` plus `Message`, with no generated classes and no Hadoop: a `PlainParquetConfiguration`, pure snappy-java or uncompressed, and a test that fails if a Hadoop class loads. | `sink/emit/parquet/src/main/java/ai/protomolt/proto/emit/parquet/ParquetEmitter.java` |
| `protomolt-emit-parquet-s3` | `sink/emit/parquet-s3` | Uploads those Parquet files to any S3-compatible store through the AWS SDK with the JDK URL-connection HTTP client and path-style endpoint override. | `sink/emit/parquet-s3/src/main/java/ai/protomolt/proto/emit/parquet/s3/S3ParquetSink.java` |
| `protomolt-iceberg` | `sink/iceberg` | Descriptor-driven Iceberg table schemas and an append sink writing ProtoMolt Parquet through any catalog, with a name mapping installed after creation, column metrics from a Hadoop-free footer read, and a `LocalFileIO` that replaces Iceberg's Hadoop file IO on JDK 24+. | `sink/iceberg/src/main/java/ai/protomolt/proto/iceberg/IcebergSink.java` |
| `protomolt-iceberg-s3` | `sink/iceberg-s3` | Wires Iceberg `S3FileIO` so tables live on any S3-compatible store, forcing the JDK URL-connection HTTP client. | `sink/iceberg-s3/src/main/java/ai/protomolt/proto/iceberg/s3/S3Catalogs.java` |
| `protomolt-kafka-wire` | `sink/kafka/wire` | The Confluent protobuf frame, written to its published spec: magic byte, big-endian schema id, zigzag varint message-index array, payload. Pure framing, no config. | `sink/kafka/wire/src/main/java/ai/protomolt/proto/kafka/wire/ConfluentWireFormat.java` |
| `protomolt-kafka-connect` | `sink/kafka/connect` | A Kafka Connect sink that drives any gRPC method from a topic, a source that feeds a topic from a server stream with CEL resume-token offsets, and four protobuf-aware transforms: validate, map, redact and CEL filter. | `sink/kafka/connect/src/main/java/ai/protomolt/proto/kafka/connect/GrpcSinkConnector.java` |
| `protomolt-kafka-connect-iceberg` | `sink/kafka/connect-iceberg` | A Connect sink landing topic records as Iceberg snapshots, one snapshot per batch, at-least-once. | `sink/kafka/connect-iceberg/src/main/java/ai/protomolt/proto/kafka/connect/iceberg/IcebergSinkConnector.java` |
| `protomolt-kafka-connect-opensearch` | `sink/kafka/connect-opensearch` | A Connect sink driving topic records into OpenSearch through the search-index SPI, with `Any` expansion, declared-rule payload validation and deterministic document ids. | `sink/kafka/connect-opensearch/src/main/java/ai/protomolt/proto/kafka/connect/opensearch/OpenSearchSinkConnector.java` |
| `protomolt-kafka-serde` | `sink/kafka/serde` | A protobuf serde speaking the Confluent wire format, enforcing the schema's declared rules on write, with Confluent-identical subject strategies, cached schema ids with independent backoff windows, and a loud refusal rather than a silent id fallback when the registry cannot answer. Includes the Kafka Streams `Serde`. | `sink/kafka/serde/src/main/java/ai/protomolt/proto/kafka/serde/ProtoMoltSerde.java` |
| `protomolt-kafka-serde-micrometer` | `sink/kafka/serde-micrometer` | Binds the serde metrics SPI to Micrometer: records, rejections, violations, refusals, registry fallbacks and quality scores. | `sink/kafka/serde-micrometer/src/main/java/ai/protomolt/proto/kafka/serde/micrometer/MicrometerSerdeMetrics.java` |
| `protomolt-emit-git` | `sink/emit/git` | Delivers validated file bundles as commits to a Git repository. | `sink/emit/git/src/main/java/ai/protomolt/proto/emit/git/GitSink.java` |
| `protomolt-graph` | `sink/graph` | Optional trusted protobuf snapshot projection into derived Jena named graphs. | `sink/graph/src/main/java/ai/protomolt/proto/graph/SnapshotProjector.java` |
| `protomolt-emit-renderer` | `sink/emit/renderer` | Optional typed rendition renderer discovery and bounded remote adapter. | `sink/emit/renderer/src/main/java/ai/protomolt/proto/emit/renderer/RendererRegistry.java` |

### surface/

The action catalog, gRPC invocation, HTTP gateways, MCP, ACP and authorization.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-skos` | `surface/skos` | Optional strict Jena converter and CLI that import and export SKOS concept schemes as the binary ConceptScheme protobuf. | `surface/skos/src/main/java/ai/protomolt/proto/skos/SkosConverter.java` |
| `protomolt-grpc-invoke` | `surface/grpc/invoke` | Dynamic gRPC invocation from descriptors, every streaming shape, no generated stubs, plus client-side server reflection. Provides the `reflect` and `grpc-invoke` verbs. | `surface/grpc/invoke/src/main/java/ai/protomolt/proto/grpc/invoke/DynamicGrpcCalls.java` |
| `protomolt-grpc-channel-policy` | `surface/grpc/channel-policy` | Validated, host-configurable outbound channel policy: scheme, host and port allowlists, TLS toggles, a deadline ceiling and a leased concurrency semaphore. | `surface/grpc/channel-policy/src/main/java/ai/protomolt/proto/grpc/policy/OutboundChannelPolicy.java` |
| `protomolt-grpc-service` | `surface/grpc/service` | The action catalog as a typed gRPC service: `ProtoMoltService`, 45 RPCs, served descriptor-natively with no generated stubs, with server reflection on. `ProtoMoltCatalog` is the assembled 45-verb catalog `apps/serve` and the CLI use. | `surface/grpc/service/src/main/java/ai/protomolt/proto/grpc/service/ProtoMoltGrpcServer.java`, proto at `surface/grpc/service-contract/src/main/resources/ai/protomolt/proto/grpc/service/v1/protomolt_service.proto` |
| `protomolt-grpc-service-contract` | `surface/grpc/service-contract` | Compiles the descriptor-defined ProtoMolt service contract at class load for servers and clients to share. | `surface/grpc/service-contract/src/main/java/ai/protomolt/proto/grpc/service/contract/ProtoMoltServiceSchema.java` |
| `protomolt-grpc-service-profile` | `surface/grpc/service-profile` | Durable gRPC service profiles and content-addressed descriptor artifacts for the workflow workbench. | `surface/grpc/service-profile/src/main/java/ai/protomolt/proto/grpc/profile/ServiceProfileRepository.java` |
| `protomolt-grpc-service-workspace` | `surface/grpc/service-workspace` | The agent-facing workspace verbs: register a service by endpoint, list profiles, inspect methods and shapes, re-reflect and refresh a fingerprint, invoke a registered method by profile name. | `surface/grpc/service-workspace/src/main/java/ai/protomolt/proto/grpc/workspace/ServiceInvokeAction.java` |
| `protomolt-grpc-workflow` | `surface/grpc/workflow` | Descriptor-grounded workflow, artifact and run-evidence contracts, with filesystem repositories and workflow validation. | `surface/grpc/workflow/src/main/java/ai/protomolt/proto/grpc/workflow/WorkflowVersionRepository.java` |
| `protomolt-grpc-validation` | `surface/grpc/validation` | Validating gRPC interceptors, server and client side: the schema's declared rules enforced at the call boundary. | `surface/grpc/validation/src/main/java/ai/protomolt/proto/grpc/validate/ValidatingServerInterceptor.java` |
| `protomolt-grpc-validation-micrometer` | `surface/grpc/validation-micrometer` | Micrometer binding for the gRPC validation metrics SPI. | `surface/grpc/validation-micrometer/src/main/java/ai/protomolt/proto/grpc/validate/micrometer/MicrometerGrpcValidationMetrics.java` |
| `protomolt-http-client` | `surface/http/client` | Starts the requests that ProtoMolt sends with the JDK `HttpClient`, and reads whole answers: HTTP/1.1 for an `http` URL, because the JDK's cleartext upgrade to HTTP/2 can lose an answer, and an end for an answer that stops in the middle, which the JDK's request timeout does not cover. No dependencies. | `surface/http/client/src/main/java/ai/protomolt/proto/http/client/HttpRequests.java` |
| `protomolt-http-json` | `surface/http/json` | Protobuf and JSON transcoding, typed and dynamic. | `surface/http/json/src/main/java/ai/protomolt/proto/http/json/ProtobufJsonTranscoder.java` |
| `protomolt-http-rest` | `surface/http/rest` | The framework-agnostic REST gateway: a method registry keyed `{service}/{method}` that rejects a duplicate registration at startup, `@ProtoRestExposed` opt-in, API-token requirements, and the shared status and error mapping. | `surface/http/rest/src/main/java/ai/protomolt/proto/http/rest/ProtoRestGateway.java` |
| `protomolt-http-connect` | `surface/http/connect` | The Connect protocol with binary protobuf only: unary and server-streaming calls dispatched to in-process gRPC services through a private in-process server, the caller resolved per request by `RequestCallerResolver`, deadlines, cancellation on disconnect and Connect error codes. | `surface/http/connect/src/main/java/ai/protomolt/proto/http/connect/ConnectGateway.java` |
| `protomolt-http-openapi` | `surface/http/openapi` | OpenAPI 3.0.3 generation from service descriptors. Paths are canonical and mechanical (`{prefix}/{Service}/{Method}`); there are no `google.api.http` annotations anywhere in the tree. | `surface/http/openapi/src/main/java/ai/protomolt/proto/http/openapi/ProtoOpenApiGenerator.java` |
| `protomolt-http-jsonschema` | `surface/http/jsonschema` | JSON Schema draft 2020-12 from descriptors plus the neutral constraint model, so `buf.validate` and `validate.v1` feed it identically. Collisions conjoin into `allOf` rather than overwrite. | `surface/http/jsonschema/src/main/java/ai/protomolt/proto/http/jsonschema/ProtoJsonSchemaGenerator.java` |
| `protomolt-mcp` | `surface/mcp` | An MCP server over the action catalog and registry: JSON-RPC 2.0 on stdio, no framework, plus `protomolt://` resources for the workspace, registry, service profiles and delegation. `McpMain` is a standalone launcher registering its own verb set. | `surface/mcp/src/main/java/ai/protomolt/proto/mcp/McpServer.java` |
| `protomolt-acp-agent` | `surface/acp` | The action catalog as an Agent Client Protocol agent, so an ACP-capable IDE (JetBrains AI chat, Zed) runs any verb over stdio. | `surface/acp/src/main/java/ai/protomolt/proto/acp/agent/ProtoMoltAcpAgent.java` |
| `protomolt-actions` | `surface/actions` | The action catalog: registration, forkable layering, a machine-readable manifest, and one dispatch point that gates on scope and budget, plus the `Caller` record, the scope vocabulary and `ScopeBudgets`. `ActionCatalog.defaults` loads `ActionProvider` implementations from the classpath, including `ToolkitActions` from `protomolt-actions-toolkit` and `IndexActions` from `protomolt-actions-index`. | `surface/actions/src/main/java/ai/protomolt/proto/actions/ActionCatalog.java` |
| `protomolt-authz` | `surface/authz` | The access-policy document validator and loader, the credential-digest caller store, an RFC 7662 OIDC introspection resolver, the first-match-wins resolver chain, and `ConsoleSessions` for browser surfaces. | `surface/authz/src/main/java/ai/protomolt/proto/authz/CallerResolver.java` |
| `protomolt-authz-grpc` | `surface/authz-grpc` | Authorization for gRPC surfaces: the credential interceptor (`api_token` metadata or bearer), the caller `Context` glue, and the per-service and per-method scope table with budget spend. | `surface/authz-grpc/src/main/java/ai/protomolt/proto/authz/grpc/ScopeServerInterceptor.java` |
| `protomolt-authz-jdbc` | `surface/authz-jdbc` | Authorization principals in the operator's own PostgreSQL, for air-gapped deployments with no identity provider. HikariCP plus Flyway, fail-fast, no localhost fallback. | `surface/authz-jdbc/src/main/java/ai/protomolt/proto/authz/jdbc/JdbcCallerResolver.java` |
| `protomolt-actions-index` | `surface/actions/index` | Contributes index-mapping rendering actions to a ProtoMolt action catalog. | `surface/actions/index/src/main/java/ai/protomolt/proto/actions/index/IndexActions.java` |
| `protomolt-actions-schema` | `surface/actions/schema` | Supplies schema-source resolution and action contract providers for action callers. | `surface/actions/schema/src/main/java/ai/protomolt/proto/actions/schema/ToolkitSchemaResolver.java` |
| `protomolt-actions-toolkit` | `surface/actions/toolkit` | Contributes core protobuf compilation, validation, mapping, diff, and shape actions to an action catalog. | `surface/actions/toolkit/src/main/java/ai/protomolt/proto/actions/toolkit/ToolkitActions.java` |
| `protomolt-mcp-transport` | `surface/mcp/transport` | Implements MCP JSON-RPC session handling, workspace resources, and stdio transport over a supplied action catalog. | `surface/mcp/transport/src/main/java/ai/protomolt/proto/mcp/transport/McpServer.java` |
| `protomolt-grpc-invoke-service` | `surface/grpc/invoke/service` | Configured gRPC reflection and invocation contributions for composed nodes. | `surface/grpc/invoke/service/src/main/java/ai/protomolt/proto/grpc/invoke/service/GrpcInvokeModule.java` |
| `protomolt-grpc-adapter` | `surface/grpc/adapter` | Exposes a supplied action catalog as a descriptor-driven gRPC service without full platform assembly. | `surface/grpc/adapter/src/main/java/ai/protomolt/proto/grpc/adapter/GrpcActionService.java` |

### acquire/

Gathering `.proto` sources and pulling or streaming documents in.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-acquire-gather` | `acquire/gather/core` | The proto gatherer SPI plus filesystem and jar sources, an ordered composite, and the adapter that turns any gatherer into a `DescriptorLoader`. An import path may be produced twice only with identical content. | `acquire/gather/core/src/main/java/ai/protomolt/proto/acquire/gather/ProtoGatherer.java` |
| `protomolt-acquire-gather-git` | `acquire/gather/git` | Clones or fetches a git repository over JGit and stages its proto trees in three layout modes, with a lock-guarded persistent clone cache and an offline mode. Provides the `gather-git` verb. | `acquire/gather/git/src/main/java/ai/protomolt/proto/acquire/gather/git/GitProtoGatherer.java` |
| `protomolt-acquire-gather-maven` | `acquire/gather/maven` | Resolves artifacts by coordinate with the standalone Maven Resolver (no Maven installation) and stages protos from their jars, optionally walking the runtime graph. | `acquire/gather/maven/src/main/java/ai/protomolt/proto/acquire/gather/maven/MavenProtoGatherer.java` |
| `protomolt-acquire-msgraph` | `acquire/msgraph` | Microsoft Graph over the JDK HTTP client with no Microsoft SDK: hand-rolled OAuth2 (client credentials and device code), OneDrive and SharePoint files and list-item metadata, Copilot connector ingestion, and `GraphSchemas`, a fourth backend of the indexing-hints standard. | `acquire/msgraph/src/main/java/ai/protomolt/proto/acquire/msgraph/GraphClient.java` |
| `protomolt-acquire-confluence` | `acquire/confluence` | A protobuf domain model of Confluence Cloud content (19 protos, a 27-arm entity oneof), a REST crawler with a bounded resume-cursor `Sync` stream, a `ChangeSink` SPI with Kafka, repo, Parquet, projected-Parquet, logging and in-memory implementations, and `ConfluenceService` behind `ConfluenceProxyServer`, a reflection-on Netty launcher on port 9095. | `acquire/confluence/src/main/java/ai/protomolt/proto/acquire/confluence/ConfluenceProxyServer.java`, proto at `acquire/confluence/src/main/proto/ai/protomolt/proto/acquire/confluence/v1/confluence_service.proto` |
| `protomolt-acquire-connector` | `acquire/connector` | Push-style streaming inputs behind one bounded, pausable SPI: gRPC server streams and Kafka topics, bridged to a synchronous consumer by a bounded-queue pump. Offset and resume-token ownership stays in the deployment layer. | `acquire/connector/src/main/java/ai/protomolt/proto/acquire/connector/StreamSource.java` |
| `protomolt-acquire-pull` | `acquire/pull` | The shared pull-connector core: the intake feed seam (gRPC submission with the API key), a stable-identity document wrap whose doc id is a name-based UUID over connector, datasource and source key, and a watermark that only advances through an unbroken prefix of successes. | `acquire/pull/src/main/java/ai/protomolt/proto/acquire/pull/IntakeFeed.java` |
| `protomolt-acquire-s3` | `acquire/s3` | Lists a bucket, pulls objects strictly past a `(lastModified, key)` watermark, and feeds them through intake. Provides the `pull-s3` verb and mounts as the `acquire-s3` role. | `acquire/s3/src/main/java/ai/protomolt/proto/acquire/s3/S3Pull.java` |
| `protomolt-acquire-jdbc` | `acquire/jdbc` | Runs the caller's watermark query against a source database, wraps each row as a stable-identity JSON document, and feeds it through intake. Refuses a descending or unordered result set by name. Provides the `pull-jdbc` verb and the `acquire-jdbc` role. | `acquire/jdbc/src/main/java/ai/protomolt/proto/acquire/jdbc/JdbcPull.java` |

### schema/

Registry storage, the git-backed store and third-party registry clients.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-registry-proto` | `schema/registry/proto` | Defines the protobuf contract for content-addressed descriptor-set exchange. | `schema/registry/proto/src/main/proto/ai/protomolt/proto/schema/registry/v1/descriptor_exchange.proto` |
| `protomolt-registry` | `schema/registry/core` | The subject and version store SPI, its provider lookup and an in-memory store, with a monotonic global id, a compatibility write gate and transitive reference resolution. The git-backed store, one commit per registration with path-traversal guards, is `GitSchemaRegistryStore` in `schema/registry/git` (`protomolt-schema-registry-git`). | `schema/registry/core/src/main/java/ai/protomolt/proto/registry/SchemaRegistryStore.java` |
| `protomolt-registry-service` | `schema/registry/service` | Serves the Confluent subjects protocol, descriptor-set and Parquet-schema derivation, and the action catalog over HTTP. `GET {prefix}/actions` lists actions and `POST {prefix}/actions/{name}` invokes one. Implements `publish-config`. | `schema/registry/service/src/main/java/ai/protomolt/proto/registry/service/SchemaRegistryServer.java` |
| `protomolt-schema-apicurio` | `schema/apicurio/runtime` | A descriptor loader and publisher for Apicurio Registry v3's native API, with references first-class. Is packaged as a Quarkus extension runtime. | `schema/apicurio/runtime/src/main/java/ai/protomolt/proto/schema/apicurio/ApicurioDescriptorLoader.java` |
| `protomolt-schema-apicurio-deployment` | `schema/apicurio/deployment` | The Quarkus build-time half of that extension. | `schema/apicurio/deployment/src/main/java/ai/protomolt/proto/schema/apicurio/deployment/ProtoToolsApicurioProcessor.java` |
| `protomolt-schema-confluent` | `schema/confluent` | A read client over the Confluent subjects REST API, a pre-compiled descriptor-set source, and a publisher that registers in reverse-topological import order. | `schema/confluent/src/main/java/ai/protomolt/proto/schema/confluent/ConfluentSchemaRegistryLoader.java` |
| `protomolt-schema-registry-git` | `schema/registry/git` | Implements the Git-backed schema registry store, pull-only remote federation, and workflow version repository. | `schema/registry/git/src/main/java/ai/protomolt/proto/schema/registry/git/GitSchemaRegistryStore.java` |
| `protomolt-schema-registry-git-service` | `schema/registry/git/service` | Mounts the Git-backed `registry` role on HTTP port 8081 by default. `RegistryModule` registers the federation actions `registry-remotes` and `registry-sync` alongside `publish-config` from `protomolt-registry-service`. | `schema/registry/git/service/src/main/java/ai/protomolt/proto/schema/registry/git/service/RegistryModule.java` |
| `protomolt-schema-registry-composer` | `schema/registry/composer` | Provider-backed registry HTTP role for the service composer. | `schema/registry/composer/src/main/java/ai/protomolt/proto/schema/registry/composer/SchemaRegistryModule.java` |

### inference/

One provider contract in front of model backends, with structured generation.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-inference-proto` | `inference/proto` | The inference contract: `InferenceService` with `Generate`, `GenerateStream`, `ListModels` and `DescribeModel`; the catalog `ModelEntry` carrying a credential reference, never credential material; and provenance-carrying generation envelopes. | `inference/proto/src/main/proto/ai/protomolt/proto/inference/v1/inference.proto` |
| `protomolt-inference-spi` | `inference/spi` | Three-method `InferenceProvider` SPI, a thread-safe in-memory model catalog with a mutation generation counter, a credential resolver that never leaks credential material into messages, and the resolution facade every surface shares. Providers never fall back. | `inference/spi/src/main/java/ai/protomolt/proto/inference/spi/InferenceEngines.java` |
| `protomolt-inference-openvino` | `inference/openvino` | The OpenVINO provider plus the shared OpenAI-compatible chat transport (`/v3/chat/completions`, unary and SSE), JDK HTTP client only, unset sampling knobs omitted from the wire body. | `inference/openvino/src/main/java/ai/protomolt/proto/inference/openvino/OpenVinoProvider.java` |
| `protomolt-inference-service` | `inference/service` | The generic gRPC surface wrapped around the SPI facade: requests validated against their declared rules before any provider is touched, blocking provider calls on virtual threads. Also the `inference-generate`, `inference-list-models` and `inference-describe-model` verbs. | `inference/service/src/main/java/ai/protomolt/proto/inference/service/InferenceServiceImpl.java` |
| `protomolt-inference-openai` | `inference/openai` | The `openai` profile of the same transport for `/v1` backends: Ollama, vLLM, llama.cpp, the edge-box lane. | `inference/openai/src/main/java/ai/protomolt/proto/inference/openai/OpenAiCompatProvider.java` |
| `protomolt-inference-structured` | `inference/structured` | Fill a protobuf message with a model: render the prompt packet, send the rendered JSON Schema as the decoder constraint, parse strict protobuf JSON, validate against `validate.v1`, and retry only from rendered rejection feedback, capped at 3 attempts. Every attempt is carried back as provenance. | `inference/structured/src/main/java/ai/protomolt/proto/inference/structured/StructuredGenerator.java` |

### asset/

What an asset's bytes are: format identification, classification, bridges and the asset catalog.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-asset-proto` | `asset/proto` | Defines typed file formats, content profiles, derived renditions, and classification states with validation annotations. | `asset/proto/src/main/proto/ai/protomolt/proto/asset/v1/classification.proto` |
| `protomolt-asset-characterize` | `asset/characterize` | Identifies formats from bounded byte windows, container contents, filenames, and published signature definitions, retaining the observed evidence. | `asset/characterize/src/main/java/ai/protomolt/proto/asset/characterize/Characterizer.java` |
| `protomolt-asset-bridge` | `asset/bridge` | Routes characterized assets to transformations that derive useful renditions, including container member lists and dataset schemas. | `asset/bridge/src/main/java/ai/protomolt/proto/asset/bridge/BridgeEngine.java` |
| `protomolt-asset-bridge-parse` | `asset/bridge-parse` | Adapts parser extraction into document-text and OCR-text renditions, with declared quality measurements for recovered text. | `asset/bridge-parse/src/main/java/ai/protomolt/proto/asset/bridge/parse/ParserTextBridge.java` |
| `protomolt-asset-catalog` | `asset/catalog` | Projects an archive entry and its version manifest into a flat catalog row annotated for search and metrics. | `asset/catalog/src/main/java/ai/protomolt/proto/asset/catalog/AssetCatalogRows.java` |

### repo/

The parts-based document repository: contracts, codec, byte storage, admission, catalog and archive.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-repo-proto` | `repo/proto` | The parts-based document store contract: `NodeAddress`, the `Document` model, the part manifest, `DocumentService` (`repo.v2`) with 17 RPCs, `DriveService` with 3, `ArchiveService`, and the document event envelopes. | `repo/proto/src/main/proto/ai/protomolt/proto/repo/v2/document_service.proto` |
| `protomolt-repo-container` | `repo/container` | The claim-check ledger and archive storage over the provider-neutral byte SPI. | `repo/container/src/main/java/ai/protomolt/proto/repo/container/ledger/DriveLedger.java` |
| `protomolt-repo-codec` | `repo/codec` | Splits protobuf documents into descriptor-driven parts (CORE, BLOBS, CHUNKS, PARSED) and reassembles them without storage provider dependencies. | `repo/codec/src/main/java/ai/protomolt/proto/repo/codec/DocumentPartCodec.java` |
| `protomolt-repo-blob-spi` | `repo/blob/spi` | Defines provider-neutral byte storage, capability, namespace provisioning, and reclamation contracts without SDK dependencies. | `repo/blob/spi/src/main/java/ai/protomolt/proto/repo/blob/spi/BlobStore.java` |
| `protomolt-repo-blob-s3` | `repo/blob/s3` | Implements the repository BlobStore SPI over S3-compatible object storage with verified writes, bounded reads, and exact-version reclamation. | `repo/blob/s3/src/main/java/ai/protomolt/proto/repo/blob/s3/S3BlobStore.java` |
| `protomolt-repo-blob-redis` | `repo/blob/redis` | Implements the repository BlobStore SPI over Redis with configurable TTL and object size bounds. | `repo/blob/redis/src/main/java/ai/protomolt/proto/repo/blob/redis/RedisBlobStore.java` |
| `protomolt-repo-blob-cache` | `repo/blob/cache` | Decorates a BlobStore with read-through and write-through caching while forwarding streamed reads to the backing store. | `repo/blob/cache/src/main/java/ai/protomolt/proto/repo/blob/cache/CachingBlobStore.java` |
| `protomolt-repo-service` | `repo/service` | Mounts the `repo` role. `RepoGrpcSurfaceWiring` assembles the repository services for in-process gRPC or Netty (port 9090 by default). `RepoTransportBindings` exposes the procedures in `ConsoleProcedures.ALL` through the Connect gateway alongside the HTTP upload routes. A transactional outbox relays `document-events`. | `repo/service/src/main/java/ai/protomolt/proto/repo/service/RepoServices.java` |
| `protomolt-repo-spi` | `repo/spi` | Defines repository caller identity, access policy, credential binding, and archive/drive repository interfaces. | `repo/spi/src/main/java/ai/protomolt/proto/repo/spi/DocumentAccessPolicy.java` |
| `protomolt-repo-engine` | `repo/engine` | Implements drive operations and provisioning over the container ledger and selected byte storage, plus archive read and write admission, independent of transport. | `repo/engine/src/main/java/ai/protomolt/proto/repo/engine/DriveOperations.java` |
| `protomolt-repo-admission` | `repo/admission` | Validates repository document schemas and payloads, extracting typed document links and SKOS concept references without storage or transport dependencies. | `repo/admission/src/main/java/ai/protomolt/proto/repo/admission/DocumentSchemaAdmission.java` |
| `protomolt-repo-schema-registry` | `repo/schema/registry` | Resolves and caches descriptor sets from a schema registry for repository document admission. | `repo/schema/registry/src/main/java/ai/protomolt/proto/repo/schema/registry/RegistrySchemaResolver.java` |
| `protomolt-repo-stack` | `repo/stack` | Implements write-once stacks over BlobStore with streamed puts that return a StackRef and verified streamed reads. | `repo/stack/src/main/java/ai/protomolt/proto/repo/stack/Stack.java` |
| `protomolt-repo-catalog` | `repo/catalog` | Stores parts-based repository v2 document revisions, part references, links, concept tags, outcomes, and transactional outbox events in PostgreSQL. | `repo/catalog/src/main/java/ai/protomolt/proto/repo/catalog/Catalog.java` |
| `protomolt-repo-accession` | `repo/accession` | Implements the parts-based repository v2 DocumentService save, read, link, stream, upload, and outbox handlers over stacks and the catalog. | `repo/accession/src/main/java/ai/protomolt/proto/repo/accession/AccessionGrpcService.java` |
| `protomolt-repo-fixtures` | `repo/fixtures` | The repository fixture corpus beyond the document store: the archive loader and the dev corpus seeder that writes the corpus into a running repository host. | `repo/fixtures/src/main/java/ai/protomolt/proto/repo/fixtures/CorpusSeeder.java` |
| `protomolt-repo-archive` | `repo/archive` | Implements ArchiveService and ArchiveMutationService over v2 repository documents: archive definitions, stats, entry and rendition calls read and write through DocumentService. | `repo/archive/src/main/java/ai/protomolt/proto/repo/archive/DocumentArchive.java` |

### account/

Accounts, drive provisioning and account events.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-account-proto` | `account/proto` | The account contract: `Account`, `AccountService`, and the account-event outbox payloads. | `account/proto/src/main/proto/ai/protomolt/proto/account/v1/account_service.proto` |
| `protomolt-account-service` | `account/service` | Account CRUD and activation, drive provisioning through repo-service RPC (exactly two drives per account, `intake` and `pipeline`), and the account-events outbox. Embeddable in-JVM or standalone over Netty. | `account/service/src/main/java/ai/protomolt/proto/account/service/AccountGrpcService.java` |

### intake/

Authenticated document ingestion.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-intake-proto` | `intake/proto` | The intake contract: `IngestDocument` unary and `IngestStream` client-streaming, with a normative frame discipline, plus the HTTP upload lane that is deliberately not an RPC. Authentication is gRPC metadata, never a proto field. | `intake/proto/src/main/proto/ai/protomolt/proto/intake/v1/intake_service.proto` |
| `protomolt-intake-service` | `intake/service` | The only authenticated way in. An API key resolves to an `IntakeScope` (account, datasources, drives, mime types, payload cap); the request may narrow within it and never widen it, and ownership is overwritten from the scope. Three key stores: in-memory, JDBC (SHA-256 digests, revocation by timestamp), and OIDC introspection. One HTTP route, `POST /v1/intake:upload`. Role `intake`, gRPC port 9092. | `intake/service/src/main/java/ai/protomolt/proto/intake/service/IntakeGrpcService.java` |

### parse/

The parsing coordinator, parser plugins and the parser playground.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-parse-proto` | `parse/proto` | Two contracts: `ParseCoordinatorService` (dry-run routing and execute) and `ParserPluginService` (`GetParserInfo` plus a bidi `Parse`), which is how any parser joins the platform. | `parse/proto/src/main/proto/ai/protomolt/proto/parse/v1/parse_coordinator.proto` |
| `protomolt-parse-document` | `parse/document` | The parser-fleet document model: the canonical docling-core v2 parity `document.proto` that fleet repos re-vendor byte-identical, plus projections between it and the repo document. | `parse/document/src/main/java/ai/protomolt/proto/parse/document/DoclingProjection.java` |
| `protomolt-parse-service` | `parse/service` | The parsing coordinator runtime: magic-byte content sniffing, CEL routing rules over mime type, filename, extension, size and account, scatter-gather fan-out over the plugin contract, and the `SearchMetadata` fold persisted back through repo-service. Role `parse`, gRPC port 9093. | `parse/service/src/main/java/ai/protomolt/proto/parse/service/ParseCoordinatorGrpcService.java` |
| `protomolt-parse-text` | `parse/text` | The reference parser: a pure-JDK `ParserPluginService` for plain text and markdown producing the fleet document model. The in-JVM parser for tests, demos and the all-in-one container. Role `parse-text`. | `parse/text/src/main/java/ai/protomolt/proto/parse/text/TextParserService.java` |
| `protomolt-parse-grparse` | `parse/grparse` | The gRParse adapter: a `ParserPluginService` that buffers the plugin's chunked request stream and replays it to gRParse's `StreamProcessDocument`, assembling pages, collector documents and collector failures into one fleet-model document. Provides `GrparseAdapterMain`, default port 9096. | `parse/grparse/src/main/java/ai/protomolt/proto/parse/grparse/GrparseParserAdapter.java` |
| `protomolt-parse-playground` | `parse/playground` | A pure-JDK web front end that streams typed parse events into the page as they happen, rendering the document progressively instead of waiting behind a spinner. Role `playground`, port 8095. | `parse/playground/src/main/java/ai/protomolt/proto/parse/playground/ParsePlaygroundServer.java` |

### jobs/

Durable asynchronous workflow runs.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-jobs-proto` | `jobs/proto` | The workflow-runs contract: the `WorkflowRunEvent` lifecycle envelope and the `WorkflowRunRequest` request-topic payload. Messages only, because the verbs are catalog actions. | `jobs/proto/src/main/proto/ai/protomolt/proto/jobs/v1/jobs.proto` |
| `protomolt-jobs-service` | `jobs/service` | Durable asynchronous workflow execution running the same definition with the same serial semantics as `run-workflow`, detached: Postgres is the truth, a Kafka request topic in, lifecycle events out through a transactional outbox written in the same transaction as the state change. Plain JDBC, plain kafka-clients, virtual threads. Provides `submit-workflow`, `submit-pipeline`, `get-job`, `list-jobs` and `complete-step`. | `jobs/service/src/main/java/ai/protomolt/proto/jobs/service/worker/WorkflowRunWorker.java` |

### host/

Role composition, distributed configuration, HTTP hosts and framework embeddings.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-composer` | `host/composer` | The role engine. A `ServiceModule` declares its role and requirements and has a two-phase lifecycle: `wire` constructs, publishes in-process endpoints and registers contributions without serving; `start` binds ports and starts loops. Two phases exist because contribution hosts must observe every contribution before they serve. Also the channel pivot between co-mounted and remote roles over `PROTOMOLT_<ROLE>_TARGET`. | `host/composer/src/main/java/ai/protomolt/proto/composer/Composer.java` |
| `protomolt-config` | `host/config` | Typed protobuf config documents behind a pluggable `ConfigSource`, applied verify-then-swap: parse, validate against the document's own declared rules, then swap atomically. A refused or malformed document never disturbs what is being served. Four typed mounts: access policy, trust snapshot, taxonomies and postal codes. | `host/config/src/main/java/ai/protomolt/proto/config/DistributedConfig.java` |
| `protomolt-config-registry` | `host/config-registry` | Reads config documents from the git-backed registry over its native HTTP surface; the commit is the version. | `host/config-registry/src/main/java/ai/protomolt/proto/config/registry/RegistryConfigSource.java` |
| `protomolt-config-kafka` | `host/config-kafka` | Reads a compacted topic through the house serde against the registry, with a deterministic name-UUID record key verified on read, no consumer group, tombstone removal, and a poisoned-subject slot rather than a crash. | `host/config-kafka/src/main/java/ai/protomolt/proto/config/kafka/KafkaConfigSource.java` |
| `protomolt-server-common` | `host/server/common` | The shared host abstraction, config record and HTTP support: status mapping, header and query parsing, error JSON, `Allow` headers and the body-size check. | `host/server/common/src/main/java/ai/protomolt/proto/server/ProtoRestServerHost.java` |
| `protomolt-server-jdk` | `host/server/jdk` | `com.sun.net.httpserver` on virtual threads. Engine id `jdk`. | `host/server/jdk/src/main/java/ai/protomolt/proto/server/jdk/JdkProtoRestServer.java` |
| `protomolt-server-vertx` | `host/server/vertx` | Vert.x 5, exposing `createRouter()` for mounting into a larger app. Engine id `vertx`. | `host/server/vertx/src/main/java/ai/protomolt/proto/server/vertx/VertxProtoRestServer.java` |
| `protomolt-server-netty` | `host/server/netty` | Netty 4.2 with a virtual-thread invoker pool. Engine id `netty`. | `host/server/netty/src/main/java/ai/protomolt/proto/server/netty/NettyProtoRestServer.java` |
| `protomolt-server-spring` | `host/server/spring` | A Spring MVC `@RestController` bean over the gateway, reading `protomolt.rest.*` properties. | `host/server/spring/src/main/java/ai/protomolt/proto/server/spring/SpringProtoRestController.java` |
| `protomolt-server-micronaut` | `host/server/micronaut` | A plain facade with no Micronaut annotations, for you to wire yourself. | `host/server/micronaut/src/main/java/ai/protomolt/proto/server/micronaut/MicronautProtoRestFacade.java` |
| `protomolt-server-quarkus` | `host/server/quarkus` | An `@ApplicationScoped` CDI bean fronted by JAX-RS resources. | `host/server/quarkus/src/main/java/ai/protomolt/proto/server/quarkus/QuarkusProtoRestFacade.java` |
| `protomolt-integration-quarkus` | `host/integration/quarkus/runtime` | The Quarkus extension runtime: a `@Singleton` with `@Produces @DefaultBean` methods mirroring the Spring bean list plus the server config. | `host/integration/quarkus/runtime/src/main/java/ai/protomolt/proto/integration/quarkus/ProtoToolsProducer.java` |
| `protomolt-integration-quarkus-deployment` | `host/integration/quarkus/deployment` | The build-time half: a feature item, an additional-bean item making the producer unremovable, and a reflective-class item. | `host/integration/quarkus/deployment/src/main/java/ai/protomolt/proto/integration/quarkus/deployment/ProtoToolsProcessor.java` |
| `protomolt-integration-spring` | `host/integration/spring` | A Spring Boot 3 `@AutoConfiguration` supplying `@ConditionalOnMissingBean` producers for the descriptor registry, field mapper, CEL evaluator, transcoder, method registry, a fail-closed API-token validator and the gateway. | `host/integration/spring/src/main/java/ai/protomolt/proto/integration/spring/ProtoToolsAutoConfiguration.java` |

### apps/

Launchers and end-user binaries.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `protomolt-serve` | `apps/serve` | The one-process launcher: demo schemas, the delegation runtime, the mesh cluster runtime, the caller-resolver chain (access policy, then OIDC, then JDBC), gRPC with reflection and interceptors, the jobs worker and outbox relay, the registry with the catalog on its actions route, the REST gateway with Swagger UI and MCP, and the task console with same-origin proxies. | `apps/serve/src/main/java/ai/protomolt/proto/serve/ProtoMoltServe.java` |
| `protomolt-correction` | `apps/correction` | The recorded contact correction service used by the [recorded correction tutorial](tutorials/recorded-correction.md). | `apps/correction/src/main/java/ai/protomolt/proto/correction/CorrectionGrpcService.java` |
| `protomolt-record-verifier` | `apps/record-verifier` | The external verifier for signed work records. Its `build.gradle` declares no main-source dependencies at all, deliberately, because the module's whole value is verifying records without the platform's runtime. It runs the same named checks as the runtime verifier and claims conformance by producing the same verdict on every corpus fixture. | `apps/record-verifier/src/main/java/ai/protomolt/receipt/verify/ExternalVerifier.java` |
| `protomolt-document-platform` | `apps/document-platform` | The document platform in one container, or split across nodes by `PROTOMOLT_ROLES`: repo, intake, the parsing coordinator with the embedded reference parser, the jobs worker, the git-backed registry, the playground, search, metrics and the search console, all wired over the in-process transport. | `apps/document-platform/src/main/java/ai/protomolt/proto/platform/DocumentPlatformMain.java` |
| `protomolt-cli` | `apps/cli` | Run any catalog verb from the terminal (JSON in, JSON out), list the verbs, or open an interactive console at the `protomolt>` prompt over the same catalog the servers expose. Also builds as a GraalVM native image. | `apps/cli/src/main/java/ai/protomolt/proto/cli/ProtoMoltCli.java` |
| `protomolt-agent-host` | `apps/agent-host` | Persistent coding-agent processes attached to delegation over MCP, with structured command gates, cursor recovery and provider session resume. Six providers: `codex`, `kimi`, `openai`, `cursor` (ACP), `antigravity` (stream-json) and `muse` (MSP). | `apps/agent-host/src/main/java/ai/protomolt/proto/agenthost/AgentHostMain.java` |
| `protomolt-grpc-mcp` | `apps/grpc-mcp` | A small stdio MCP application that exposes `reflect` and `grpc-invoke` for one configured gRPC endpoint. See [gRPC tools over MCP](apps/grpc-mcp.md). | `apps/grpc-mcp/src/main/java/ai/protomolt/proto/grpc/mcp/GrpcMcpMain.java` |

### Build and test modules

Version alignment, samples and system tests.

| Gradle module | Directory | What it does | Entry point |
|---|---|---|---|
| `bom` | `bom` | Bill of materials that aligns the versions of every published `ai.pipestream:protomolt-*` artifact. | `bom/build.gradle` |
| `samples` | `samples` | Runnable examples under `samples/src`. |  |
| `protomolt-system-tests` | `tests/system` | Cross-module end-to-end tests, plus the generator behind `docs/generated/action-inventory.json`. |  |
## Action catalog

A `ProtoAction`
(`surface/actions/src/main/java/ai/protomolt/proto/actions/ProtoAction.java`)
is a typed verb: it accepts and returns protobuf messages and requires an authorization
scope. Every verb declares its scope from the 12-scope vocabulary in
`surface/actions/src/main/java/ai/protomolt/proto/actions/Scopes.java`, and the
same scope check runs at catalog dispatch, the gRPC interceptor, the REST
mount and the registry HTTP route.

The **Front** column says how a verb is served. *Typed* verbs have an RPC on
`ProtoMoltService`, so they appear on gRPC, JSON/REST, OpenAPI and Swagger UI.
*Contributed* verbs are available when a host registers them in its catalog.
For example, the registry exposes its catalog at `{prefix}/actions`.
The **Owning module** column identifies the implementation. A different
module can register it when assembling a host. The typed RPCs are pinned by
[`docs/generated/action-inventory.json`](generated/action-inventory.json),
generated by `CatalogInventoryGenerator` in `tests/system`. See
[actions](surface/actions.md) for the verb request and response contracts.

| Action | Scope | Owning module | Front | Purpose |
|---|---|---|---|---|
| `compile` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Compile inline `.proto` sources into a base64 `FileDescriptorSet` |
| `list-types` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Enumerate messages, enums and services with field shapes |
| `validate-message` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Validate a JSON message against rules declared on its descriptor |
| `diff-schemas` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Typed change list between two schema versions with stable rule ids |
| `check-compat` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Compatibility verdict under a named mode |
| `render-json-schema` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | JSON Schema for a message type, folding in validation rules |
| `render-prompt` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Descriptor-grounded LLM prompt packet plus the decoder constraint |
| `render-index-mappings` | `SCHEMA_READ` | `protomolt-actions-index` | Typed | OpenSearch, Solr, Lucene or Qdrant index artifact from declared hints |
| `eval-cel` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Evaluate a CEL expression against a typed JSON message |
| `map-message` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Apply text and CEL mapping rules to a message |
| `synthesize-shape` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Derive envelope, projection or tagged-union types from named sources |
| `join-messages` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Join named source messages into one output with scoped rules |
| `merge-schemas` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Merge top-level fields of two or more types with clash analysis |
| `check-rules` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Statically type-check mapping rules and CEL against descriptors |
| `infer-schema` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Reverse-engineer a proto definition from JSON samples |
| `mask-message` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Mask fields by declared sensitivity class (remove, redact, encrypt, decrypt) |
| `extract-metadata` | `SCHEMA_READ` | `protomolt-actions-toolkit` | Typed | Flat bag of declared `meta.v1` metadata for a type |
| `reflect` | `SERVICE_INVOKE` | `protomolt-grpc-invoke` | Typed | Fetch a live server's schema over server reflection |
| `grpc-invoke` | `SERVICE_INVOKE` | `protomolt-grpc-invoke` | Typed | Invoke a unary or server-streaming method with no generated stubs (streaming) |
| `generate-stubs` | `SCHEMA_READ` | `protomolt-codegen` | Typed | Generate code in 8 languages plus grpc-java through protoc as WebAssembly |
| `gather-git` | `SCHEMA_READ` | `protomolt-acquire-gather-git` | Typed | Gather and compile `.proto` sources from a git ref |
| `run-workflow` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Execute a workflow: serial mapped unary gRPC calls with gates |
| `check-workflow` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Statically verify a workflow definition without running it |
| `compile-workflow` | `SCHEMA_READ` | `protomolt-workflow` | Typed | Compile a checked workflow into the deterministic contract |
| `suggest-mappings` | `SCHEMA_READ` | `protomolt-workflow` | Typed | Propose verifiable `target=source.path` mappings, never guessing |
| `record-workflow-run` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Run as a probe and persist redacted content-addressed fixtures |
| `replay-workflow` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Replay recorded fixtures offline and report drift |
| `promote-workflow` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Store validated workflow content as an immutable registry version |
| `export-work-record` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Project run evidence into a canonical signed work record |
| `verify-work-record` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Verify a signed record against a caller trust snapshot, zero network |
| `evaluate-work-record` | `WORKFLOW_RUN` | `protomolt-workflow` | Typed | Evaluate a record beside its evidence under a predeclared policy |
| `emit-okf` | `ARTIFACT_ACCESS` | `protomolt-emit-okf` | Typed | Render a schema as an OKF v0.3 markdown knowledge bundle |
| `submit-workflow` | `WORKFLOW_RUN` | `protomolt-jobs-service` | Typed | Submit a workflow as a durable asynchronous job |
| `submit-pipeline` | `WORKFLOW_RUN` | `protomolt-jobs-service` | Typed | Submit a compiled pipeline with its descriptor set and binary input as a durable job |
| `get-job` | `SERVICE_INVOKE` | `protomolt-jobs-service` | Typed | Read one workflow run by id with checkpoints and verdict |
| `list-jobs` | `SERVICE_INVOKE` | `protomolt-jobs-service` | Typed | List workflow runs newest first, filtered by status or name |
| `complete-step` | `SERVICE_INVOKE` | `protomolt-jobs-service` | Typed | Complete a run's parked external step with a validated response |
| `inference-generate` | `SERVICE_INVOKE` | `protomolt-inference-service` | Typed | Run one chat generation against a catalog model |
| `inference-list-models` | `SERVICE_INVOKE` | `protomolt-inference-service` | Typed | List the inference catalog with capabilities and generation counter |
| `inference-describe-model` | `SERVICE_INVOKE` | `protomolt-inference-service` | Typed | Describe one catalog model by id |
| `service-register` | `SERVICE_INVOKE` | `protomolt-grpc-service-workspace` | Typed | Register a durable gRPC service profile and store its descriptor |
| `service-list` | `SERVICE_INVOKE` | `protomolt-grpc-service-workspace` | Typed | List registered profiles with endpoints and fingerprints |
| `service-inspect` | `SERVICE_INVOKE` | `protomolt-grpc-service-workspace` | Typed | Inspect one profile's methods, shapes and top-level fields |
| `service-refresh` | `SERVICE_INVOKE` | `protomolt-grpc-service-workspace` | Typed | Re-reflect an endpoint and update the profile fingerprint |
| `service-invoke` | `SERVICE_INVOKE` | `protomolt-grpc-service-workspace` | Typed | Invoke a registered method by profile name (streaming) |
| `delegation-worker-register` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Open the worker stream, send hello, return admission |
| `delegation-worker-list` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | List registered workers with state and capabilities |
| `delegation-offer` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Offer a bounded task with lease seconds and acceptance checks |
| `delegation-accept` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Accept the open offer; the worker takes the attempt lease |
| `delegation-progress` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Report one bounded, sequenced progress note |
| `delegation-checkpoint` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Record a resumable checkpoint with a resume token |
| `delegation-candidate` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Submit a completion candidate with evidence for review |
| `delegation-review` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Apply an accept or revise verdict on the open candidate |
| `delegation-cancel` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Cancel a task's open attempt with a bounded reason |
| `delegation-message` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Send a non-transitioning task message in either direction |
| `delegation-watch` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Long-poll the event feed from a cursor, bounded batch |
| `delegation-transcript` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Read the recorded transcript from a cursor |
| `mesh-node-register` | `WORKER_COORDINATE` | `protomolt-mesh-cluster` | Contributed | Register or refresh a fenced node advertisement |
| `mesh-node-heartbeat` | `WORKER_COORDINATE` | `protomolt-mesh-cluster` | Contributed | Extend a node's liveness window with a fenced heartbeat |
| `mesh-processor-register` | `WORKER_COORDINATE` | `protomolt-mesh-cluster` | Contributed | Register or renew a health-gated processor lease |
| `mesh-capacity-update` | `WORKER_COORDINATE` | `protomolt-mesh-cluster` | Contributed | Publish a fenced point-in-time capacity snapshot |
| `mesh-snapshot` | `WORKER_COORDINATE` | `protomolt-mesh-cluster` | Contributed | Return the deterministic directory snapshot and eligibility |
| `mesh-sweep` | `WORKER_COORDINATE` | `protomolt-mesh-cluster` | Contributed | Expire elapsed leases and presence windows, cascading node loss |
| `describe-mapping` | `METRICS_QUERY` | `protomolt-metric-service` | Contributed | Describe a metric mapping subject's members and backends |
| `query-metrics` | `METRICS_QUERY` | `protomolt-metric-service` | Contributed | Run one bounded aggregate query on a mapping subject |
| `rebuild-rollup` | `METRICS_REBUILD` | `protomolt-metric-service` | Contributed | Rebuild a declared rollup, atomically replacing the lake table |
| `search` | `SEARCH_QUERY` | `protomolt-search-service` | Contributed | Search a mapping subject: lexical, vector or hybrid lane |
| `replay-documents` | `SEARCH_INDEX` | `protomolt-search-service` | Contributed | Re-run a stored workflow over every matching repository document |
| `registry-remotes` | `SCHEMA_WRITE` | `protomolt-schema-registry-git-service` | Contributed | Manage the git remotes this registry federates from |
| `registry-sync` | `SCHEMA_WRITE` | `protomolt-schema-registry-git-service` | Contributed | Fetch a configured remote registry and import its subjects |
| `publish-config` | `SCHEMA_WRITE` | `protomolt-registry-service` | Contributed | Publish one typed config document to the registry config gate |
| `pull-s3` | `SERVICE_INVOKE` | `protomolt-acquire-s3` | Contributed | Pull changed S3 objects past a watermark through intake |
| `pull-jdbc` | `SERVICE_INVOKE` | `protomolt-acquire-jdbc` | Contributed | Run a watermark query and feed rows through intake |
| `delegation-reject` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Declines the addressed worker's current open offer |
| `delegation-review-retry` | `WORKER_COORDINATE` | `protomolt-delegation` | Contributed | Retries the identified failed review of the current candidate |
| `prepare-workflow-candidate` | `WORKFLOW_AUTHOR` | `protomolt-workflow-authoring` | Contributed | Prepares evidence for the current leased workflow authoring task |
| `get-accepted-workflow` | `WORKFLOW_LAUNCH` | `protomolt-workflow-authoring` | Contributed | Reads the server-computed identity of a durably accepted workflow candidate |
| `launch-accepted-workflow` | `WORKFLOW_LAUNCH` | `protomolt-workflow-authoring` | Contributed | Verifies a durably accepted workflow and launches it |
| `get-workflow-launch-status` | `WORKFLOW_LAUNCH` | `protomolt-workflow-authoring` | Contributed | Reads the status of an exact authorized launch intent |

When workflow authoring is enabled, `DelegationMount` in `apps/serve` also
registers `start-workflow-authoring` and `get-workflow-authoring-template`
through `WorkflowAuthoringEntryActions` in `protomolt-workflow-authoring`.

## Surfaces

Every front a verb or a service can be reached through.

| Surface | Module | Entry point |
|---|---|---|
| Typed gRPC service (`ProtoMoltService`, 45 RPCs) | `surface/grpc/service` | `ProtoMoltGrpcServer`; proto at `surface/grpc/service-contract/src/main/resources/ai/protomolt/proto/grpc/service/v1/protomolt_service.proto` |
| gRPC server reflection, server side | `surface/grpc/service` | Enabled on `ProtoMoltGrpcServer` |
| gRPC server reflection, client side | `surface/grpc/invoke` | `ReflectAction` |
| Dynamic gRPC invocation, no stubs | `surface/grpc/invoke` | `GrpcInvokeAction`, `DynamicGrpcCalls` |
| JSON/REST gateway | `surface/http/rest` | `ProtoRestGateway`, `ProtoRestMethodRegistry`, `@ProtoRestExposed` |
| Protobuf and JSON transcoding | `surface/http/json` | `ProtobufJsonTranscoder` |
| OpenAPI 3 generation, mounted at `/openapi.json` | `surface/http/openapi` | `ProtoOpenApiGenerator` |
| Swagger UI at `/docs` | `apps/serve` | `SwaggerUiHandler` |
| JSON Schema 2020-12 generation | `surface/http/jsonschema` | `ProtoJsonSchemaGenerator` |
| MCP over stdio | `surface/mcp` | `McpServer`, `McpMain` |
| MCP over streamable HTTP at `/mcp` | `apps/serve` | `McpHttpHandler`, bounded sessions and in-flight cancellation |
| MCP resources (`protomolt://…`) | `surface/mcp` | `WorkspaceResources`, `RegistryResources`, `ServiceProfileResources`, `DelegationResources`, `CompositeResources` |
| ACP core | `core/acp` | `AcpAgent`, `AcpClient`, `AcpConnection`, `PromptHandler` |
| ACP agent over the catalog | `surface/acp` | `ProtoMoltAcpAgent`, `CatalogLineRunner` |
| Action catalog | `surface/actions` | `ActionCatalog`, `ProtoAction`, `StreamingAction` |
| CLI, JSON in and JSON out | `apps/cli` | `ProtoMoltCli` |
| CLI interactive console | `apps/cli` | `Console`, prompt `protomolt>` |
| GraalVM native CLI | `apps/cli` | `:protomolt-cli:nativeCompile` |
| Confluent-protocol schema registry HTTP | `schema/registry/service` | `SchemaRegistryServer` |
| Registry native actions route (`{prefix}/actions`, default `/protomolt`) | `schema/registry/service` | `SchemaRegistryServer` |
| Kafka Connect sink driving gRPC | `sink/kafka/connect` | `GrpcSinkConnector`, `GrpcSinkTask` |
| Kafka Connect source from server streams | `sink/kafka/connect` | `GrpcSourceConnector`, `GrpcSourceTask` |
| Kafka Connect transforms | `sink/kafka/connect` | `ValidateMessage`, `MapMessage`, `RedactMessage`, `CelFilter` |
| Kafka Connect Iceberg sink | `sink/kafka/connect-iceberg` | `IcebergSinkConnector` |
| Kafka Connect OpenSearch sink | `sink/kafka/connect-opensearch` | `OpenSearchSinkConnector` |
| Kafka protobuf serde (Confluent wire) | `sink/kafka/serde` | `ProtoMoltProtobufSerializer`, `ProtoMoltProtobufDeserializer` |
| Kafka Streams `Serde` | `sink/kafka/serde` | `ProtoMoltSerde` |
| Validating gRPC interceptors | `surface/grpc/validation` | `ValidatingServerInterceptor`, `ValidatingClientInterceptor` |
| Micrometer observability bindings | `surface/grpc/validation-micrometer`, `sink/kafka/serde-micrometer` | `MicrometerGrpcValidationMetrics`, `MicrometerSerdeMetrics` |
| Task console at `/console` | `apps/serve` | `ConsoleHandler`, `TaskConsoleApiHandler` |
| Search console, port 8096 | `search/console` | `SearchConsoleServer`, `SearchConsolePage` |
| Parser playground, port 8095 | `parse/playground` | `ParsePlaygroundServer` |
| Zero-dependency record verifier CLI | `apps/record-verifier` | `Main`, `ExternalVerifier` |
| Code generation for 8 languages plus grpc-java | `core/codegen` | `GenerateStubsAction`, protoc as WebAssembly |
| Docker images (serve, cli multi-arch, acp) | `docker-compose.yml`, `deploy/` | services `serve` and `acp` |

Beyond the verb catalog, each platform service is its own surface: intake gRPC
and `POST /v1/intake:upload`, repo gRPC and `POST /v1/documents:upload`, the
parse coordinator, search, metrics, inference, accounts and the Confluence
proxy.

## Annotation families

Nine option namespaces extend `google.protobuf.MessageOptions` and
`FieldOptions`, all allocated out of one contiguous private extension block,
ten numbers per family, field extension first. A tenth vocabulary,
`buf.validate`, is vendored from upstream and uses upstream's numbers.

| # | Family | Extensions | Declares | Runtime consumer |
|---|---|---|---|---|
| 1 | indexing hints (`index.hints.v1`) | `index = 59100471` (field), `index_message = 59100472` (message) | Index field type, stored and indexed flags, name override, vector dims and similarity, HNSW parameters, sub-fields, analyzers, null value, sortable and facetable, map mode, date format and resolution, per-engine escape hatch, block-join role, chunk-and-embed policy, `Any` payload gating | `ProtoOptionsIndexingHintSource` into `IndexMappingFactory` (`search/index/spi/src/main/java/ai/protomolt/proto/search/index/spi/`) |
| 2 | validation (`validate.v1`) | `field = 59100481`, `message = 59100482` | `FieldRules` (37 string tags, numeric, bool, bytes, enum, repeated, map, timestamp, duration, CEL, `ignore_if_zero`, `taxonomy`) and `MessageRules` (CEL, `skip_when`) | `ProtomoltRuleSource` into `ProtoValidator` (`protobuf/validation/src/main/java/ai/protomolt/proto/validate/`) |
| 3 | metadata (`meta.v1`) | `field = 59100491`, `message = 59100492`, `file = 59100563`, `enum_value = 59100564` | Description, display name, owner, license, version notes, sensitivity class, labels, and a round-trip-safe `json_name` | `DescriptorMetadata` (`protobuf/metadata/src/main/java/ai/protomolt/proto/meta/DescriptorMetadata.java`), plus `SchemaInferrer` and `ShapeSynthesizer` |
| 4 | quality (`quality.v1`) | `quality = 59100501` (message only) | CEL-scored dimensions with weights, composed as a weighted mean | `QualityScorer` (`protobuf/quality/src/main/java/ai/protomolt/proto/quality/QualityScorer.java`) |
| 5 | projection (`projection.v1`) | `sources = 59100511` (message), `from = 59100512`, `default_from = 59100513` (field) | Declared source types and per-field provenance: candidate paths, CEL, or a literal | `MessageProjection` (`transform/projection/src/main/java/ai/protomolt/proto/projection/MessageProjection.java`) |
| 6 | LLM (`llm.v1`) | `field = 59100521`, `message = 59100522` | Fill instructions, safeguards, and a volatility flag | `DescriptorLlm` into `InstructionRenderer` (`protobuf/llm`, `protobuf/prompt`) |
| 7 | mesh (`mesh.v1`) | `field = 59100531`, `message = 59100532` | Processing and route profiles by reference, result type, capabilities, recursion limits, LLM permission, PII scan requirement, approval and evidence policy; nine independent field roles | Defined in `mesh/proto/src/main/proto/ai/protomolt/proto/mesh/v1/options.proto` |
| 8 | metric (`metric.v1`) | `metric = 59100541` (field), `metric_message = 59100542` (message) | Member role, aggregate, public name, per-measure row filter, calculated measures, default time grain, subject, identity field, synthetic members | `ProtoOptionsMetricHintSource` into `MetricMapping` (`metric/spi/src/main/java/ai/protomolt/proto/metric/spi/`) |
| 9 | protovalidate (`buf.validate`, vendored) | upstream numbers 1159 and 1160 | The full upstream rule vocabulary, vendored verbatim at v1.2.2 | `ProtovalidateRuleSource`, ServiceLoader-registered (`protobuf/validation-protovalidate`) |

The repository contract takes the next block for one field extension of its
own: `link = 59100551` (`repo/proto/src/main/proto/ai/protomolt/proto/repo/v2/links.proto`) marks a `DocumentLink` field as a
document link and names its relation and allowed target types. Its reader is
`DocumentLinks`
(`repo/admission/src/main/java/ai/protomolt/proto/repo/admission/DocumentLinks.java`),
which admission runs on every CORE schema and payload; the links it finds feed
the catalog edge table and the `ListLinks`, `ResolveLink` and `ListBacklinks`
reads.

CEL expressions in these families are compiled through one CEL module,
`core/cel`. Validation and quality bind the root variable `this`, projection
binds `source`, the mapper binds `input` by default, and the pipeline executor
overrides it to `target`.

Documentation: [validation](transform/validation.md),
[indexing](search/indexing.md), [projection](transform/projection.md),
[quality](transform/quality.md), [metadata](schema/metadata.md),
[masking](transform/masking.md),
[well-known types](design/well-known-types.md),
[metric mapping](design/metric-mapping.md).
