# Live Outbox/Kafka graph projection worker and backfill coordinator

`:protomolt-graph-worker` (`sink/graph-worker`) connects `DocumentEvent` streams published
with `KafkaOutboxPublisher` framing and exact-revision `DocumentService` retained reads
(`RetainedRevisionReader`) to any `GraphProvider` supporting `GRAPH_CAPABILITY_REPOSITORY_PUBLICATION`
(local TDB2 `JenaGraphProvider` or remote `GrpcGraphProvider` over `RdfDatasetService`).

- `GraphProjectionWorker` atomically commits derived `links`, `concepts`, and `scheme` view
  graphs, revision guards, processed `event_id` records, and partition checkpoints in the
  provider control store before offsets are acknowledged.
- Revision-zero `PurgeMarked` and `PurgeCompleted` events erase all view graphs of the purged
  document and write a permanent purge fence in the control graph so delayed historical
  events return `SKIPPED_FENCED` and never resurrect purged triples.
- `GraphBackfillCoordinator` captures feed watermarks around paginated `ListDocuments`
  scans and replays concurrent feed events up to the post-scan high-water mark so rebuilt
  datasets converge deterministically with the live stream.
