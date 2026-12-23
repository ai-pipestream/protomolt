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
- Live operation IDs and purge IDs are scoped to the repository account before they reach the
  dataset-wide operation ledger, because two accounts may use the same ID.
- `GraphBackfillCoordinator` captures feed watermarks around paginated `ListDocuments`
  scans and replays concurrent feed events up to the post-scan high-water mark so rebuilt
  datasets converge deterministically with the live stream.
- The Kafka consumer runs with `auto.offset.reset=none` and starts each assigned partition at
  its saved graph checkpoint. A checkpoint below the partition's retained log start fails
  with `DATA_LOSS` (`UNAVAILABLE` when the log start is unknown) instead of skipping ahead:
  rebuild the graph into a fresh dataset and backfill it. A topic with no partitions fails
  with `NOT_FOUND`; the worker never assumes partition 0.
- A stale revision is recognized by `GraphProviderException.isStaleRevision()`, not by the
  message text.
