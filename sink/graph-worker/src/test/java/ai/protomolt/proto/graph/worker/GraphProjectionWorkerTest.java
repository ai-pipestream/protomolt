package ai.protomolt.proto.graph.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.graph.JenaGraphProvider;
import ai.protomolt.proto.graph.SnapshotProjector;
import ai.protomolt.proto.graph.SnapshotProjector.View;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.worker.GraphProjectionWorker.EventEnvelope;
import ai.protomolt.proto.graph.worker.GraphProjectionWorker.StepOutcome;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.Config;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.DocumentReadPort;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.repo.v2.Accessioned;
import ai.protomolt.proto.repo.v2.ChangeKind;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentSummary;
import ai.protomolt.proto.repo.v2.GetManifestRequest;
import ai.protomolt.proto.repo.v2.GetManifestResponse;
import ai.protomolt.proto.repo.v2.GetSchemaDescriptorRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import ai.protomolt.proto.repo.v2.ListLinksRequest;
import ai.protomolt.proto.repo.v2.ListLinksResponse;
import ai.protomolt.proto.repo.v2.PartChange;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.PurgeCompleted;
import ai.protomolt.proto.repo.v2.PurgeMarked;
import ai.protomolt.proto.repo.v2.ReadComplete;
import ai.protomolt.proto.repo.v2.ReadDocumentRequest;
import ai.protomolt.proto.repo.v2.ReadDocumentResponse;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.Tombstoned;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

class GraphProjectionWorkerTest {

    private static final PartSelector CORE =
            PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE).build();
    private static final NodeAddress DOC_A = NodeAddress.newBuilder()
            .setAccountId("acct-1")
            .setGraphId("intake:acct-1")
            .setGraphAddressId("ds-1")
            .setDocId("doc-a")
            .build();

    @Test
    void backfillDistinguishesTheSameDocumentIdInTwoDatasourcesOnReplay() throws Exception {
        var store = new InMemoryReadPort();
        var other = DOC_A.toBuilder().setGraphAddressId("ds-2").build();
        store.putLiveRevision(DOC_A, 1L, "First");
        store.putLiveRevision(other, 1L, "Second");
        var reader = new RetainedRevisionReader(store,
                new Config("map-v1", Map.of(), Set.of(DOC_A.getAccountId()), null, null));
        try (var provider = JenaGraphProvider.createInMemory(JenaGraphProvider.defaultCapabilities("jena-mem"))) {
            var backfill = new GraphBackfillCoordinator(new GraphProjectionWorker(reader, provider));
            for (int scan = 0; scan < 2; scan++) {
                var report = backfill.backfillWithFeedWindow(List.of(), null, Cancellation.NONE);
                assertThat(report.projectedFromScan()).isEqualTo(2);
                for (var address : List.of(DOC_A, other)) {
                    var target = GraphTargetSpec.namedGraph(SnapshotProjector.graphIri(address, View.LINKS));
                    assertThat(provider.readGraph(new GraphReadSelection.TargetGraph(target, false),
                            Cancellation.NONE).exists()).isTrue();
                }
            }
        }
    }

    @Test
    void livePublicationScopesOperationIdsToAnAccountAndRejectsConflictingReuse() throws Exception {
        var store = new InMemoryReadPort();
        var other = DOC_A.toBuilder().setAccountId("acct-2").setGraphId("intake:acct-2").build();
        store.putLiveRevision(DOC_A, 1L, "First");
        store.putLiveRevision(other, 1L, "Second");
        store.putLiveRevision(DOC_A, 2L, "Conflicting reuse");
        var reader = new RetainedRevisionReader(store,
                new Config("map-v1", Map.of(), Set.of("acct-1", "acct-2"), null, null));
        try (var provider = JenaGraphProvider.createInMemory(JenaGraphProvider.defaultCapabilities("jena-mem"))) {
            var worker = new GraphProjectionWorker(reader, provider);
            var first = accessionEvent("evt-a", DOC_A, 1L, "shared");
            var second = accessionEvent("evt-b", other, 1L, "shared");
            assertThat(worker.process(new EventEnvelope(first, "outbox", 0, 0L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.REPLACED);
            assertThat(worker.process(new EventEnvelope(second, "outbox", 0, 1L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.REPLACED);
            assertThat(worker.process(new EventEnvelope(second, "outbox", 0, 2L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.SKIPPED_DUPLICATE);
            var conflict = accessionEvent("evt-c", DOC_A, 2L, "shared");
            assertThatThrownBy(() -> worker.process(new EventEnvelope(conflict, "outbox", 0, 3L), Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.FAILED_PRECONDITION));
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(3L));
        }
    }

    @Test
    void purgesScopePurgeIdsToAnAccountAndRejectConflictingReuse() throws Exception {
        var store = new InMemoryReadPort();
        var other = DOC_A.toBuilder().setAccountId("acct-2").setGraphId("intake:acct-2").build();
        var sibling = DOC_A.toBuilder().setDocId("doc-b").build();
        for (var address : List.of(DOC_A, other, sibling)) {
            store.putLiveRevision(address, 1L, "Purged later");
        }
        var reader = new RetainedRevisionReader(store,
                new Config("map-v1", Map.of(), Set.of("acct-1", "acct-2"), null, null));
        try (var provider = JenaGraphProvider.createInMemory(JenaGraphProvider.defaultCapabilities("jena-mem"))) {
            var worker = new GraphProjectionWorker(reader, provider);
            // The live operation ID equals the purge ID: the two kinds never share a ledger entry.
            worker.process(new EventEnvelope(accessionEvent("evt-1", DOC_A, 1L, "shared"), "outbox", 0, 0L),
                    Cancellation.NONE);
            worker.process(new EventEnvelope(accessionEvent("evt-2", other, 1L, "shared"), "outbox", 0, 1L),
                    Cancellation.NONE);
            worker.process(new EventEnvelope(accessionEvent("evt-3", sibling, 1L, "op-b"), "outbox", 0, 2L),
                    Cancellation.NONE);

            long offset = 3L;
            for (var address : List.of(DOC_A, other)) {
                var marked = purgeEvent("mark-" + address.getAccountId(), address)
                        .setPurgeMarked(PurgeMarked.newBuilder().setPurgeId("shared")).build();
                var completed = purgeEvent("done-" + address.getAccountId(), address)
                        .setPurgeCompleted(PurgeCompleted.newBuilder().setPurgeId("shared")).build();
                for (var event : List.of(marked, completed)) {
                    assertThat(worker.process(new EventEnvelope(event, "outbox", 0, offset++), Cancellation.NONE))
                            .isEqualTo(StepOutcome.PURGE_FENCED);
                }
                assertThat(provider.isPurgeFenced(SnapshotProjector.graphIri(address))).isTrue();
                assertThat(linksGraphExists(provider, address)).isFalse();
            }
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(7L));

            // One account cannot use the same purge ID for a second document.
            var conflict = purgeEvent("mark-conflict", sibling)
                    .setPurgeMarked(PurgeMarked.newBuilder().setPurgeId("shared")).build();
            assertThatThrownBy(() -> worker.process(new EventEnvelope(conflict, "outbox", 0, 7L), Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.FAILED_PRECONDITION));
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(7L));
            assertThat(linksGraphExists(provider, sibling)).isTrue();
        }
    }

    private static DocumentEvent.Builder purgeEvent(String eventId, NodeAddress address) {
        return DocumentEvent.newBuilder().setEventId(eventId).setAddress(address)
                .setOccurredAt(Timestamp.newBuilder().setSeconds(100L));
    }

    private static boolean linksGraphExists(JenaGraphProvider provider, NodeAddress address) {
        var target = GraphTargetSpec.namedGraph(SnapshotProjector.graphIri(address, View.LINKS));
        return provider.readGraph(new GraphReadSelection.TargetGraph(target, false), Cancellation.NONE).exists();
    }

    @Test
    void rejectsATombstoneForAnotherAddressOrRevisionBeforePublishing() {
        var store = new InMemoryReadPort();
        var reader = new RetainedRevisionReader(store,
                new Config("map-v1", Map.of(), Set.of(DOC_A.getAccountId()), null, null));
        store.putTombstone(DOC_A, 2L);
        var revisions = store.byDoc.get(InMemoryReadPort.key(DOC_A));
        var original = revisions.get(2L);
        NodeAddress other = DOC_A.toBuilder().setDocId("doc-b").build();
        for (var wrong : List.of(
                original.manifest().toBuilder().setAddress(other).build(),
                original.manifest().toBuilder().setRevision(3L).build())) {
            revisions.put(2L, new InMemoryReadPort.StoredRev(
                    wrong, original.validation(), original.coreBytes()));
            assertThatThrownBy(() -> reader.readRevision(DOC_A, 2L, "op-a2", null, Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.DATA_LOSS));
        }
    }

    @Test
    void enforcesPurgeFencingDeduplicationStaleSkipAllowlistAndDataLossChecks() throws Exception {
        var store = new InMemoryReadPort();
        store.putLiveRevision(DOC_A, 1L, "First");
        store.putLiveRevision(DOC_A, 2L, "Second");

        var readerConfig = new Config(
                "map-v1",
                Map.of("references", "https://example.org/cites"),
                Set.of("acct-1"),
                null,
                null);
        var reader = new RetainedRevisionReader(store, readerConfig);

        try (var provider = JenaGraphProvider.createInMemory(
                JenaGraphProvider.defaultCapabilities("jena-mem"))) {
            var worker = new GraphProjectionWorker(reader, provider);

            // 1. Project revision 2 first, then verify duplicate event_id and stale revision 1 handling.
            DocumentEvent evtRev2 = accessionEvent("evt-a2", DOC_A, 2L, "op-a2");
            assertThat(worker.process(new EventEnvelope(evtRev2, "outbox", 0, 0L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.REPLACED);
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(1L));

            assertThat(worker.process(new EventEnvelope(evtRev2, "outbox", 0, 1L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.SKIPPED_DUPLICATE);
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(2L));

            DocumentEvent staleRev1 = accessionEvent("evt-a1-delayed", DOC_A, 1L, "op-a1");
            assertThat(worker.process(new EventEnvelope(staleRev1, "outbox", 0, 2L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.SKIPPED_STALE);

            // 2. Unlisted account is skipped cleanly while advancing partition checkpoint.
            NodeAddress unlisted = DOC_A.toBuilder().setAccountId("other-acct").build();
            DocumentEvent foreignEvt = accessionEvent("evt-foreign", unlisted, 1L, "op-f1");
            assertThat(worker.process(new EventEnvelope(foreignEvt, "outbox", 0, 3L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.SKIPPED_UNLISTED_ACCOUNT);
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(4L));

            // 3. Missing exact revision on an unpurged live document fails closed with DATA_LOSS.
            DocumentEvent missingRev99 = accessionEvent("evt-missing-99", DOC_A, 99L, "op-99");
            assertThatThrownBy(() -> worker.process(
                            new EventEnvelope(missingRev99, "outbox", 0, 4L), Cancellation.NONE))
                    .isInstanceOf(GraphProviderException.class)
                    .satisfies(err -> assertThat(((GraphProviderException) err).code())
                            .isEqualTo(Status.Code.DATA_LOSS));
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(4L));

            // 4. Revision-zero PurgeMarked and PurgeCompleted erase all views and fence delayed events.
            DocumentEvent purgeMarked = DocumentEvent.newBuilder()
                    .setEventId("evt-purge-mark")
                    .setAddress(DOC_A)
                    .setRevision(0L)
                    .setOccurredAt(Timestamp.newBuilder().setSeconds(100L))
                    .setPurgeMarked(PurgeMarked.newBuilder().setPurgeId("purge-1").setReferencesPurged(2))
                    .build();
            assertThat(worker.process(new EventEnvelope(purgeMarked, "outbox", 0, 4L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.PURGE_FENCED);
            assertThat(provider.readGraph(
                            new GraphReadSelection.TargetGraph(
                                    GraphTargetSpec.namedGraph(SnapshotProjector.graphIri(DOC_A, View.LINKS)),
                                    false),
                            Cancellation.NONE)
                    .exists()).isFalse();

            DocumentEvent purgeCompleted = DocumentEvent.newBuilder()
                    .setEventId("evt-purge-done")
                    .setAddress(DOC_A)
                    .setRevision(0L)
                    .setOccurredAt(Timestamp.newBuilder().setSeconds(101L))
                    .setPurgeCompleted(PurgeCompleted.newBuilder().setPurgeId("purge-1").setObjectsDeleted(2))
                    .build();
            assertThat(worker.process(new EventEnvelope(purgeCompleted, "outbox", 0, 5L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.PURGE_FENCED);

            // Delayed historical revision 2 or tombstone 3 after purge is permanently fenced.
            store.putTombstone(DOC_A, 3L);
            DocumentEvent delayedTombstone = DocumentEvent.newBuilder()
                    .setEventId("evt-delayed-del")
                    .setAddress(DOC_A)
                    .setRevision(3L)
                    .setOperationId("op-del-3")
                    .setOccurredAt(Timestamp.newBuilder().setSeconds(102L))
                    .setTombstoned(Tombstoned.newBuilder().setReason("obsolete"))
                    .build();
            assertThat(worker.process(new EventEnvelope(delayedTombstone, "outbox", 0, 6L), Cancellation.NONE))
                    .isEqualTo(StepOutcome.SKIPPED_FENCED);
            assertThat(provider.partitionCheckpoint("outbox", 0)).isEqualTo(OptionalLong.of(7L));
        }
    }

    private static ReadDocumentResponse manifestFrame(DocumentManifest manifest) {
        var streamManifest = manifest.toBuilder();
        streamManifest.getPartsBuilder(0).setContentIncluded(true);
        return ReadDocumentResponse.newBuilder().setManifest(streamManifest).build();
    }

    @Test
    void rejectsDuplicateManifestSelectorsBeforeOpeningThePartStream() throws Exception {
        var store = new InMemoryReadPort();
        store.putLiveRevision(DOC_A, 1L, "Duplicate");
        var revisions = store.byDoc.get(InMemoryReadPort.key(DOC_A));
        var pinned = revisions.get(1L);
        var repeated = pinned.manifest().toBuilder().addParts(pinned.manifest().getParts(0)).build();
        revisions.put(1L, new InMemoryReadPort.StoredRev(repeated, pinned.validation(), pinned.coreBytes()));
        var port = overrideStream(store, req -> {
            throw new AssertionError("Invalid manifest must fail before ReadDocument");
        });
        var config = new Config("map-v1", Map.of(), Set.of(DOC_A.getAccountId()), null, null);
        assertThatThrownBy(() -> new RetainedRevisionReader(port, config)
                        .readRevision(DOC_A, 1L, "duplicate", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        error -> assertThat(error.code()).isEqualTo(Status.Code.DATA_LOSS));
    }

    @TestFactory
    List<DynamicTest> rejectsMalformedStreamEvenWhenCoreBytesMatchThePinnedDigest() throws Exception {
        var store = new InMemoryReadPort();
        store.putLiveRevision(DOC_A, 1L, "Pinned");
        var revision = store.byDoc.get(InMemoryReadPort.key(DOC_A)).get(1L);
        var header = manifestFrame(revision.manifest());
        var wrongRevision = manifestFrame(revision.manifest().toBuilder().setRevision(2L).build());
        var unselected = ReadDocumentResponse.newBuilder().setManifest(revision.manifest()).build();
        var data = ReadDocumentResponse.newBuilder().setPartData(PartData.newBuilder()
                .setSelector(CORE).setData(revision.coreBytes()).setLast(true)).build();
        var unfinished = data.toBuilder().setPartData(data.getPartData().toBuilder().setLast(false)).build();
        var end = ReadDocumentResponse.newBuilder().setComplete(ReadComplete.getDefaultInstance()).build();
        var cases = Map.of(
                "no header", List.of(data, end),
                "repeated header", List.of(header, header, data, end),
                "different revision", List.of(wrongRevision, data, end),
                "missing selection flag", List.of(unselected, data, end),
                "unset frame", List.of(header, ReadDocumentResponse.getDefaultInstance(), data, end),
                "no final chunk", List.of(header, unfinished, end),
                "second final chunk", List.of(header, data, data, end),
                "missing completion", List.of(header, data),
                "second completion", List.of(header, data, end, end));
        var config = new Config("map-v1", Map.of(), Set.of(DOC_A.getAccountId()), null, null);
        return cases.entrySet().stream().map(test -> DynamicTest.dynamicTest(test.getKey(), () -> {
            var reader = new RetainedRevisionReader(overrideStream(store, req -> test.getValue().iterator()), config);
            assertThatThrownBy(() -> reader.readRevision(DOC_A, 1L, "pinned", null, Cancellation.NONE))
                    .isInstanceOfSatisfying(GraphProviderException.class,
                            error -> assertThat(error.code()).isEqualTo(Status.Code.DATA_LOSS));
        })).toList();
    }

    @Test
    void rejectsOversizedChunksUnexpectedSelectorsLengthMismatchAndTrailingFrames() throws Exception {
        var baseStore = new InMemoryReadPort();
        baseStore.putLiveRevision(DOC_A, 1L, "Bounded-Doc");
        var stored = baseStore.byDoc.get(InMemoryReadPort.key(DOC_A)).get(1L);
        var config = new Config("map-v1", Map.of(), Set.of(DOC_A.getAccountId()), null, null);
        ByteString validBytes = stored.coreBytes();

        // 1. Oversized chunk exceeding maxFragmentBytes is rejected before buffering subsequent frames.
        var tightLimits = new DocumentSchemaAdmission.Limits(
                4, validBytes.size(), 4, 1024L, 4, 1024L, validBytes.size(), 1000L, 16, 100);
        var framesRead = new int[1];
        DocumentReadPort oversizedPort = overrideStream(baseStore, req -> new Iterator<>() {
            private final List<ReadDocumentResponse> frames = List.of(
                    manifestFrame(stored.manifest()),
                    ReadDocumentResponse.newBuilder()
                            .setPartData(PartData.newBuilder()
                                    .setSelector(CORE)
                                    .setOffset(0L)
                                    .setData(ByteString.copyFrom(new byte[validBytes.size() + 1]))
                                    .setLast(false))
                            .build(),
                    ReadDocumentResponse.newBuilder()
                            .setComplete(ReadComplete.getDefaultInstance())
                            .build());
            private int idx;

            @Override
            public boolean hasNext() {
                return idx < frames.size();
            }

            @Override
            public ReadDocumentResponse next() {
                framesRead[0]++;
                return frames.get(idx++);
            }
        });
        var tightReader = new RetainedRevisionReader(oversizedPort, config, tightLimits, bytes -> () -> {});
        assertThatThrownBy(() -> tightReader.readRevision(DOC_A, 1L, "op-oversize", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        err -> assertThat(err.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
        assertThat(framesRead[0]).isEqualTo(2);

        // 2. Unexpected/unrequested selector frame is rejected immediately with DATA_LOSS.
        PartSelector unrequested = PartSelector.newBuilder()
                .setPart(DocumentPart.DOCUMENT_PART_PARSED)
                .build();
        DocumentReadPort unexpectedSelectorPort = overrideStream(baseStore, req -> List.of(
                manifestFrame(stored.manifest()),
                ReadDocumentResponse.newBuilder()
                        .setPartData(PartData.newBuilder()
                                .setSelector(unrequested)
                                .setOffset(0L)
                                .setData(ByteString.copyFromUtf8("unexpected"))
                                .setLast(true))
                        .build(),
                ReadDocumentResponse.newBuilder().setComplete(ReadComplete.getDefaultInstance()).build())
                .iterator());
        var reader = new RetainedRevisionReader(unexpectedSelectorPort, config);
        assertThatThrownBy(() -> reader.readRevision(DOC_A, 1L, "op-unreq", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        err -> assertThat(err.code()).isEqualTo(Status.Code.DATA_LOSS));

        // 3. Length mismatch (truncated part marked last=true) is rejected with DATA_LOSS.
        DocumentReadPort truncatedPort = overrideStream(baseStore, req -> List.of(
                manifestFrame(stored.manifest()),
                ReadDocumentResponse.newBuilder()
                        .setPartData(PartData.newBuilder()
                                .setSelector(CORE)
                                .setOffset(0L)
                                .setData(validBytes.substring(0, validBytes.size() - 1))
                                .setLast(true))
                        .build(),
                ReadDocumentResponse.newBuilder().setComplete(ReadComplete.getDefaultInstance()).build())
                .iterator());
        assertThatThrownBy(() -> new RetainedRevisionReader(truncatedPort, config)
                        .readRevision(DOC_A, 1L, "op-trunc", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        err -> assertThat(err.code()).isEqualTo(Status.Code.DATA_LOSS));

        // 4. Trailing frame after ReadComplete is rejected with DATA_LOSS.
        DocumentReadPort trailingPort = overrideStream(baseStore, req -> List.of(
                manifestFrame(stored.manifest()),
                ReadDocumentResponse.newBuilder()
                        .setPartData(PartData.newBuilder()
                                .setSelector(CORE)
                                .setOffset(0L)
                                .setData(validBytes)
                                .setLast(true))
                        .build(),
                ReadDocumentResponse.newBuilder().setComplete(ReadComplete.getDefaultInstance()).build(),
                ReadDocumentResponse.newBuilder()
                        .setPartData(PartData.newBuilder()
                                .setSelector(CORE)
                                .setOffset(validBytes.size())
                                .setData(ByteString.copyFromUtf8("x"))
                                .setLast(true))
                        .build())
                .iterator());
        assertThatThrownBy(() -> new RetainedRevisionReader(trailingPort, config)
                        .readRevision(DOC_A, 1L, "op-trailing", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        err -> assertThat(err.code()).isEqualTo(Status.Code.DATA_LOSS));
    }

    @Test
    void rejectsSha256MismatchAndManifestDeclaredOversizeBeforeReadingStream() throws Exception {
        var baseStore = new InMemoryReadPort();
        baseStore.putLiveRevision(DOC_A, 1L, "Digest-And-Manifest-Bounds");
        var stored = baseStore.byDoc.get(InMemoryReadPort.key(DOC_A)).get(1L);
        var config = new Config("map-v1", Map.of(), Set.of(DOC_A.getAccountId()), null, null);
        ByteString validBytes = stored.coreBytes();

        // 1. Same-length bit-flipped payload passes length check and fails specifically on SHA-256 mismatch.
        byte[] flipped = validBytes.toByteArray();
        flipped[flipped.length - 1] = (byte) (flipped[flipped.length - 1] ^ 0xFF);
        ByteString corruptedSameLength = ByteString.copyFrom(flipped);
        assertThat(corruptedSameLength.size()).isEqualTo(validBytes.size());
        DocumentReadPort corruptedPort = overrideStream(baseStore, req -> List.of(
                manifestFrame(stored.manifest()),
                ReadDocumentResponse.newBuilder()
                        .setPartData(PartData.newBuilder()
                                .setSelector(CORE)
                                .setOffset(0L)
                                .setData(corruptedSameLength)
                                .setLast(true))
                        .build(),
                ReadDocumentResponse.newBuilder().setComplete(ReadComplete.getDefaultInstance()).build())
                .iterator());
        assertThatThrownBy(() -> new RetainedRevisionReader(corruptedPort, config)
                        .readRevision(DOC_A, 1L, "op-bad-sha", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        err -> assertThat(err.code()).isEqualTo(Status.Code.DATA_LOSS));

        // 2. Manifest-declared oversize rejects with RESOURCE_EXHAUSTED before opening readDocument stream.
        var streamOpened = new int[1];
        DocumentReadPort countingPort = overrideStream(baseStore, req -> {
            streamOpened[0]++;
            return baseStore.readDocument(req);
        });
        var belowFragmentLimit = new DocumentSchemaAdmission.Limits(
                4, validBytes.size() - 1L, 4, 1024L, 4, 1024L, 1024, 1000L, 16, 100);
        assertThatThrownBy(() -> new RetainedRevisionReader(
                        countingPort, config, belowFragmentLimit, bytes -> () -> {})
                        .readRevision(DOC_A, 1L, "op-manifest-frag", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        err -> assertThat(err.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
        assertThat(streamOpened[0]).isZero();

        // 3. Cumulative maxDecodedBytes exceeded in manifest rejects before opening readDocument stream.
        var belowDecodedLimit = new DocumentSchemaAdmission.Limits(
                4, 1024L, 4, 1024L, 4, 1024L, validBytes.size() - 1, 1000L, 16, 100);
        assertThatThrownBy(() -> new RetainedRevisionReader(
                        countingPort, config, belowDecodedLimit, bytes -> () -> {})
                        .readRevision(DOC_A, 1L, "op-manifest-decoded", null, Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        err -> assertThat(err.code()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
        assertThat(streamOpened[0]).isZero();
    }

    private static DocumentReadPort overrideStream(
            DocumentReadPort delegate,
            java.util.function.Function<ReadDocumentRequest, Iterator<ReadDocumentResponse>> streamFn) {
        return new DocumentReadPort() {
            @Override
            public GetManifestResponse getManifest(GetManifestRequest request) {
                return delegate.getManifest(request);
            }

            @Override
            public Iterator<ReadDocumentResponse> readDocument(ReadDocumentRequest request) {
                return streamFn.apply(request);
            }

            @Override
            public ListLinksResponse listLinks(ListLinksRequest request) {
                return delegate.listLinks(request);
            }

            @Override
            public ByteString getSchemaDescriptor(GetSchemaDescriptorRequest request) {
                return delegate.getSchemaDescriptor(request);
            }

            @Override
            public ListDocumentsResponse listDocuments(ListDocumentsRequest request) {
                return delegate.listDocuments(request);
            }
        };
    }

    private static DocumentEvent accessionEvent(
            String eventId, NodeAddress address, long revision, String operationId) {
        return DocumentEvent.newBuilder()
                .setEventId(eventId)
                .setAddress(address)
                .setRevision(revision)
                .setOperationId(operationId)
                .setOccurredAt(Timestamp.newBuilder().setSeconds(10L + revision))
                .setAccessioned(Accessioned.newBuilder()
                        .setValidationStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                        .addChanges(PartChange.newBuilder()
                                .setSelector(CORE)
                                .setKind(ChangeKind.CHANGE_KIND_ADDED)
                                .setSha256("a".repeat(64))))
                .build();
    }

    private static final class InMemoryReadPort implements DocumentReadPort {
        private final ByteString docClosure =
                DescriptorFingerprints.closure(Document.getDescriptor()).toByteString();
        private final String docClosureSha = sha256(docClosure);
        private final Map<String, Map<Long, StoredRev>> byDoc = new LinkedHashMap<>();

        private record StoredRev(DocumentManifest manifest, RevisionValidation validation, ByteString coreBytes) {}

        void putLiveRevision(NodeAddress address, long revision, String title) throws Exception {
            Document doc = Document.newBuilder()
                    .setDocId(address.getDocId())
                    .setOwnership(OwnershipContext.newBuilder()
                            .setAccountId(address.getAccountId())
                            .setDatasourceId(address.getGraphAddressId()))
                    .setSearchMetadata(ai.protomolt.proto.repo.v1.SearchMetadata.newBuilder().setTitle(title))
                    .build();
            ByteString bytes = doc.toByteString();
            String partSha = sha256(bytes);
            DocumentManifest manifest = DocumentManifest.newBuilder()
                    .setAddress(address)
                    .setRevision(revision)
                    .setCommittedAt(Timestamp.newBuilder().setSeconds(revision))
                    .addParts(PartManifestEntry.newBuilder()
                            .setSelector(CORE)
                            .setState(PartState.PART_STATE_PRESENT)
                            .setSizeBytes(bytes.size())
                            .setSha256(partSha))
                    .build();
            RevisionValidation validation = RevisionValidation.newBuilder()
                    .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                    .setValidatorProfile("protomolt-v2")
                    .setCandidateSha256("b".repeat(64))
                    .addPartSchemas(PartSchemaBinding.newBuilder()
                            .setPart(CORE)
                            .setFragmentSchema(RepositorySchemaAssetReference.newBuilder()
                                    .setTypeUrl("type.googleapis.com/" + Document.getDescriptor().getFullName())
                                    .setDescriptorSha256(docClosureSha)
                                    .setMetadataCodec("repository-schema-asset")
                                    .setMetadataVersion(1)
                                    .setMetadataSha256("c".repeat(64))))
                    .build();
            byDoc.computeIfAbsent(key(address), ignored -> new LinkedHashMap<>())
                    .put(revision, new StoredRev(manifest, validation, bytes));
        }

        void putTombstone(NodeAddress address, long revision) {
            DocumentManifest manifest = DocumentManifest.newBuilder()
                    .setAddress(address)
                    .setRevision(revision)
                    .setTombstone(true)
                    .setCommittedAt(Timestamp.newBuilder().setSeconds(revision))
                    .build();
            RevisionValidation validation = RevisionValidation.newBuilder()
                    .setStatus(ValidationStatus.VALIDATION_STATUS_NOT_APPLICABLE)
                    .build();
            byDoc.computeIfAbsent(key(address), ignored -> new LinkedHashMap<>())
                    .put(revision, new StoredRev(manifest, validation, ByteString.EMPTY));
        }

        @Override
        public GetManifestResponse getManifest(GetManifestRequest request) {
            Map<Long, StoredRev> revs = byDoc.get(key(request.getAddress()));
            if (revs == null || revs.isEmpty()) {
                throw Status.NOT_FOUND.asRuntimeException();
            }
            long targetRev = request.getRevision().hasRevision()
                    ? request.getRevision().getRevision()
                    : revs.keySet().stream().mapToLong(Long::longValue).max().orElseThrow();
            StoredRev found = revs.get(targetRev);
            if (found == null) {
                throw Status.NOT_FOUND.asRuntimeException();
            }
            return GetManifestResponse.newBuilder()
                    .setManifest(found.manifest())
                    .setValidation(found.validation())
                    .build();
        }

        @Override
        public Iterator<ReadDocumentResponse> readDocument(ReadDocumentRequest request) {
            GetManifestResponse m = getManifest(GetManifestRequest.newBuilder()
                    .setAddress(request.getAddress())
                    .setRevision(request.getRevision())
                    .build());
            StoredRev found = byDoc.get(key(request.getAddress())).get(m.getManifest().getRevision());
            return List.of(
                    manifestFrame(found.manifest()),
                    ReadDocumentResponse.newBuilder()
                            .setPartData(PartData.newBuilder()
                                    .setSelector(CORE)
                                    .setOffset(0L)
                                    .setData(found.coreBytes())
                                    .setLast(true))
                            .build(),
                    ReadDocumentResponse.newBuilder()
                            .setComplete(ReadComplete.getDefaultInstance())
                            .build())
                    .iterator();
        }

        @Override
        public ListLinksResponse listLinks(ListLinksRequest request) {
            GetManifestResponse m = getManifest(GetManifestRequest.newBuilder()
                    .setAddress(request.getAddress())
                    .setRevision(request.getRevision())
                    .build());
            return ListLinksResponse.newBuilder().setRevision(m.getManifest().getRevision()).build();
        }

        @Override
        public ByteString getSchemaDescriptor(GetSchemaDescriptorRequest request) {
            if (!docClosureSha.equals(request.getDescriptorSha256())) {
                throw Status.NOT_FOUND.asRuntimeException();
            }
            return docClosure;
        }

        @Override
        public ListDocumentsResponse listDocuments(ListDocumentsRequest request) {
            var builder = ListDocumentsResponse.newBuilder();
            byDoc.values().forEach(revs -> {
                long max = revs.keySet().stream().mapToLong(Long::longValue).max().orElse(0L);
                StoredRev latest = revs.get(max);
                if (latest != null && latest.manifest().getAddress().getAccountId().equals(request.getAccountId())) {
                    if (!latest.manifest().getTombstone() || request.getIncludeTombstoned()) {
                        builder.addDocuments(DocumentSummary.newBuilder()
                                .setAddress(latest.manifest().getAddress())
                                .setRevision(max)
                                .setTombstone(latest.manifest().getTombstone())
                                .setCommittedAt(latest.manifest().getCommittedAt()));
                    }
                }
            });
            return builder.build();
        }

        private static String key(NodeAddress a) {
            return a.getAccountId() + "|" + a.getGraphId() + "|" + a.getGraphAddressId() + "|" + a.getDocId();
        }

        private static String sha256(ByteString bytes) {
            try {
                MessageDigest md = MessageDigest.getInstance("SHA-256");
                md.update(bytes.asReadOnlyByteBuffer());
                return HexFormat.of().formatHex(md.digest());
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }
    }
}
