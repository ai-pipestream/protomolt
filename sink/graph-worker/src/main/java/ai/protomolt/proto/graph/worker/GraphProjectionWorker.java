package ai.protomolt.proto.graph.worker;

import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.graph.SnapshotProjector;
import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.v1.GraphPublicationOutcome;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.RevisionSnapshot;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeRequest;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import java.util.List;
import java.util.Objects;

/**
 * Processes ordered {@link DocumentEvent} envelopes ({@code Accessioned}, {@code Tombstoned},
 * {@code PurgeMarked}, and {@code PurgeCompleted}) against a {@link RetainedRevisionReader}
 * and {@link GraphProvider}, committing graph mutations, revision-zero purge fences,
 * processed {@code event_id}s, and partition checkpoints atomically before offsets advance.
 */
public final class GraphProjectionWorker {
    private static final ProtoValidator EVENT_VALIDATOR =
            ProtoValidator.create(List.of(new ProtomoltRuleSource()));

    /** Outcome of processing one {@link DocumentEvent} envelope. */
    public enum StepOutcome {
        REPLACED,
        REPLAYED,
        DELETED,
        PURGE_FENCED,
        SKIPPED_FENCED,
        SKIPPED_DUPLICATE,
        SKIPPED_STALE,
        SKIPPED_UNLISTED_ACCOUNT,
        SKIPPED_PURGED_IN_SOURCE
    }

    /** Event envelope pairing a {@link DocumentEvent} with its optional partition offset coordinate. */
    public record EventEnvelope(DocumentEvent event, String topic, int partition, long offset) {
        public EventEnvelope {
            Objects.requireNonNull(event, "event");
        }

        /** Direct in-process envelope without a Kafka topic/partition coordinate. */
        public static EventEnvelope direct(DocumentEvent event) {
            return new EventEnvelope(event, "", 0, 0L);
        }

        EventCheckpoint toCheckpoint() {
            if (topic == null || topic.isEmpty()) {
                return EventCheckpoint.forEventOnly(event.getEventId());
            }
            return new EventCheckpoint(event.getEventId(), topic, partition, offset + 1L);
        }
    }

    private final RetainedRevisionReader reader;
    private final GraphProvider provider;

    /** Constructs a worker reading from {@code reader} and publishing to {@code provider}. */
    public GraphProjectionWorker(RetainedRevisionReader reader, GraphProvider provider) {
        this.reader = Objects.requireNonNull(reader, "reader");
        this.provider = Objects.requireNonNull(provider, "provider");
    }

    /** Returns the target {@link GraphProvider}. */
    public GraphProvider provider() {
        return provider;
    }

    /** Returns the {@link RetainedRevisionReader}. */
    public RetainedRevisionReader reader() {
        return reader;
    }

    /**
     * Validates and applies one {@link EventEnvelope} atomically to the target {@link GraphProvider}.
     */
    public StepOutcome process(EventEnvelope envelope, Cancellation cancellation) {
        Objects.requireNonNull(envelope, "envelope");
        Objects.requireNonNull(cancellation, "cancellation").check();
        DocumentEvent event = validateEvent(envelope.event());
        EventCheckpoint checkpoint = envelope.toCheckpoint();
        NodeAddress address = event.getAddress();

        if (!reader.isAccountAllowed(address.getAccountId())) {
            provider.recordCheckpoint(checkpoint, cancellation);
            return StepOutcome.SKIPPED_UNLISTED_ACCOUNT;
        }

        if (provider.isEventProcessed(event.getEventId())) {
            if (checkpoint.hasPartitionOffset()) {
                provider.recordCheckpoint(checkpoint, cancellation);
            }
            return StepOutcome.SKIPPED_DUPLICATE;
        }

        String guardIri = SnapshotProjector.graphIri(address);
        return switch (event.getKindCase()) {
            case PURGE_MARKED -> applyPurgeFence(
                    address, guardIri, event.getPurgeMarked().getPurgeId(), checkpoint, cancellation);
            case PURGE_COMPLETED -> applyPurgeFence(
                    address, guardIri, event.getPurgeCompleted().getPurgeId(), checkpoint, cancellation);
            case ACCESSIONED, TOMBSTONED -> applyPositiveRevisionEvent(
                    event, guardIri, checkpoint, cancellation);
            case KIND_NOT_SET -> throw GraphProviderException.invalidArgument(
                    "DocumentEvent has no kind set: " + event.getEventId(), null);
        };
    }

    private StepOutcome applyPurgeFence(
            NodeAddress address,
            String guardIri,
            String purgeId,
            EventCheckpoint checkpoint,
            Cancellation cancellation) {
        PurgeFenceIntent fence = new PurgeFenceIntent(
                RetainedRevisionReader.toCoordinate(address),
                guardIri,
                accountScopedId("purge:", address, purgeId),
                RetainedRevisionReader.allViewGraphIris(address),
                checkpoint);
        provider.fencePurge(fence, cancellation);
        return StepOutcome.PURGE_FENCED;
    }

    private StepOutcome applyPositiveRevisionEvent(
            DocumentEvent event,
            String guardIri,
            EventCheckpoint checkpoint,
            Cancellation cancellation) {
        if (provider.isPurgeFenced(guardIri)) {
            provider.recordCheckpoint(checkpoint, cancellation);
            return StepOutcome.SKIPPED_FENCED;
        }

        RevisionSnapshot snapshot = reader.readRevision(
                event.getAddress(),
                event.getRevision(),
                accountScopedId("event:", event.getAddress(), event.getOperationId()),
                checkpoint,
                cancellation);

        if (snapshot instanceof RevisionSnapshot.PurgedInRepository) {
            provider.recordCheckpoint(checkpoint, cancellation);
            return StepOutcome.SKIPPED_PURGED_IN_SOURCE;
        }

        RevisionSnapshot.Ready ready = (RevisionSnapshot.Ready) snapshot;
        try {
            GraphPublicationReceipt receipt = provider.publishRevision(ready.intent(), cancellation);
            return mapOutcome(receipt.getOutcome());
        } catch (GraphProviderException gpe) {
            if (gpe.isStaleRevision()) {
                provider.recordCheckpoint(checkpoint, cancellation);
                return StepOutcome.SKIPPED_STALE;
            }
            throw gpe;
        }
    }

    /**
     * A bounded, stable ledger ID. Repository operation and purge IDs are unique within an
     * account, but the graph ledger spans all accounts; {@code kind} keeps the two apart.
     */
    private static String accountScopedId(String kind, NodeAddress address, String repositoryId) {
        return kind + MessageFingerprints.fingerprint(GetOperationOutcomeRequest.newBuilder()
                .setAccountId(address.getAccountId())
                .setOperationId(repositoryId)
                .build());
    }

    private static StepOutcome mapOutcome(GraphPublicationOutcome outcome) {
        return switch (outcome) {
            case GRAPH_PUBLICATION_OUTCOME_REPLACED -> StepOutcome.REPLACED;
            case GRAPH_PUBLICATION_OUTCOME_REPLAYED -> StepOutcome.REPLAYED;
            case GRAPH_PUBLICATION_OUTCOME_DELETED -> StepOutcome.DELETED;
            case GRAPH_PUBLICATION_OUTCOME_PURGE_FENCED -> StepOutcome.PURGE_FENCED;
            case GRAPH_PUBLICATION_OUTCOME_SKIPPED_FENCED -> StepOutcome.SKIPPED_FENCED;
            case GRAPH_PUBLICATION_OUTCOME_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalStateException("Unexpected publication outcome: " + outcome);
        };
    }

    private static DocumentEvent validateEvent(DocumentEvent event) {
        if (!event.getUnknownFields().asMap().isEmpty()) {
            throw GraphProviderException.invalidArgument(
                    "Unknown fields in DocumentEvent " + event.getEventId(), null);
        }
        ValidationResult result = EVENT_VALIDATOR.validate(event);
        if (!result.valid()) {
            throw GraphProviderException.invalidArgument("Invalid DocumentEvent: " + result, null);
        }
        return event;
    }
}
