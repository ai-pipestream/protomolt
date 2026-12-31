package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteSummary;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Service provider interface for local and remote RDF graph engines.
 * <p>
 * Providers declare their exact supported capabilities, RDF/SPARQL versions, and resource
 * budgets through {@link #capabilities()}. Any operation outside the declared capability
 * set fails closed with {@code UNIMPLEMENTED} naming the missing capability.
 */
public interface GraphProvider extends AutoCloseable {

    /**
     * Cooperative cancellation signal checked before and during an operation. The provider may ask it
     * from another thread than the one that started the operation.
     */
    @FunctionalInterface
    interface Cancellation {
        /** Uncancelled signal instance. */
        Cancellation NONE = () -> false;

        /** Returns true if the caller cancelled the operation. */
        boolean isCancelled();

        /** Throws {@link GraphProviderException} with {@code CANCELLED} when cancelled or interrupted. */
        default void check() {
            if (isCancelled() || Thread.currentThread().isInterrupted()) {
                throw GraphProviderException.cancelled("Graph provider operation cancelled", null);
            }
        }
    }

    /** Multi-request transactional handle bound to one isolated provider transaction. */
    interface TransactionSession {
        /** Reads a graph or quad pattern inside this transaction. */
        GraphReadResult readGraph(GraphReadSelection selection, Cancellation cancellation);

        /** Writes, replaces, or clears a graph or dataset inside this transaction. */
        GraphWriteSummary writeGraph(GraphWriteCommand command, Cancellation cancellation);

        /** Executes a dataset-restricted SPARQL query inside this transaction. */
        SparqlQueryResult query(SparqlQueryCall call, Cancellation cancellation);

        /** Executes a SPARQL Update inside this write transaction. */
        long update(SparqlUpdateCall call, Cancellation cancellation);
    }

    /** Returns the validated immutable capability declaration of this provider. */
    GraphProviderCapabilities capabilities();

    /** Streams a graph, quad pattern, or dataset under {@link GraphCapability#GRAPH_CAPABILITY_GRAPH_READ}. */
    GraphReadResult readGraph(GraphReadSelection selection, Cancellation cancellation);

    /** Executes an atomic graph write, replace, or clear under {@link GraphCapability#GRAPH_CAPABILITY_GRAPH_STORE_WRITE}. */
    GraphWriteSummary writeGraph(GraphWriteCommand command, Cancellation cancellation);

    /** Evaluates a dataset-restricted SPARQL query under {@link GraphCapability#GRAPH_CAPABILITY_SPARQL_QUERY}. */
    SparqlQueryResult query(SparqlQueryCall call, Cancellation cancellation);

    /** Executes a SPARQL Update under {@link GraphCapability#GRAPH_CAPABILITY_SPARQL_UPDATE}. */
    default long update(SparqlUpdateCall call, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE, capabilities().getProviderName());
    }

    /** Executes {@code work} inside an isolated read transaction under {@link GraphCapability#GRAPH_CAPABILITY_TRANSACTIONS}. */
    default <T> T inReadTransaction(Function<TransactionSession, T> work, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS, capabilities().getProviderName());
    }

    /** Executes {@code work} inside an isolated write transaction under {@link GraphCapability#GRAPH_CAPABILITY_TRANSACTIONS}. */
    default <T> T inWriteTransaction(Function<TransactionSession, T> work, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS, capabilities().getProviderName());
    }

    /** Applies an RDF Patch under {@link GraphCapability#GRAPH_CAPABILITY_PATCH_FEED}. */
    default long applyPatch(List<RdfPatchOperation> operations, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_PATCH_FEED, capabilities().getProviderName());
    }

    /** A registered patch feed. Observe completion to detect a lost stream even when no rows arrive. */
    interface PatchSubscription extends AutoCloseable {
        /**
         * Completes normally on local close or clean end of stream. A stream or subscriber failure
         * completes exceptionally with a {@link GraphProviderException} retaining the cause.
         */
        CompletionStage<Void> completion();

        /**
         * Prevents new deliveries without waiting for an active subscriber callback. Completion
         * follows that callback's return. Repeated calls leave the first terminal result intact.
         */
        @Override
        void close();
    }

    /**
     * Subscribes to committed RDF patches under {@link GraphCapability#GRAPH_CAPABILITY_PATCH_FEED}.
     * Registration failures are thrown here. Later failures reach {@link PatchSubscription#completion()}.
     */
    default PatchSubscription subscribePatches(
            GraphTargetSpec graphFilter, Consumer<List<RdfPatchOperation>> subscriber) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_PATCH_FEED, capabilities().getProviderName());
    }

    /**
     * Atomically applies a repository-aware revision publication (or tombstone deletion),
     * revision guard check, and optional feed checkpoint in one provider transaction.
     */
    default GraphPublicationReceipt publishRevision(PublicationIntent intent, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, capabilities().getProviderName());
    }

    /**
     * Atomically erases all views of a purged document, writes a permanent revision-zero
     * purge fence in the control graph, and commits any attached feed checkpoint.
     */
    default GraphPublicationReceipt fencePurge(PurgeFenceIntent intent, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, capabilities().getProviderName());
    }

    /** Checks whether {@code eventId} was already committed in the provider control store. */
    default boolean isEventProcessed(String eventId) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, capabilities().getProviderName());
    }

    /** Checks whether {@code documentGuardIri} carries a permanent revision-zero purge fence. */
    default boolean isPurgeFenced(String documentGuardIri) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, capabilities().getProviderName());
    }

    /** Reads the committed next-offset checkpoint for {@code (topic, partition)} if present. */
    default OptionalLong partitionCheckpoint(String topic, int partition) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, capabilities().getProviderName());
    }

    /**
     * Advances a completed scan's next offset without recording a processed event.
     * A concurrent consumer's higher checkpoint must survive the same transaction.
     */
    default void advancePartitionCheckpoint(String topic, int partition, long nextOffset, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, capabilities().getProviderName());
    }

    /** Atomically records a deduplicated or skipped event checkpoint in the control store. */
    default void recordCheckpoint(EventCheckpoint checkpoint, Cancellation cancellation) {
        throw GraphProviderException.unimplemented(
                GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, capabilities().getProviderName());
    }

    @Override
    void close();
}
