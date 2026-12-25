package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.SparqlDatasetAuthorizer.AuthorizedQuery;
import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteSummary;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import ai.protomolt.proto.graph.v1.RdfVersion;
import ai.protomolt.proto.graph.v1.SparqlVersion;
import java.nio.file.Path;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.query.ReadWrite;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.tdb2.TDB2Factory;
import org.apache.jena.tdb2.sys.TDBInternal;
import org.apache.jena.update.UpdateException;
import org.apache.jena.update.UpdateRequest;

/**
 * Local transactional Apache Jena {@link GraphProvider} supporting both in-memory
 * ({@link DatasetFactory#createTxnMem()}) and durable disk-backed TDB2
 * ({@link TDB2Factory#connectDataset(String)}) datasets.
 */
public final class JenaGraphProvider implements GraphProvider {
    /** Pinned Apache Jena runtime version. */
    public static final String JENA_VERSION = "6.3.0";

    private final Dataset dataset;
    private final GraphProviderCapabilities capabilities;
    private final boolean expelTdb2OnClose;

    /** Wraps an abortable transactional Jena {@link Dataset} with explicit provider capabilities. */
    public JenaGraphProvider(
            Dataset dataset, GraphProviderCapabilities capabilities, boolean expelTdb2OnClose) {
        JenaDefaultBase.hideWorkingDirectory();
        this.dataset = Objects.requireNonNull(dataset, "dataset");
        if (!dataset.supportsTransactions() || !dataset.supportsTransactionAbort()) {
            throw new IllegalArgumentException("JenaGraphProvider requires an abortable transactional Dataset");
        }
        this.capabilities = GraphCapabilityGuards.validateCapabilities(capabilities);
        if (this.capabilities.getCapabilitiesList().contains(GraphCapability.GRAPH_CAPABILITY_PATCH_FEED)) {
            throw new IllegalArgumentException("JenaGraphProvider does not offer GRAPH_CAPABILITY_PATCH_FEED:"
                    + " it has no change feed that delivers only committed, complete changes in commit order,"
                    + " so ApplyPatch and SubscribePatches answer UNIMPLEMENTED");
        }
        this.expelTdb2OnClose = expelTdb2OnClose;
    }

    /**
     * Builds standard full RDF 1.2 + repository-publication capabilities for a local Jena provider.
     * {@code GRAPH_CAPABILITY_PATCH_FEED} is not offered, so {@code ApplyPatch} and
     * {@code SubscribePatches} answer {@code UNIMPLEMENTED}.
     */
    public static GraphProviderCapabilities defaultCapabilities(String providerName) {
        return GraphProviderCapabilities.newBuilder()
                .setProviderName(providerName)
                .setProviderVersion(JENA_VERSION)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_READ)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION)
                .setRdfVersion(RdfVersion.RDF_VERSION_1_2)
                .setSparqlVersion(SparqlVersion.SPARQL_VERSION_1_2)
                .setMaxRequestBytes(16L * 1024 * 1024)
                .setMaxResponseBytes(32L * 1024 * 1024)
                .setMaxRowsPerBatch(1024)
                .build();
    }

    /** Creates an isolated transactional in-memory Jena provider. */
    public static JenaGraphProvider createInMemory(GraphProviderCapabilities capabilities) {
        return new JenaGraphProvider(DatasetFactory.createTxnMem(), capabilities, false);
    }

    /** Opens or creates a persistent disk-backed Apache Jena TDB2 provider at {@code location}. */
    public static JenaGraphProvider openTdb2(Path location, GraphProviderCapabilities capabilities) {
        Objects.requireNonNull(location, "location");
        Dataset tdb2 = TDB2Factory.connectDataset(location.toString());
        return new JenaGraphProvider(tdb2, capabilities, true);
    }

    /**
     * Returns the underlying Jena {@link Dataset}. Use {@link #inWriteTransaction} to write. A write
     * transaction that is begun here lets writers of the provider wait after their caller has gone, too.
     */
    public Dataset dataset() {
        return dataset;
    }

    @Override
    public GraphProviderCapabilities capabilities() {
        return capabilities;
    }

    @Override
    public GraphReadResult readGraph(GraphReadSelection selection, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_GRAPH_READ);
        Objects.requireNonNull(selection, "selection");
        Objects.requireNonNull(cancellation, "cancellation").check();
        return executeTxn(
                ReadWrite.READ, cancellation,
                () -> JenaDatasetOperations.readInActiveTxn(
                        dataset.asDatasetGraph(), capabilities, selection, cancellation));
    }

    @Override
    public GraphWriteSummary writeGraph(GraphWriteCommand command, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(
                capabilities, GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE);
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(cancellation, "cancellation").check();
        JenaDatasetOperations.validateWriteBudget(capabilities, command);
        return executeTxn(
                ReadWrite.WRITE, cancellation,
                () -> JenaDatasetOperations.writeInActiveTxn(dataset.asDatasetGraph(), command, cancellation));
    }

    @Override
    public SparqlQueryResult query(SparqlQueryCall call, Cancellation cancellation) {
        Objects.requireNonNull(cancellation, "cancellation").check();
        AuthorizedQuery authorized = SparqlDatasetAuthorizer.authorizeAndParse(capabilities, call);
        return executeTxn(
                ReadWrite.READ, cancellation,
                () -> JenaDatasetOperations.evaluateQueryInActiveTxn(
                        dataset.asDatasetGraph(), capabilities, authorized, cancellation));
    }

    @Override
    public long update(SparqlUpdateCall call, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(
                capabilities, GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE);
        Objects.requireNonNull(call, "call");
        Objects.requireNonNull(cancellation, "cancellation").check();
        UpdateRequest updateRequest = JenaDatasetOperations.parseUpdateWithUsing(capabilities, call);
        executeTxn(ReadWrite.WRITE, cancellation, () -> {
            cancellation.check();
            try {
                JenaDatasetOperations.executeUpdateInActiveTxn(
                        dataset.asDatasetGraph(), updateRequest, cancellation);
            } catch (UpdateException ex) {
                throw GraphProviderException.invalidArgument("SPARQL Update failed: " + ex.getMessage(), ex);
            }
            return null;
        });
        return 1L;
    }

    @Override
    public <T> T inReadTransaction(Function<TransactionSession, T> work, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS);
        Objects.requireNonNull(work, "work");
        Objects.requireNonNull(cancellation, "cancellation").check();
        return executeTxn(ReadWrite.READ, cancellation, () -> work.apply(new LocalSession(false)));
    }

    @Override
    public <T> T inWriteTransaction(Function<TransactionSession, T> work, Cancellation cancellation) {
        GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS);
        Objects.requireNonNull(work, "work");
        Objects.requireNonNull(cancellation, "cancellation").check();
        return executeTxn(ReadWrite.WRITE, cancellation, () -> work.apply(new LocalSession(true)));
    }

    @Override
    public GraphPublicationReceipt publishRevision(PublicationIntent intent, Cancellation cancellation) {
        return JenaPublicationEngine.publishRevision(this, intent, cancellation);
    }

    @Override
    public GraphPublicationReceipt fencePurge(PurgeFenceIntent intent, Cancellation cancellation) {
        return JenaPublicationEngine.fencePurge(this, intent, cancellation);
    }

    @Override
    public boolean isEventProcessed(String eventId) {
        return JenaPublicationEngine.isEventProcessed(this, eventId);
    }

    @Override
    public boolean isPurgeFenced(String documentGuardIri) {
        return JenaPublicationEngine.isPurgeFenced(this, documentGuardIri);
    }

    @Override
    public OptionalLong partitionCheckpoint(String topic, int partition) {
        return JenaPublicationEngine.partitionCheckpoint(this, topic, partition);
    }

    @Override
    public void advancePartitionCheckpoint(String topic, int partition, long nextOffset, Cancellation cancellation) {
        JenaPublicationEngine.advancePartitionCheckpoint(this, topic, partition, nextOffset, cancellation);
    }

    @Override
    public void recordCheckpoint(EventCheckpoint checkpoint, Cancellation cancellation) {
        JenaPublicationEngine.recordCheckpoint(this, checkpoint, cancellation);
    }

    @Override
    public void close() {
        DatasetGraph dsg = dataset.asDatasetGraph();
        dataset.close();
        if (expelTdb2OnClose && TDBInternal.isTDB2(dsg)) {
            TDBInternal.expel(dsg);
        }
    }

    private final class LocalSession implements TransactionSession {
        private final boolean writable;

        private LocalSession(boolean writable) {
            this.writable = writable;
        }

        @Override
        public GraphReadResult readGraph(GraphReadSelection selection, Cancellation cancellation) {
            GraphCapabilityGuards.requireCapability(capabilities, GraphCapability.GRAPH_CAPABILITY_GRAPH_READ);
            cancellation.check();
            return JenaDatasetOperations.readInActiveTxn(
                    dataset.asDatasetGraph(), capabilities, selection, cancellation);
        }

        @Override
        public GraphWriteSummary writeGraph(GraphWriteCommand command, Cancellation cancellation) {
            if (!writable) {
                throw GraphProviderException.failedPrecondition("Cannot write inside a READ transaction");
            }
            GraphCapabilityGuards.requireCapability(
                    capabilities, GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE);
            cancellation.check();
            JenaDatasetOperations.validateWriteBudget(capabilities, command);
            return JenaDatasetOperations.writeInActiveTxn(dataset.asDatasetGraph(), command, cancellation);
        }

        @Override
        public SparqlQueryResult query(SparqlQueryCall call, Cancellation cancellation) {
            cancellation.check();
            AuthorizedQuery authorized = SparqlDatasetAuthorizer.authorizeAndParse(capabilities, call);
            return JenaDatasetOperations.evaluateQueryInActiveTxn(
                    dataset.asDatasetGraph(), capabilities, authorized, cancellation);
        }

        @Override
        public long update(SparqlUpdateCall call, Cancellation cancellation) {
            if (!writable) {
                throw GraphProviderException.failedPrecondition("Cannot update inside a READ transaction");
            }
            GraphCapabilityGuards.requireCapability(
                    capabilities, GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE);
            cancellation.check();
            UpdateRequest req = JenaDatasetOperations.parseUpdateWithUsing(capabilities, call);
            JenaDatasetOperations.executeUpdateInActiveTxn(dataset.asDatasetGraph(), req, cancellation);
            return 1L;
        }
    }

    private <T> T executeTxn(ReadWrite mode, Cancellation cancellation, Supplier<T> body) {
        if (dataset.isInTransaction()) {
            if (mode == ReadWrite.WRITE && dataset.transactionMode() == ReadWrite.READ) {
                throw GraphProviderException.failedPrecondition(
                        "Cannot execute WRITE operation inside an active READ transaction");
            }
            return body.get();
        }
        if (mode == ReadWrite.READ) {
            return executeOwnTxn(mode, body);
        }
        try (var turn = WriterTurn.await(dataset, cancellation)) {
            return executeOwnTxn(mode, body);
        }
    }

    /**
     * Ends the transaction without the interrupt of the thread, and gives it back afterwards. TDB2 would
     * close its files and never let another writer in.
     */
    private <T> T executeOwnTxn(ReadWrite mode, Supplier<T> body) {
        dataset.begin(mode);
        Throwable primary = null;
        boolean interrupted = false;
        try {
            T result = body.get();
            interrupted = Thread.interrupted();
            if (mode == ReadWrite.WRITE) {
                dataset.commit();
            }
            return result;
        } catch (Throwable failure) {
            primary = failure;
            interrupted |= Thread.interrupted();
            try {
                dataset.abort();
            } catch (Throwable abortErr) {
                failure.addSuppressed(abortErr);
            }
            if (failure instanceof RuntimeException re) {
                throw re;
            }
            if (failure instanceof Error err) {
                throw err;
            }
            throw new GraphProviderException(
                    io.grpc.Status.Code.INTERNAL, "Jena transaction failed", failure);
        } finally {
            try {
                dataset.end();
            } catch (Throwable endErr) {
                if (primary != null) {
                    primary.addSuppressed(endErr);
                } else if (endErr instanceof RuntimeException re) {
                    throw re;
                } else {
                    throw new GraphProviderException(
                            io.grpc.Status.Code.INTERNAL, "Jena transaction end failed", endErr);
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
