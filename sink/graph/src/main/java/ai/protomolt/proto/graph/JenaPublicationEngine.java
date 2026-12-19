package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.ControlGraphStore.OperationBinding;
import ai.protomolt.proto.graph.spi.GraphCapabilityGuards;
import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProvider.TransactionSession;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.DocumentCoordinate;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.RevisionSpec;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.ViewSnapshot;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.GraphPublicationOutcome;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.Property;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.ResourceFactory;
import org.apache.jena.rdf.model.Statement;

/**
 * Shared transactional repository-aware publication, revision-zero purge fencing, and
 * durable event/partition checkpoint coordinator running identically over local Jena
 * datasets and remote {@code RdfDatasetService} {@code Transaction} sessions.
 */
final class JenaPublicationEngine {
    private static final Property REVISION = prop("revision");
    private static final Property DELETED = prop("deleted");
    private static final Property VERSION = prop("mappingVersion");
    private static final Property PRESENT_VIEW = prop("view");
    private static final Property RELATION_PAIRING = prop("relationPairing");
    private static final Property PURGED = prop("purged");
    private static final Property PURGE_ID = prop("purgeId");
    /** Operation id that first wrote the guard's current revision; replays report it. */
    private static final Property OPERATION = prop("operation");

    private static final String PURGE_FENCE_MAPPING = "purge-fence-v1";

    private JenaPublicationEngine() {}

    /** Records an operation binding as part of the guard's control delta. */
    @FunctionalInterface
    private interface Binder {
        void bind();
    }

    static GraphPublicationReceipt publishRevision(
            GraphProvider provider, PublicationIntent intent, Cancellation cancellation) {
        Objects.requireNonNull(provider, "provider");
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(cancellation, "cancellation").check();
        GraphProviderCapabilities caps = provider.capabilities();
        GraphCapabilityGuards.requireCapability(caps, GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        requireViewTargets(intent.documentGuardIri(), intent.revisionSpec().allViewGraphIris(), intent.views());
        for (ViewSnapshot view : intent.views()) {
            GraphCapabilityGuards.requireStatementsSupported(caps, view.triples(), List.of());
        }

        return provider.inWriteTransaction(session -> {
            cancellation.check();
            Model control = ControlGraphStore.loadSubjectModel(session, intent.documentGuardIri(), cancellation);
            try {
                List<RdfTriple> beforeState = ControlGraphStore.extractTriples(control);
                Resource state = control.createResource(intent.documentGuardIri());
                verifyNoLegacySingleGraphLayout(session, state, intent.documentGuardIri(), cancellation);
                RevisionSpec requestedSpec = intent.revisionSpec();
                OperationBinding requested = new OperationBinding(
                        intent.documentGuardIri(),
                        requestedSpec.tombstone() ? OperationBinding.TOMBSTONE : OperationBinding.LIVE,
                        requestedSpec.revision(),
                        requestedSpec.mappingVersion());
                boolean unbound = requireConsistentBinding(
                        session, requestedSpec.operationId(), requested, cancellation);

                // Permanent revision-zero purge fence takes precedence over any delayed historical revision.
                if (isMarkedPurged(state)) {
                    var toDelete = new ArrayList<RdfTriple>();
                    var toAdd = new ArrayList<RdfTriple>();
                    if (ControlGraphStore.planCheckpointDelta(
                            session, intent.checkpoint(), toDelete, toAdd, cancellation)) {
                        ControlGraphStore.applyControlDelta(provider, session, toDelete, toAdd, cancellation);
                    }
                    return buildReceipt(
                            caps,
                            intent.document(),
                            intent.revisionSpec().operationId(),
                            intent.revisionSpec().mappingVersion(),
                            intent.revisionSpec().revision(),
                            GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_SKIPPED_FENCED,
                            List.of(),
                            0L);
                }

                // Bound in the same transaction as the write, so a rollback drops the binding too.
                Binder binder = unbound
                        ? () -> addBinding(control, requestedSpec.operationId(), requested)
                        : () -> { };
                if (requestedSpec.tombstone()) {
                    return applyTombstone(
                            provider, session, caps, control, beforeState, state, intent, binder, cancellation);
                }
                return applyLiveViews(
                        provider, session, caps, control, beforeState, state, intent, binder, cancellation);
            } finally {
                control.close();
            }
        }, cancellation);
    }

    static GraphPublicationReceipt fencePurge(
            GraphProvider provider, PurgeFenceIntent intent, Cancellation cancellation) {
        Objects.requireNonNull(provider, "provider");
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(cancellation, "cancellation").check();
        GraphProviderCapabilities caps = provider.capabilities();
        GraphCapabilityGuards.requireCapability(caps, GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);

        requireViewTargets(intent.documentGuardIri(), intent.allViewGraphIris(), List.of());
        return provider.inWriteTransaction(session -> {
            cancellation.check();
            Model control = ControlGraphStore.loadSubjectModel(session, intent.documentGuardIri(), cancellation);
            try {
                List<RdfTriple> beforeState = ControlGraphStore.extractTriples(control);
                OperationBinding requested = new OperationBinding(
                        intent.documentGuardIri(), OperationBinding.PURGE, 0L, PURGE_FENCE_MAPPING);
                boolean unbound = requireConsistentBinding(session, intent.purgeId(), requested, cancellation);
                Resource state = control.createResource(intent.documentGuardIri());
                String fencedBy = intent.purgeId();
                if (isMarkedPurged(state)) {
                    // Already fenced: keep the original fence and report the purge id that set it.
                    fencedBy = state.getRequiredProperty(PURGE_ID).getString();
                } else {
                    for (String viewIri : intent.allViewGraphIris()) {
                        session.writeGraph(
                                GraphWriteCommand.clearGraph(GraphTargetSpec.namedGraph(viewIri)),
                                cancellation);
                    }
                    state.removeProperties()
                            .addLiteral(DELETED, true)
                            .addLiteral(PURGED, true)
                            .addLiteral(PURGE_ID, intent.purgeId());
                    if (unbound) {
                        addBinding(control, intent.purgeId(), requested);
                    }
                }
                ControlGraphStore.commitSubjectAndCheckpoint(
                        provider, session, beforeState, control, intent.checkpoint(), cancellation);
                return buildReceipt(
                        caps,
                        intent.document(),
                        fencedBy,
                        PURGE_FENCE_MAPPING,
                        0L,
                        GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_PURGE_FENCED,
                        List.of(),
                        0L);
            } finally {
                control.close();
            }
        }, cancellation);
    }

    static boolean isEventProcessed(GraphProvider provider, String eventId) {
        Objects.requireNonNull(eventId, "eventId");
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        return provider.inReadTransaction(
                session -> ControlGraphStore.hasControlQuad(
                        session,
                        ControlGraphStore.eventIri(eventId),
                        ControlGraphStore.EVENT_PROCESSED_TERM,
                        ControlGraphStore.TRUE_TERM,
                        Cancellation.NONE),
                Cancellation.NONE);
    }

    static boolean isPurgeFenced(GraphProvider provider, String documentGuardIri) {
        Objects.requireNonNull(documentGuardIri, "documentGuardIri");
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        return provider.inReadTransaction(
                session -> ControlGraphStore.hasControlQuad(
                        session,
                        documentGuardIri,
                        ControlGraphStore.PURGED_TERM,
                        ControlGraphStore.TRUE_TERM,
                        Cancellation.NONE),
                Cancellation.NONE);
    }

    static OptionalLong partitionCheckpoint(GraphProvider provider, String topic, int partition) {
        Objects.requireNonNull(topic, "topic");
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        return provider.inReadTransaction(
                session -> ControlGraphStore.readPartitionCheckpoint(session, topic, partition, Cancellation.NONE),
                Cancellation.NONE);
    }

    static void advancePartitionCheckpoint(
            GraphProvider provider, String topic, int partition, long nextOffset, Cancellation cancellation) {
        if (Objects.requireNonNull(topic, "topic").isBlank() || partition < 0 || nextOffset < 0L) {
            throw new IllegalArgumentException("A scan requires a topic, non-negative partition and next offset");
        }
        Objects.requireNonNull(cancellation, "cancellation").check();
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        provider.inWriteTransaction(session -> {
            var toDelete = new ArrayList<RdfTriple>();
            var toAdd = new ArrayList<RdfTriple>();
            if (ControlGraphStore.planPartitionDelta(
                    session, topic, partition, nextOffset, toDelete, toAdd, cancellation)) {
                ControlGraphStore.applyControlDelta(provider, session, toDelete, toAdd, cancellation);
            }
            return null;
        }, cancellation);
    }

    static void recordCheckpoint(
            GraphProvider provider, EventCheckpoint checkpoint, Cancellation cancellation) {
        Objects.requireNonNull(checkpoint, "checkpoint");
        Objects.requireNonNull(cancellation, "cancellation").check();
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        provider.inWriteTransaction(session -> {
            var toDelete = new ArrayList<RdfTriple>();
            var toAdd = new ArrayList<RdfTriple>();
            if (ControlGraphStore.planCheckpointDelta(session, checkpoint, toDelete, toAdd, cancellation)) {
                ControlGraphStore.applyControlDelta(provider, session, toDelete, toAdd, cancellation);
            }
            return null;
        }, cancellation);
    }

    private static GraphPublicationReceipt applyTombstone(
            GraphProvider provider,
            TransactionSession session,
            GraphProviderCapabilities caps,
            Model control,
            List<RdfTriple> beforeState,
            Resource state,
            PublicationIntent intent,
            Binder binder,
            Cancellation cancellation) {
        RevisionSpec spec = intent.revisionSpec();
        Statement prevStmt = state.getProperty(REVISION);
        if (prevStmt != null) {
            long prevRev = prevStmt.getLong();
            if (spec.revision() < prevRev) {
                throw GraphProviderException.staleRevision(
                        "Stale tombstone revision " + spec.revision() + " < " + prevRev);
            }
            if (spec.revision() == prevRev) {
                if (!state.getRequiredProperty(DELETED).getBoolean()
                        || !state.getRequiredProperty(VERSION).getString().equals(spec.mappingVersion())) {
                    throw GraphProviderException.failedPrecondition(
                            "Conflicting tombstone replay or mapping version at revision " + prevRev);
                }
                var toDelete = new ArrayList<RdfTriple>();
                var toAdd = new ArrayList<RdfTriple>();
                if (ControlGraphStore.planCheckpointDelta(
                        session, intent.checkpoint(), toDelete, toAdd, cancellation)) {
                    ControlGraphStore.applyControlDelta(provider, session, toDelete, toAdd, cancellation);
                }
                return buildReceipt(
                        caps,
                        intent.document(),
                        boundOperation(state, intent.documentGuardIri()),
                        spec.mappingVersion(),
                        spec.revision(),
                        GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLAYED,
                        List.of(),
                        0L);
            }
        }
        for (String viewIri : spec.allViewGraphIris()) {
            session.writeGraph(GraphWriteCommand.clearGraph(GraphTargetSpec.namedGraph(viewIri)), cancellation);
        }
        state.removeProperties()
                .addLiteral(REVISION, spec.revision())
                .addLiteral(DELETED, true)
                .addLiteral(VERSION, spec.mappingVersion())
                .addLiteral(OPERATION, spec.operationId());
        binder.bind();
        ControlGraphStore.commitSubjectAndCheckpoint(
                provider, session, beforeState, control, intent.checkpoint(), cancellation);
        return buildReceipt(
                caps,
                intent.document(),
                spec.operationId(),
                spec.mappingVersion(),
                spec.revision(),
                GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_DELETED,
                List.of(),
                0L);
    }

    private static GraphPublicationReceipt applyLiveViews(
            GraphProvider provider,
            TransactionSession session,
            GraphProviderCapabilities caps,
            Model control,
            List<RdfTriple> beforeState,
            Resource state,
            PublicationIntent intent,
            Binder binder,
            Cancellation cancellation) {
        RevisionSpec spec = intent.revisionSpec();
        Set<String> candidatePairings = unifyRelationPairings(intent.views());
        Statement prevStmt = state.getProperty(REVISION);

        if (prevStmt != null) {
            long prevRev = prevStmt.getLong();
            if (spec.revision() < prevRev) {
                throw GraphProviderException.staleRevision(
                        "Stale snapshot revision " + spec.revision() + " < " + prevRev);
            }
            if (spec.revision() == prevRev) {
                return applySameRevisionViews(provider, session, caps, control, beforeState, state, intent,
                        candidatePairings, binder, cancellation);
            }
        }

        // Newer or initial revision: drop every view of any older revision first.
        Set<String> writtenGraphIris = new LinkedHashSet<>();
        long writtenTriples = 0L;
        for (ViewSnapshot view : intent.views()) {
            session.writeGraph(
                    GraphWriteCommand.replaceNamedGraph(view.viewGraphIri(), view.triples()),
                    cancellation);
            writtenGraphIris.add(view.viewGraphIri());
            writtenTriples += view.triples().size();
        }
        for (String viewIri : spec.allViewGraphIris()) {
            if (!writtenGraphIris.contains(viewIri)) {
                session.writeGraph(
                        GraphWriteCommand.clearGraph(GraphTargetSpec.namedGraph(viewIri)),
                        cancellation);
            }
        }

        state.removeProperties()
                .addLiteral(REVISION, spec.revision())
                .addLiteral(DELETED, false)
                .addLiteral(VERSION, spec.mappingVersion())
                .addLiteral(OPERATION, spec.operationId());
        for (ViewSnapshot view : intent.views()) {
            state.addProperty(PRESENT_VIEW, view.kind());
        }
        binder.bind();
        for (String pairing : candidatePairings) {
            state.addLiteral(RELATION_PAIRING, pairing);
        }
        ControlGraphStore.commitSubjectAndCheckpoint(
                provider, session, beforeState, control, intent.checkpoint(), cancellation);

        return buildReceipt(
                caps,
                intent.document(),
                spec.operationId(),
                spec.mappingVersion(),
                spec.revision(),
                GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLACED,
                presentViewGraphIris(intent.documentGuardIri(), state),
                writtenTriples);
    }

    private static GraphPublicationReceipt applySameRevisionViews(
            GraphProvider provider,
            TransactionSession session,
            GraphProviderCapabilities caps,
            Model control,
            List<RdfTriple> beforeState,
            Resource state,
            PublicationIntent intent,
            Set<String> candidatePairings,
            Binder binder,
            Cancellation cancellation) {
        RevisionSpec spec = intent.revisionSpec();
        if (state.getRequiredProperty(DELETED).getBoolean()
                || !state.getRequiredProperty(VERSION).getString().equals(spec.mappingVersion())) {
            throw GraphProviderException.failedPrecondition(
                    "Conflicting snapshot replay or mapping version at revision " + spec.revision());
        }
        Set<String> existingPairings = readStringLiterals(state, RELATION_PAIRING);
        if (!existingPairings.isEmpty() && !existingPairings.equals(candidatePairings)) {
            throw GraphProviderException.failedPrecondition(
                    "Conflicting relation table for revision " + spec.revision());
        }

        boolean anyReplaced = false;
        long writtenTriples = 0L;
        for (ViewSnapshot view : intent.views()) {
            if (state.hasProperty(PRESENT_VIEW, view.kind())) {
                Model existing = ControlGraphStore.loadNamedGraph(session, view.viewGraphIri(), cancellation);
                Model candidate = ControlGraphStore.triplesToModel(view.triples());
                try {
                    if (!existing.isIsomorphicWith(candidate)) {
                        throw GraphProviderException.failedPrecondition(
                                "Conflicting snapshot replay for view '" + view.kind() + "'");
                    }
                } finally {
                    existing.close();
                    candidate.close();
                }
            } else {
                session.writeGraph(
                        GraphWriteCommand.replaceNamedGraph(view.viewGraphIri(), view.triples()),
                        cancellation);
                state.addProperty(PRESENT_VIEW, view.kind());
                anyReplaced = true;
                writtenTriples += view.triples().size();
            }
        }
        if (existingPairings.isEmpty()) {
            for (String pairing : candidatePairings) {
                state.addLiteral(RELATION_PAIRING, pairing);
                anyReplaced = true;
            }
        }
        // A replay that wrote nothing reports the operation that did; one that added a view
        // wrote under its own id, which is bound to this revision from now on.
        String reportedOperation = boundOperation(state, intent.documentGuardIri());
        if (anyReplaced) {
            binder.bind();
            reportedOperation = spec.operationId();
        }
        ControlGraphStore.commitSubjectAndCheckpoint(
                provider, session, beforeState, control, intent.checkpoint(), cancellation);
        return buildReceipt(
                caps,
                intent.document(),
                reportedOperation,
                spec.mappingVersion(),
                spec.revision(),
                anyReplaced
                        ? GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLACED
                        : GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLAYED,
                presentViewGraphIris(intent.documentGuardIri(), state),
                writtenTriples);
    }

    private static void verifyNoLegacySingleGraphLayout(
            TransactionSession session, Resource state, String guardIri, Cancellation cancellation) {
        boolean liveWithoutViews = state.hasProperty(REVISION)
                && !isMarkedPurged(state)
                && !state.getRequiredProperty(DELETED).getBoolean()
                && !state.hasProperty(PRESENT_VIEW);
        if (liveWithoutViews) {
            throw GraphProviderException.failedPrecondition(
                    "Single-graph layout detected in control guard. Rebuild into a fresh dataset.");
        }
        GraphReadResult legacyGraph = session.readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(guardIri), false),
                cancellation);
        if (legacyGraph.exists() && !legacyGraph.triples().isEmpty()) {
            throw GraphProviderException.failedPrecondition(
                    "Single-graph payload detected at " + guardIri + ". Rebuild into a fresh dataset.");
        }
    }

    /** The write, clear and receipt paths must agree on which views belong to this guard. */
    private static void requireViewTargets(String guardIri, List<String> targets, List<ViewSnapshot> views) {
        var owned = new LinkedHashSet<String>();
        for (SnapshotProjector.View kind : SnapshotProjector.View.values()) {
            owned.add(SnapshotProjector.viewGraphIri(guardIri, kind.kind()));
        }
        var declared = new LinkedHashSet<String>();
        for (String target : targets) {
            if (!owned.contains(target) || !declared.add(target)) {
                throw GraphProviderException.invalidArgument("Foreign or duplicate document view target", null);
            }
        }
        for (ViewSnapshot view : views) {
            if (!SnapshotProjector.viewGraphIri(guardIri, view.kind()).equals(view.viewGraphIri())
                    || !declared.remove(view.viewGraphIri())) {
                throw GraphProviderException.invalidArgument(
                        "Each snapshot must name a distinct declared view of the document guard", null);
            }
        }
    }

    private static Set<String> unifyRelationPairings(List<ViewSnapshot> views) {
        Set<String> expected = null;
        for (ViewSnapshot view : views) {
            if (expected == null) {
                expected = view.relationPairings();
            } else if (!expected.equals(view.relationPairings())) {
                throw GraphProviderException.failedPrecondition(
                        "Views of one revision supplied conflicting relation tables");
            }
        }
        return expected == null ? Set.of() : expected;
    }

    private static Set<String> readStringLiterals(Resource resource, Property property) {
        var values = new LinkedHashSet<String>();
        var iter = resource.listProperties(property);
        try {
            while (iter.hasNext()) {
                RDFNode obj = iter.next().getObject();
                if (obj.isLiteral()) {
                    values.add(obj.asLiteral().getString());
                }
            }
        } finally {
            iter.close();
        }
        return values;
    }

    private static List<String> presentViewGraphIris(String guardIri, Resource state) {
        var iris = new ArrayList<String>();
        for (String kind : readStringLiterals(state, PRESENT_VIEW)) {
            iris.add(SnapshotProjector.viewGraphIri(guardIri, kind));
        }
        iris.sort(String::compareTo);
        return iris;
    }

    /**
     * Refuses an operation id already bound to a different write: another guard, revision,
     * kind or mapping version. Returns whether the id is still unbound.
     */
    private static boolean requireConsistentBinding(
            TransactionSession session, String operationId, OperationBinding requested, Cancellation cancellation) {
        OperationBinding bound = ControlGraphStore.readOperationBinding(session, operationId, cancellation);
        if (bound == null) {
            return true;
        }
        if (!bound.equals(requested)) {
            throw GraphProviderException.failedPrecondition("Operation id '" + operationId + "' is bound to "
                    + bound.describe() + "; refusing to reuse it for " + requested.describe());
        }
        return false;
    }

    private static void addBinding(Model control, String operationId, OperationBinding binding) {
        var triples = new ArrayList<RdfTriple>();
        ControlGraphStore.planOperationBinding(operationId, binding, triples);
        for (RdfTriple triple : triples) {
            control.getGraph().add(PbRdfCodec.toJenaTriple(triple));
        }
    }

    private static String boundOperation(Resource state, String guardIri) {
        Statement stmt = state.getProperty(OPERATION);
        if (stmt == null) {
            throw GraphProviderException.failedPrecondition("Control guard " + guardIri
                    + " predates operation binding. Rebuild into a fresh dataset.");
        }
        return stmt.getString();
    }

    private static boolean isMarkedPurged(Resource state) {
        Statement stmt = state.getProperty(PURGED);
        return stmt != null && stmt.getBoolean();
    }

    private static GraphPublicationReceipt buildReceipt(
            GraphProviderCapabilities caps,
            DocumentCoordinate doc,
            String operationId,
            String mappingVersion,
            long revision,
            GraphPublicationOutcome outcome,
            List<String> viewIris,
            long quadCount) {
        GraphPublicationReceipt receipt = GraphPublicationReceipt.newBuilder()
                .setProviderName(caps.getProviderName())
                .setProviderVersion(caps.getProviderVersion())
                .setOperationId(operationId)
                .setMappingVersion(mappingVersion)
                .setAccountId(doc.accountId())
                .setGraphId(doc.graphId())
                .setGraphAddressId(doc.graphAddressId())
                .setDocId(doc.docId())
                .setRevision(revision)
                .setOutcome(outcome)
                .addAllViewGraphIris(viewIris)
                .setCommittedQuadCount(quadCount)
                .build();
        return GraphCapabilityGuards.validateReceipt(receipt);
    }

    private static Property prop(String local) {
        return ResourceFactory.createProperty(SnapshotProjector.NS + local);
    }
}
