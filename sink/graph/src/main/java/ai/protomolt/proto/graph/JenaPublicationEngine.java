package ai.protomolt.proto.graph;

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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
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
    private static final Property EVENT_PROCESSED = prop("eventProcessed");
    private static final Property NEXT_OFFSET = prop("nextOffset");

    private JenaPublicationEngine() {}

    static GraphPublicationReceipt publishRevision(
            GraphProvider provider, PublicationIntent intent, Cancellation cancellation) {
        Objects.requireNonNull(provider, "provider");
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(cancellation, "cancellation").check();
        GraphProviderCapabilities caps = provider.capabilities();
        GraphCapabilityGuards.requireCapability(caps, GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        for (ViewSnapshot view : intent.views()) {
            GraphCapabilityGuards.requireStatementsSupported(caps, view.triples(), List.of());
        }

        return provider.inWriteTransaction(session -> {
            cancellation.check();
            Model control = loadModel(session, SnapshotProjector.CONTROL_GRAPH, cancellation);
            try {
                Resource state = control.createResource(intent.documentGuardIri());
                verifyNoLegacySingleGraphLayout(session, state, intent.documentGuardIri(), cancellation);

                // Permanent revision-zero purge fence takes precedence over any delayed historical revision.
                if (isMarkedPurged(state)) {
                    boolean checkpointUpdated = applyCheckpoint(control, intent.checkpoint());
                    if (checkpointUpdated) {
                        saveModel(session, SnapshotProjector.CONTROL_GRAPH, control, cancellation);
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

                RevisionSpec spec = intent.revisionSpec();
                if (spec.tombstone()) {
                    return applyTombstone(session, caps, control, state, intent, cancellation);
                }
                return applyLiveViews(session, caps, control, state, intent, cancellation);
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

        return provider.inWriteTransaction(session -> {
            cancellation.check();
            Model control = loadModel(session, SnapshotProjector.CONTROL_GRAPH, cancellation);
            try {
                for (String viewIri : intent.allViewGraphIris()) {
                    session.writeGraph(
                            GraphWriteCommand.clearGraph(GraphTargetSpec.namedGraph(viewIri)),
                            cancellation);
                }
                Resource state = control.createResource(intent.documentGuardIri());
                state.removeProperties()
                        .addLiteral(DELETED, true)
                        .addLiteral(PURGED, true)
                        .addLiteral(PURGE_ID, intent.purgeId());
                applyCheckpoint(control, intent.checkpoint());
                saveModel(session, SnapshotProjector.CONTROL_GRAPH, control, cancellation);
                return buildReceipt(
                        caps,
                        intent.document(),
                        intent.purgeId(),
                        "purge-fence-v1",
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
        return provider.inReadTransaction(session -> {
            Model control = loadModel(session, SnapshotProjector.CONTROL_GRAPH, Cancellation.NONE);
            try {
                Resource evt = control.createResource(eventIri(eventId));
                return evt.hasLiteral(EVENT_PROCESSED, true);
            } finally {
                control.close();
            }
        }, Cancellation.NONE);
    }

    static boolean isPurgeFenced(GraphProvider provider, String documentGuardIri) {
        Objects.requireNonNull(documentGuardIri, "documentGuardIri");
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        return provider.inReadTransaction(session -> {
            Model control = loadModel(session, SnapshotProjector.CONTROL_GRAPH, Cancellation.NONE);
            try {
                return isMarkedPurged(control.createResource(documentGuardIri));
            } finally {
                control.close();
            }
        }, Cancellation.NONE);
    }

    static OptionalLong partitionCheckpoint(GraphProvider provider, String topic, int partition) {
        Objects.requireNonNull(topic, "topic");
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        return provider.inReadTransaction(session -> {
            Model control = loadModel(session, SnapshotProjector.CONTROL_GRAPH, Cancellation.NONE);
            try {
                Resource cp = control.createResource(checkpointIri(topic, partition));
                Statement stmt = cp.getProperty(NEXT_OFFSET);
                return stmt == null ? OptionalLong.empty() : OptionalLong.of(stmt.getLong());
            } finally {
                control.close();
            }
        }, Cancellation.NONE);
    }

    static void recordCheckpoint(
            GraphProvider provider, EventCheckpoint checkpoint, Cancellation cancellation) {
        Objects.requireNonNull(checkpoint, "checkpoint");
        Objects.requireNonNull(cancellation, "cancellation").check();
        GraphCapabilityGuards.requireCapability(
                provider.capabilities(), GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION);
        provider.inWriteTransaction(session -> {
            Model control = loadModel(session, SnapshotProjector.CONTROL_GRAPH, cancellation);
            try {
                if (applyCheckpoint(control, checkpoint)) {
                    saveModel(session, SnapshotProjector.CONTROL_GRAPH, control, cancellation);
                }
                return null;
            } finally {
                control.close();
            }
        }, cancellation);
    }

    private static GraphPublicationReceipt applyTombstone(
            TransactionSession session,
            GraphProviderCapabilities caps,
            Model control,
            Resource state,
            PublicationIntent intent,
            Cancellation cancellation) {
        RevisionSpec spec = intent.revisionSpec();
        Statement prevStmt = state.getProperty(REVISION);
        if (prevStmt != null) {
            long prevRev = prevStmt.getLong();
            if (spec.revision() < prevRev) {
                throw GraphProviderException.failedPrecondition(
                        "Stale tombstone revision " + spec.revision() + " < " + prevRev);
            }
            if (spec.revision() == prevRev) {
                if (!state.getRequiredProperty(DELETED).getBoolean()
                        || !state.getRequiredProperty(VERSION).getString().equals(spec.mappingVersion())) {
                    throw GraphProviderException.failedPrecondition(
                            "Conflicting tombstone replay or mapping version at revision " + prevRev);
                }
                if (applyCheckpoint(control, intent.checkpoint())) {
                    saveModel(session, SnapshotProjector.CONTROL_GRAPH, control, cancellation);
                }
                return buildReceipt(
                        caps,
                        intent.document(),
                        spec.operationId(),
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
                .addLiteral(VERSION, spec.mappingVersion());
        applyCheckpoint(control, intent.checkpoint());
        saveModel(session, SnapshotProjector.CONTROL_GRAPH, control, cancellation);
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
            TransactionSession session,
            GraphProviderCapabilities caps,
            Model control,
            Resource state,
            PublicationIntent intent,
            Cancellation cancellation) {
        RevisionSpec spec = intent.revisionSpec();
        Set<String> candidatePairings = unifyRelationPairings(intent.views());
        Statement prevStmt = state.getProperty(REVISION);

        if (prevStmt != null) {
            long prevRev = prevStmt.getLong();
            if (spec.revision() < prevRev) {
                throw GraphProviderException.failedPrecondition(
                        "Stale snapshot revision " + spec.revision() + " < " + prevRev);
            }
            if (spec.revision() == prevRev) {
                return applySameRevisionViews(
                        session, caps, control, state, intent, candidatePairings, cancellation);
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
                .addLiteral(VERSION, spec.mappingVersion());
        for (ViewSnapshot view : intent.views()) {
            state.addProperty(PRESENT_VIEW, view.kind());
        }
        for (String pairing : candidatePairings) {
            state.addLiteral(RELATION_PAIRING, pairing);
        }
        applyCheckpoint(control, intent.checkpoint());
        saveModel(session, SnapshotProjector.CONTROL_GRAPH, control, cancellation);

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
            TransactionSession session,
            GraphProviderCapabilities caps,
            Model control,
            Resource state,
            PublicationIntent intent,
            Set<String> candidatePairings,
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
                Model existing = loadModel(session, view.viewGraphIri(), cancellation);
                Model candidate = triplesToModel(view.triples());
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
        boolean checkpointChanged = applyCheckpoint(control, intent.checkpoint());
        if (anyReplaced || checkpointChanged) {
            saveModel(session, SnapshotProjector.CONTROL_GRAPH, control, cancellation);
        }
        return buildReceipt(
                caps,
                intent.document(),
                spec.operationId(),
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

    private static boolean applyCheckpoint(Model control, EventCheckpoint checkpoint) {
        if (checkpoint == null) {
            return false;
        }
        boolean changed = false;
        Resource evt = control.createResource(eventIri(checkpoint.eventId()));
        if (!evt.hasLiteral(EVENT_PROCESSED, true)) {
            evt.removeAll(EVENT_PROCESSED).addLiteral(EVENT_PROCESSED, true);
            changed = true;
        }
        if (checkpoint.hasPartitionOffset()) {
            Resource cp = control.createResource(checkpointIri(checkpoint.topic(), checkpoint.partition()));
            Statement prev = cp.getProperty(NEXT_OFFSET);
            if (prev == null || checkpoint.nextOffset() > prev.getLong()) {
                cp.removeAll(NEXT_OFFSET).addLiteral(NEXT_OFFSET, checkpoint.nextOffset());
                changed = true;
            }
        }
        return changed;
    }

    private static Model loadModel(
            TransactionSession session, String graphIri, Cancellation cancellation) {
        GraphReadResult read = session.readGraph(
                new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(graphIri), false),
                cancellation);
        return triplesToModel(read.triples());
    }

    private static void saveModel(
            TransactionSession session, String graphIri, Model model, Cancellation cancellation) {
        var triples = new ArrayList<RdfTriple>();
        var iter = model.getGraph().find();
        try {
            while (iter.hasNext()) {
                triples.add(PbRdfCodec.fromJenaTriple(iter.next()));
            }
        } finally {
            iter.close();
        }
        session.writeGraph(GraphWriteCommand.replaceNamedGraph(graphIri, triples), cancellation);
    }

    private static Model triplesToModel(List<RdfTriple> triples) {
        Model model = ModelFactory.createDefaultModel();
        for (RdfTriple triple : triples) {
            model.getGraph().add(PbRdfCodec.toJenaTriple(triple));
        }
        return model;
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
            iris.add(guardIri + ":" + kind);
        }
        iris.sort(String::compareTo);
        return iris;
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

    private static String eventIri(String eventId) {
        return SnapshotProjector.NS + "event:" + encodeToken(eventId);
    }

    private static String checkpointIri(String topic, int partition) {
        return SnapshotProjector.NS + "checkpoint:" + encodeToken(topic) + ":" + partition;
    }

    private static String encodeToken(String text) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }
}
