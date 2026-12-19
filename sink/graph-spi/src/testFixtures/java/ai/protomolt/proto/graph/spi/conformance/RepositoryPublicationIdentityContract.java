package ai.protomolt.proto.graph.spi.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.DocumentCoordinate;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.RevisionSpec;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.ViewSnapshot;
import ai.protomolt.proto.graph.v1.GraphPublicationOutcome;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import io.grpc.Status;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Repository-publication operation identity: an operation id is bound to the guard, revision,
 * kind and mapping version it wrote, in the same transaction, across restarts; a conflicting
 * reuse is refused before any write; a replay reports the operation that wrote the revision.
 */
public abstract class RepositoryPublicationIdentityContract extends GraphProviderConformanceContract {
    private static final DocumentCoordinate DOC = new DocumentCoordinate("acct-1", "repo-g", "ds-1", "doc-op");
    private static final String GUARD = "urn:protomolt:graph:v1:document:doc-op:graph";
    private static final String LINKS = GUARD + ":links";
    private static final List<String> ALL_VIEWS = List.of(LINKS, GUARD + ":scheme", GUARD + ":concepts");

    @Test
    void anOperationIdIsBoundToWhatItWroteAndAReplayReportsTheOperationThatWroteIt() throws Exception {
        GraphPublicationReceipt first = provider().publishRevision(
                intent(1L, "op-A", "map-v1", false, "evt-1", 1L), Cancellation.NONE);
        assertThat(first.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLACED);
        assertThat(first.getOperationId()).isEqualTo("op-A");

        // Reusing op-A for another revision and mapping is refused before anything is written.
        assertFailedPrecondition(() -> provider().publishRevision(
                intent(2L, "op-A", "map-v2", false, "evt-2", 5L), Cancellation.NONE));
        assertThat(provider().partitionCheckpoint("doc-events", 0)).isEqualTo(OptionalLong.of(1L));
        assertThat(provider().isEventProcessed("evt-2")).isFalse();
        assertThat(linksTriples(provider())).containsExactly(linkTo(1L));

        // A true replay under another id reports op-A and leaves op-B unbound.
        GraphPublicationReceipt replay = provider().publishRevision(
                intent(1L, "op-B", "map-v1", false, null, 0L), Cancellation.NONE);
        assertThat(replay.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLAYED);
        assertThat(replay.getOperationId()).isEqualTo("op-A");

        // The binding survives a restart.
        GraphProvider reopened = reopenProvider();
        assertFailedPrecondition(() -> reopened.publishRevision(
                intent(1L, "op-A", "map-v1", true, null, 0L), Cancellation.NONE));
        GraphPublicationReceipt replayAfterRestart = reopened.publishRevision(
                intent(1L, "op-A", "map-v1", false, null, 0L), Cancellation.NONE);
        assertThat(replayAfterRestart.getOutcome())
                .isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLAYED);
        assertThat(replayAfterRestart.getOperationId()).isEqualTo("op-A");

        GraphPublicationReceipt second = reopened.publishRevision(
                intent(2L, "op-B", "map-v1", false, "evt-2", 5L), Cancellation.NONE);
        assertThat(second.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLACED);
        assertThat(second.getOperationId()).isEqualTo("op-B");
        assertThat(linksTriples(reopened)).containsExactly(linkTo(2L));

        // A purge id cannot reuse a publication's operation id either.
        assertFailedPrecondition(() -> reopened.fencePurge(
                new PurgeFenceIntent(DOC, GUARD, "op-B", ALL_VIEWS, null), Cancellation.NONE));
        assertThat(reopened.isPurgeFenced(GUARD)).isFalse();

        // A repeated purge keeps the original fence and reports the purge id that set it.
        GraphPublicationReceipt fenced = reopened.fencePurge(
                new PurgeFenceIntent(DOC, GUARD, "purge-1", ALL_VIEWS, null), Cancellation.NONE);
        GraphPublicationReceipt fencedAgain = reopened.fencePurge(
                new PurgeFenceIntent(DOC, GUARD, "purge-2", ALL_VIEWS, null), Cancellation.NONE);
        assertThat(fenced.getOperationId()).isEqualTo("purge-1");
        assertThat(fencedAgain.getOperationId()).isEqualTo("purge-1");
    }

    private static PublicationIntent intent(
            long revision, String operationId, String mapping, boolean tombstone, String eventId, long nextOffset) {
        List<ViewSnapshot> views = tombstone
                ? List.of()
                : List.of(new ViewSnapshot(
                        "links",
                        LINKS,
                        root(revision),
                        Set.of("references->https://example.org/cites"),
                        List.of(linkTo(revision))));
        return new PublicationIntent(
                DOC,
                GUARD,
                new RevisionSpec(revision, operationId, mapping, tombstone, ALL_VIEWS),
                views,
                eventId == null ? null : new EventCheckpoint(eventId, "doc-events", 0, nextOffset));
    }

    private static String root(long revision) {
        return "urn:protomolt:graph:v1:document:doc-op:revision:" + revision;
    }

    private static RdfTriple linkTo(long revision) {
        return new RdfTriple(
                new RdfTerm.Iri(root(revision)),
                new RdfTerm.Iri("https://example.org/cites"),
                new RdfTerm.Iri("https://example.org/identity/target-" + revision));
    }

    private static List<RdfTriple> linksTriples(GraphProvider provider) {
        return provider.readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(LINKS), false),
                        Cancellation.NONE)
                .triples();
    }

    private static void assertFailedPrecondition(Runnable call) {
        assertThatThrownBy(call::run)
                .isInstanceOfSatisfying(GraphProviderException.class,
                        e -> assertThat(e.code()).isEqualTo(Status.Code.FAILED_PRECONDITION));
    }
}
