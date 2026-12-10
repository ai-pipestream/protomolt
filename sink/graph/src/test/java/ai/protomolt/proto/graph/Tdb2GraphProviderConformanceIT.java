package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.conformance.GraphProviderConformanceContract;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the shared {@link GraphProviderConformanceContract} against a persistent disk-backed
 * Apache Jena TDB2 {@link JenaGraphProvider}.
 */
class Tdb2GraphProviderConformanceIT extends GraphProviderConformanceContract {

    @TempDir
    Path tempDir;

    private Path tdb2Dir;
    private JenaGraphProvider currentProvider;
    private final List<GraphProvider> extraProviders = new ArrayList<>();

    private static GraphProviderCapabilities tdb2Capabilities() {
        return JenaGraphProvider.defaultCapabilities("apache-jena-tdb2").toBuilder()
                .setMaxRowsPerBatch(4)
                .build();
    }

    @BeforeEach
    void setUp() throws Exception {
        tdb2Dir = Files.createDirectories(tempDir.resolve("primary-tdb2"));
        currentProvider = JenaGraphProvider.openTdb2(tdb2Dir, tdb2Capabilities());
    }

    @AfterEach
    void tearDown() {
        if (currentProvider != null) {
            currentProvider.close();
            currentProvider = null;
        }
        for (GraphProvider extra : extraProviders) {
            extra.close();
        }
        extraProviders.clear();
    }

    @Override
    protected GraphProvider provider() {
        return currentProvider;
    }

    @Override
    protected GraphProvider reopenProvider() {
        currentProvider.close();
        currentProvider = JenaGraphProvider.openTdb2(tdb2Dir, tdb2Capabilities());
        return currentProvider;
    }

    @Override
    protected GraphProvider providerWithCapabilities(GraphProviderCapabilities customCapabilities)
            throws Exception {
        Path isolated = Files.createDirectories(
                tempDir.resolve("custom-" + extraProviders.size()));
        JenaGraphProvider created = JenaGraphProvider.openTdb2(isolated, customCapabilities);
        extraProviders.add(created);
        return created;
    }

    @Test
    void patchSubscriptionReceivesCommittedQuadsFilteredByTargetGraph() throws Exception {
        String watchedGraph = "https://example.org/tdb2/watched";
        String ignoredGraph = "https://example.org/tdb2/ignored";
        var delivered = new ArrayList<RdfPatchOperation>();

        try (AutoCloseable ignored = currentProvider.subscribePatches(
                GraphTargetSpec.namedGraph(watchedGraph), delivered::addAll)) {
            RdfQuad watchedQuad = new RdfQuad(
                    new RdfTerm.Iri(watchedGraph),
                    new RdfTerm.Iri("https://example.org/s1"),
                    new RdfTerm.Iri("https://example.org/p1"),
                    RdfTerm.Literal.string("watched-value"));
            RdfQuad otherQuad = new RdfQuad(
                    new RdfTerm.Iri(ignoredGraph),
                    new RdfTerm.Iri("https://example.org/s2"),
                    new RdfTerm.Iri("https://example.org/p2"),
                    RdfTerm.Literal.string("ignored-value"));

            long count = currentProvider.applyPatch(
                    List.of(
                            new RdfPatchOperation.AddQuad(watchedQuad),
                            new RdfPatchOperation.AddQuad(otherQuad)),
                    Cancellation.NONE);
            assertThat(count).isEqualTo(2L);
            assertThat(delivered).containsExactly(new RdfPatchOperation.AddQuad(watchedQuad));
        }
    }
}
