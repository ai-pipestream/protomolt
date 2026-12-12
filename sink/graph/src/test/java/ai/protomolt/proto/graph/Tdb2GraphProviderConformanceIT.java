package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.conformance.RepositoryPublicationIdentityContract;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import io.grpc.Status;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the shared {@link RepositoryPublicationIdentityContract} against a persistent disk-backed
 * Apache Jena TDB2 {@link JenaGraphProvider}.
 */
class Tdb2GraphProviderConformanceIT extends RepositoryPublicationIdentityContract {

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
    void theJenaProviderDoesNotOfferAPatchFeedItCannotDeliverInCommitOrder() throws Exception {
        assertThat(currentProvider.capabilities().getCapabilitiesList())
                .doesNotContain(GraphCapability.GRAPH_CAPABILITY_PATCH_FEED);
        RdfQuad quad = new RdfQuad(
                new RdfTerm.Iri("https://example.org/tdb2/watched"),
                new RdfTerm.Iri("https://example.org/s1"),
                new RdfTerm.Iri("https://example.org/p1"),
                RdfTerm.Literal.string("watched-value"));
        assertThatThrownBy(() -> currentProvider.subscribePatches(
                        GraphTargetSpec.namedGraph("https://example.org/tdb2/watched"), ops -> {}))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        e -> assertThat(e.code()).isEqualTo(Status.Code.UNIMPLEMENTED));
        assertThatThrownBy(() -> currentProvider.applyPatch(
                        List.of(new RdfPatchOperation.AddQuad(quad)), Cancellation.NONE))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        e -> assertThat(e.code()).isEqualTo(Status.Code.UNIMPLEMENTED));

        GraphProviderCapabilities withFeed = JenaGraphProvider.defaultCapabilities("apache-jena-tdb2")
                .toBuilder()
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_PATCH_FEED)
                .build();
        Path isolated = Files.createDirectories(tempDir.resolve("patch-feed-refused"));
        assertThatThrownBy(() -> JenaGraphProvider.openTdb2(isolated, withFeed))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("GRAPH_CAPABILITY_PATCH_FEED");
    }
}
