package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.descriptors.DescriptorLoader.DescriptorLoadException;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.RegistryStoreException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Listings that are read in pages: how they go on, when they are read once more, and when they fail. */
class ApicurioListingTest {

    private static final String VERSIONS = "/groups/fed-unit/artifacts/orders/versions";
    private static final String ARTIFACTS = "/search/artifacts";
    private static final String ORDER = "syntax = \"proto3\"; message Order { string id = 1; }";

    private StubApicurio registry;

    @BeforeEach
    void aHundredAndOneVersions() throws Exception {
        registry = new StubApicurio();
        for (int version = 1; version <= 101; version++) {
            registry.answers(VERSIONS + "/" + version + "/content", ORDER);
            registry.answers(VERSIONS + "/" + version + "/references", "[]");
        }
    }

    @AfterEach
    void close() {
        registry.close();
    }

    @Test
    void aServerWithSmallerPagesLosesNothing() {
        registry.answers(VERSIONS, versions(101, 1, 40));
        registry.answers(VERSIONS + "?offset=40", versions(101, 41, 80));
        registry.answers(VERSIONS + "?offset=80", versions(101, 81, 101));
        registry.answers(ARTIFACTS, artifacts(101, 1, 60));
        registry.answers(ARTIFACTS + "?offset=60", artifacts(101, 61, 101));
        ApicurioFederationPeer peer = registry.peer("fed-unit");

        assertThat(labels(peer)).isEqualTo(numbers(1, 101));
        assertThat(listings()).as("no page is read twice").isEqualTo(3);
        assertThat(peer.subjects()).hasSize(101).contains("a1", "a61", "a101");
    }

    @Test
    void aListShorterThanItsCountFailsWithBothNumbersWhenItStaysShort() {
        registry.answers(VERSIONS, versions(3, 1, 2));
        registry.answers(VERSIONS + "?offset=2", versions(3, 1, 0));

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("listing versions of artifact 'fed-unit/orders'")
                .hasMessageContaining("3 entries")
                .hasMessageContaining("gives 2");
        assertThat(listings()).as("two pages, read twice").isEqualTo(4);
        assertThat(registry.requests).as("no version is read from a short list")
                .noneMatch(request -> request.endsWith("/content"));
    }

    @Test
    void aPageWithoutAListIsNamedWithItsPlace() {
        registry.answers(VERSIONS, versions(3, 1, 2));
        registry.answers(VERSIONS + "?offset=2", "{\"count\":3}");

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("no readable list (count 3, offset 2)");
        assertThat(listings()).as("a broken page is not read again").isEqualTo(2);
    }

    /** A server that does not know the offset gives the first page again and again. */
    @Test
    void repeatedEntriesDoNotMakeAListLonger() {
        registry.answers(VERSIONS, versions(3, 1, 2));
        registry.answers(VERSIONS + "?offset=2", versions(3, 1, 2));

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .hasMessageContaining("3 entries").hasMessageContaining("gives 2");
        assertThat(listings()).isEqualTo(4);
    }

    @Test
    void aServerWithoutCountsThatRepeatsItsPageDoesNotHoldTheMirror() {
        registry.answers(VERSIONS, versions(null, 1, 100));
        registry.answers(VERSIONS + "?offset=100", versions(null, 1, 100));

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class).hasMessageContaining("repeats");
        assertThat(listings()).isEqualTo(4);
    }

    @Test
    void aShortListIsReadOnceMore() {
        registry.answersInTurn(VERSIONS, versions(3, 1, 2), versions(3, 1, 3));
        registry.answers(VERSIONS + "?offset=2", versions(3, 1, 0));

        assertThat(labels(registry.peer("fed-unit"))).isEqualTo(numbers(1, 3));
        assertThat(listings()).isEqualTo(3);
    }

    @Test
    void aListLongerThanItsCountIsReadOnceMore() {
        registry.answersInTurn(VERSIONS, versions(1, 1, 2), versions(2, 1, 2));

        assertThat(labels(registry.peer("fed-unit"))).isEqualTo(numbers(1, 2));
        assertThat(listings()).isEqualTo(2);
    }

    /**
     * Version 1 is deleted after the first page. Version 101 moves to the first page then, and the
     * second page does not have it.
     */
    @Test
    void aListThatShrinksBetweenTwoPagesIsReadOnceMore() {
        registry.answersInTurn(VERSIONS, versions(101, 1, 100), versions(100, 2, 101));
        registry.answers(VERSIONS + "?offset=100", versions(100, 1, 0));

        assertThat(labels(registry.peer("fed-unit"))).isEqualTo(numbers(2, 101));
    }

    /** Version 0 is not sorted in: the new entry pushes the last one of the first page to the second. */
    @Test
    void aListThatGrowsBetweenTwoPagesIsReadOnceMore() {
        registry.answersInTurn(ARTIFACTS, artifacts(100, 1, 60), artifacts(101, 0, 100));
        registry.answers(ARTIFACTS + "?offset=60", artifacts(101, 60, 100));

        assertThat(registry.peer("fed-unit").subjects()).hasSize(101).contains("a0", "a60", "a100");
    }

    @Test
    void aSubjectThatIsGoneAtTheSecondReadIsNotANewOne() {
        registry.answersInTurn(VERSIONS, versions(3, 1, 2), null);
        registry.answers(VERSIONS + "?offset=2", versions(3, 1, 0));

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("listing versions of artifact 'fed-unit/orders'");
    }

    @ParameterizedTest(name = "[{index}] artifacts answered with {0}")
    @CsvSource(delimiter = '|', nullValues = "EMPTY", value = {
        "EMPTY",
        "{}",
        "[]",
        "{\"count\":0}",
        "{\"artifacts\":[]}",
        "{\"count\":2,\"artifacts\":[]}",
        "{\"count\":2,\"artifacts\":[{\"artifactId\":\"orders\"}]}",
        "{\"count\":0.5,\"artifacts\":[]}",
        "{\"count\":1,\"artifacts\":[{\"id\":\"orders\"}]}"
    })
    void theLoaderDoesNotReadABrokenListingAsAGroupWithFewerSchemas(String body) {
        registry.answers(ARTIFACTS, body == null ? "" : body);

        assertThatThrownBy(() -> registry.loader("fed-unit").loadDescriptors())
                .isInstanceOf(DescriptorLoadException.class)
                .hasMessageContaining("Failed to search Apicurio");
    }

    @Test
    void theLoaderReadsSmallerPagesToTheEnd() throws Exception {
        for (String artifact : List.of("a1", "a2", "a3")) {
            registry.answers("/groups/fed-unit/artifacts/" + artifact + "/versions/branch=latest/content",
                    ORDER.replace("Order", artifact));
            registry.answers("/groups/fed-unit/artifacts/" + artifact + "/versions/branch=latest/references", "[]");
        }
        registry.answers(ARTIFACTS, artifacts(3, 1, 2));
        registry.answers(ARTIFACTS + "?offset=2", artifacts(3, 3, 3));

        assertThat(registry.loader("fed-unit").loadDescriptors()).hasSize(3);
    }

    private long listings() {
        return registry.requests.stream().filter(("GET " + VERSIONS)::equals).count();
    }

    private static List<String> labels(ApicurioFederationPeer peer) {
        return peer.history("orders").stream().map(FederatedVersion::versionLabel).toList();
    }

    private static List<String> numbers(int first, int last) {
        return IntStream.rangeClosed(first, last).mapToObj(Integer::toString).toList();
    }

    private static String versions(Integer count, int first, int last) {
        return "{\"count\":" + count + ",\"versions\":[" + IntStream.rangeClosed(first, last)
                .mapToObj(number -> "{\"version\":\"" + number + "\",\"globalId\":" + number + "}")
                .collect(Collectors.joining(",")) + "]}";
    }

    private static String artifacts(int count, int first, int last) {
        return "{\"count\":" + count + ",\"artifacts\":[" + IntStream.rangeClosed(first, last)
                .mapToObj(number -> "{\"artifactId\":\"a" + number + "\"}")
                .collect(Collectors.joining(",")) + "]}";
    }
}
