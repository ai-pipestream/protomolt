package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.descriptors.DescriptorLoader.DescriptorLoadException;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.RegistryStoreException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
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
        registry.lists(VERSIONS, offset -> versions(101, offset + 1, Math.min(offset + 40, 101)));
        registry.lists(ARTIFACTS, offset -> artifacts(101, offset + 1, Math.min(offset + 60, 101)));
        ApicurioFederationPeer peer = registry.peer("fed-unit");

        assertThat(labels(peer)).isEqualTo(numbers(1, 101));
        assertThat(listings()).as("each page begins with a tenth of the one before").isEqualTo(3);
        assertThat(peer.subjects()).hasSize(101).contains("a1", "a61", "a101");
    }

    @Test
    void aListShorterThanItsCountFailsWithBothNumbersWhenItStaysShort() {
        registry.answers(VERSIONS, versions(3, 1, 2));
        registry.answers(VERSIONS + "?offset=1", versions(3, 2, 2));

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("listing versions of artifact 'fed-unit/orders'")
                .hasMessageContaining("3 entries")
                .hasMessageContaining("gives 2");
        assertThat(listings()).as("two pages, read five times").isEqualTo(10);
        assertThat(registry.requests).as("no version is read from a short list")
                .noneMatch(request -> request.endsWith("/content"));
    }

    @Test
    void aPageWithoutAListIsNamedWithItsPlace() {
        registry.answers(VERSIONS, versions(3, 1, 2));
        registry.answers(VERSIONS + "?offset=1", "{\"count\":3}");

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("no readable list (count 3, offset 1)");
        assertThat(listings()).as("a broken page is not read again").isEqualTo(2);
    }

    /** A server that does not know the offset gives the first page again and again. */
    @Test
    void repeatedEntriesDoNotMakeAListLonger() {
        registry.answers(VERSIONS, versions(3, 1, 2));
        registry.answers(VERSIONS + "?offset=1", versions(3, 1, 2));

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .hasMessageContaining("3 entries").hasMessageContaining("gives 2");
        assertThat(listings()).isEqualTo(10);
    }

    @Test
    void aServerWithoutCountsThatRepeatsItsPageDoesNotHoldTheMirror() {
        registry.answers(VERSIONS, versions(null, 1, 100));
        registry.answers(VERSIONS + "?offset=90", versions(null, 1, 100));

        assertThatThrownBy(() -> registry.peer("fed-unit").history("orders"))
                .isInstanceOf(RegistryStoreException.class).hasMessageContaining("repeats");
        assertThat(listings()).isEqualTo(10);
    }

    @Test
    void aShortListIsReadOnceMore() {
        registry.answersInTurn(VERSIONS, versions(3, 1, 2), versions(3, 1, 3));
        registry.answers(VERSIONS + "?offset=1", versions(3, 2, 2));

        assertThat(labels(registry.peer("fed-unit"))).isEqualTo(numbers(1, 3));
        assertThat(listings()).isEqualTo(3);
    }

    @Test
    void aListLongerThanItsCountIsReadOnceMore() {
        registry.answersInTurn(VERSIONS, versions(1, 1, 2), versions(2, 1, 2));

        assertThat(labels(registry.peer("fed-unit"))).isEqualTo(numbers(1, 2));
        assertThat(listings()).isEqualTo(2);
    }

    /** Entries move to the front by more places than two pages have in common. */
    @Test
    void aListThatLosesManyEntriesBetweenTwoPagesIsReadAgain() {
        registry.answersInTurn(VERSIONS, versions(101, 1, 100), versions(90, 12, 101));
        registry.answers(VERSIONS + "?offset=90", versions(90, 1, 0));

        assertThat(labels(registry.peer("fed-unit"))).isEqualTo(numbers(12, 101));
        assertThat(listings()).isEqualTo(3);
    }

    /**
     * Others add and delete entries before every page. What is there all the time must be found.
     * Only a listing with both, added in front and deleted behind, may give up now and then.
     */
    @ParameterizedTest(name = "{0} added and {1} deleted before each page, {2} entries on it")
    @CsvSource({
        "0, 0, 1, 0", "1, 0, 100, 0", "20, 0, 100, 0", "1, 0, 5, 0",
        "0, 5, 100, 0", "0, 9, 100, 0",
        "1, 1, 100, 5", "3, 3, 100, 5", "9, 9, 100, 5", "2, 2, 40, 5"
    })
    void whatIsThereDuringTheWholeReadIsFound(int added, int deleted, int pageSize, int mostGivenUp) {
        int givenUp = 0;
        for (int seed = 0; seed < 200; seed++) {
            Random random = new Random(seed);
            TreeSet<String> held = new TreeSet<>(names(random, 400));
            Set<String> always = new HashSet<>(held);

            ApicurioListing.Source<String> changing = (offset, limit) -> {
                held.addAll(names(random, added));
                for (int entry = 0; entry < deleted; entry++) {
                    String gone = List.copyOf(held).get(random.nextInt(held.size()));
                    held.remove(gone);
                    always.remove(gone);
                }
                return page(held, offset, Math.min(limit, pageSize));
            };

            try {
                assertThat(ApicurioListing.read(Function.identity(), changing))
                        .as("seed %d", seed).doesNotHaveDuplicates().containsAll(always);
            } catch (ApicurioAnswerException e) {
                givenUp++;
            }
        }
        assertThat(givenUp).as("given up, of 200").isLessThanOrEqualTo(mostGivenUp);
    }

    /** The count was lower for a moment, so the entries alone would look like enough. */
    @Test
    void aListThatStopsBeforeItsEndIsNotWhole() {
        assertThatThrownBy(() -> ApicurioListing.read(Function.identity(), (offset, limit) -> switch (offset) {
            case 0 -> new ApicurioListing.Page<>(numbers(1, 100), 101);
            case 90 -> new ApicurioListing.Page<>(numbers(100, 101), 95);
            default -> new ApicurioListing.Page<>(numbers(101, 101), 200);
        })).hasMessageContaining("200 entries").hasMessageContaining("gives 101");
    }

    @Test
    void aListThatKeepsLosingEntriesFailsInTheEnd() {
        TreeSet<String> held = new TreeSet<>(names(new Random(1), 5000));
        AtomicInteger firstPages = new AtomicInteger();

        assertThatThrownBy(() -> ApicurioListing.read(Function.identity(), (offset, limit) -> {
            if (offset == 0) {
                firstPages.incrementAndGet();
            }
            ApicurioListing.Page<String> page = page(held, offset, limit);
            page.entries().forEach(held::remove);
            return page;
        })).isInstanceOf(ApicurioAnswerException.class).hasMessageContaining("entries disappear from the list");
        assertThat(firstPages).hasValue(5);
    }

    private static List<String> names(Random random, int count) {
        return random.ints(count, 0, 1_000_000_000).mapToObj(number -> "%09d".formatted(number)).toList();
    }

    private static ApicurioListing.Page<String> page(TreeSet<String> held, int offset, int limit) {
        return new ApicurioListing.Page<>(held.stream().skip(offset).limit(limit).toList(), held.size());
    }

    @Test
    void aSubjectThatIsGoneAtTheSecondReadIsNotANewOne() {
        registry.answersInTurn(VERSIONS, versions(3, 1, 2), null);
        registry.answers(VERSIONS + "?offset=1", versions(3, 2, 2));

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
        registry.lists(ARTIFACTS, offset -> artifacts(3, offset + 1, Math.min(offset + 2, 3)));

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
