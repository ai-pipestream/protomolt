package ai.protomolt.proto.schema.apicurio;

import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.models.ArtifactReference;
import io.apicurio.registry.rest.client.models.ArtifactSearchResults;
import io.apicurio.registry.rest.client.models.SearchedArtifact;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Reads a listing of Apicurio page by page, and gives it back only when it is whole. Read as "no
 * more entries", a broken page would let a mirror write over versions it never compared.
 *
 * <p>Each page carries the number of entries of the whole list. Entries that are added or deleted
 * between two pages move the others, so a list whose count changes, or does not fit its entries, is
 * read once more. The second result counts: it fails when it still does not fit, and a count that
 * changes again is accepted.
 */
final class ApicurioListing {

    private static final int PAGE_LIMIT = 100;

    /** One answer: its entries, or null without a readable list, and its count, or null without one. */
    record Page<T>(List<T> entries, Integer count) {
    }

    /** Asks for the entries from {@code offset} on. */
    @FunctionalInterface
    interface Source<T> {
        Page<T> read(int offset, int limit);
    }

    /** Every entry by its name, the last count, and whether the two fit and the count stayed the same. */
    private record Reading<T>(Map<String, T> entries, Integer count, boolean whole, boolean steady) {
    }

    private ApicurioListing() {
    }

    /** The protobuf artifacts of a group. */
    static List<SearchedArtifact> protobufArtifacts(RegistryClient client, String groupId) {
        return read(SearchedArtifact::getArtifactId, (offset, limit) -> {
            ArtifactSearchResults page = client.search().artifacts().get(config -> {
                config.queryParameters.groupId = groupId;
                config.queryParameters.artifactType = "PROTOBUF";
                config.queryParameters.offset = offset;
                config.queryParameters.limit = limit;
            });
            return page == null ? new Page<>(null, null) : new Page<>(page.getArtifacts(), page.getCount());
        });
    }

    /** The references of one version, a list that comes without pages and without a count. */
    static List<ArtifactReference> references(
            RegistryClient client, String groupId, String artifactId, String versionExpression) {
        List<ArtifactReference> references = client.groups().byGroupId(groupId)
                .artifacts().byArtifactId(artifactId)
                .versions().byVersionExpression(versionExpression).references().get();
        if (references == null) {
            throw new ApicurioAnswerException("it gave no readable list of references");
        }
        for (ArtifactReference reference : references) {
            requireName(ArtifactReference::getName, reference);
            requireName(ArtifactReference::getArtifactId, reference);
        }
        return references;
    }

    /**
     * Every entry of a listing, in its order.
     *
     * @param name what no two entries share
     * @throws ApicurioAnswerException when an answer has no readable list, or the list stays shorter
     *         or longer than its count
     */
    static <T> List<T> read(Function<T, String> name, Source<T> source) {
        Reading<T> reading = readOnce(name, source);
        if (!reading.whole() || !reading.steady()) {
            reading = readOnce(name, source);
        }
        if (!reading.whole()) {
            throw new ApicurioAnswerException(reading.count() == null
                    ? "it repeats the same " + reading.entries().size() + " entries on the next page"
                    : "it says that the list has " + reading.count() + " entries and gives "
                            + reading.entries().size() + ", also when it is read once more");
        }
        return List.copyOf(reading.entries().values());
    }

    private static <T> Reading<T> readOnce(Function<T, String> name, Source<T> source) {
        Map<String, T> entries = new LinkedHashMap<>();
        Integer count = null;
        boolean steady = true;
        int offset = 0;
        while (true) {
            Page<T> page = source.read(offset, PAGE_LIMIT);
            requireReadable(page, count, offset);
            steady &= offset == 0 || Objects.equals(count, page.count());
            count = page.count();
            int before = entries.size();
            for (T entry : page.entries()) {
                entries.putIfAbsent(requireName(name, entry), entry);
            }
            // Not the limit: a server may give fewer entries on a page than it is asked for.
            offset += page.entries().size();
            boolean last = count == null ? page.entries().size() < PAGE_LIMIT : offset >= count;
            if (last || entries.size() == before) {
                // The count may drop to less than what is already read, but no page goes beyond it.
                boolean whole = count == null
                        ? last
                        : entries.size() >= count && (page.entries().isEmpty() || offset <= count);
                return new Reading<>(entries, count, whole, steady);
            }
        }
    }

    /**
     * Refuses a page that does not say what it lists. An empty first page needs a count that says
     * so. After a page with a count, one without is broken. The client also reads a count that is
     * not a number, or too large, as none.
     */
    private static void requireReadable(Page<?> page, Integer countBefore, int offset) {
        Integer count = page.count();
        boolean readableCount = count == null ? countBefore == null : count >= 0;
        boolean unexplained = count == null && offset == 0 && page.entries() != null && page.entries().isEmpty();
        if (page.entries() == null || !readableCount || unexplained) {
            throw new ApicurioAnswerException(
                    "it gave no readable list (count " + count + ", offset " + offset + ")");
        }
    }

    private static <T> String requireName(Function<T, String> name, T entry) {
        String value = entry == null ? null : name.apply(entry);
        if (value == null || value.isBlank()) {
            throw new ApicurioAnswerException("an entry of the list has no name");
        }
        return value;
    }
}
