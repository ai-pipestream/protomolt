package ai.protomolt.proto.schema.apicurio;

import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.models.ArtifactReference;
import io.apicurio.registry.rest.client.models.ArtifactSearchResults;
import io.apicurio.registry.rest.client.models.ArtifactSortBy;
import io.apicurio.registry.rest.client.models.SearchedArtifact;

import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Reads a listing of Apicurio page by page, and gives it back only when nothing is missing. Read as
 * "no more entries", a broken page would let a mirror write over versions it never compared.
 *
 * <p>Others may write to the registry in the meantime, which moves the entries behind the ones they
 * add or delete. So every listing is asked for in an order that has no two equal entries, and each
 * page begins with some entries of the page before. A page with one of them leaves no gap. An entry
 * that is there during the whole read is therefore in the result. One that is added or deleted in
 * the meantime may be in it or not.
 *
 * <p>A listing with a gap, or one that does not fit its own count, is read again a few times before
 * it fails.
 */
final class ApicurioListing {

    private static final int PAGE_LIMIT = 100;
    /** How often a listing that does not fit is read before it fails. */
    private static final int MOST_READS = 5;

    /** One answer: its entries, or null without a readable list, and its count, or null without one. */
    record Page<T>(List<T> entries, Integer count) {
    }

    /** Asks for the entries from {@code offset} on. */
    @FunctionalInterface
    interface Source<T> {
        Page<T> read(int offset, int limit);
    }

    /** The entries by their names, and what is wrong with them, or null. */
    private record Reading<T>(Map<String, T> entries, String problem) {
    }

    private ApicurioListing() {
    }

    /** The protobuf artifacts of a group. */
    static List<SearchedArtifact> protobufArtifacts(RegistryClient client, String groupId) {
        return read(SearchedArtifact::getArtifactId, (offset, limit) -> {
            ArtifactSearchResults page = client.search().artifacts().get(config -> {
                config.queryParameters.groupId = groupId;
                config.queryParameters.artifactType = "PROTOBUF";
                // The default is the display name, which several artifacts can share. Before 3.4.0
                // Apicurio then repeats one of them on the next page and leaves out another.
                config.queryParameters.orderby = ArtifactSortBy.ArtifactId;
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

    /** The text of one version. Apicurio does not store an empty one. */
    static byte[] text(RegistryClient client, String groupId, String artifactId, String versionExpression)
            throws IOException {
        byte[] text = new byte[0];
        InputStream answer = client.groups().byGroupId(groupId)
                .artifacts().byArtifactId(artifactId)
                .versions().byVersionExpression(versionExpression).content().get();
        if (answer != null) {
            try (answer) {
                text = answer.readAllBytes();
            }
        }
        if (text.length == 0) {
            throw new ApicurioAnswerException("it gave no text");
        }
        return text;
    }

    /**
     * Every entry of a listing, in its order.
     *
     * @param name what no two entries share
     * @param source gives the entries in an order that depends on nothing but themselves
     * @throws ApicurioAnswerException when an answer has no readable list, or entries stay missing
     */
    static <T> List<T> read(Function<T, String> name, Source<T> source) {
        for (int reads = 1; ; reads++) {
            Reading<T> reading = readOnce(name, source);
            if (reading.problem() == null) {
                return List.copyOf(reading.entries().values());
            }
            if (reads == MOST_READS) {
                throw new ApicurioAnswerException(reading.problem());
            }
        }
    }

    private static <T> Reading<T> readOnce(Function<T, String> name, Source<T> source) {
        Map<String, T> entries = new LinkedHashMap<>();
        Integer count = null;
        int leastCount = Integer.MAX_VALUE;
        int offset = 0;
        int overlap = 0;
        while (true) {
            Page<T> page = source.read(offset, PAGE_LIMIT);
            boolean first = entries.isEmpty();
            requireReadable(page, count, offset, first);
            count = page.count();
            leastCount = count == null ? leastCount : Math.min(leastCount, count);
            int before = entries.size();
            boolean joined = overlap == 0;
            for (T entry : page.entries()) {
                joined |= entries.putIfAbsent(requireName(name, entry), entry) != null;
            }
            if (!joined) {
                return new Reading<>(entries, "entries disappear from the list while it is read");
            }
            // Not the limit: a server may give fewer entries on a page than it is asked for.
            int size = page.entries().size();
            int end = offset + size;
            boolean last = count == null ? size < PAGE_LIMIT : end >= count;
            if (last || entries.size() == before) {
                return new Reading<>(entries, problemOf(entries.size(), last, end, count, leastCount));
            }
            // A server that gives one entry at a time would give the same one again.
            overlap = size == 1 ? 0 : Math.max(1, size / 10);
            offset = end - overlap;
        }
    }

    /** What does not fit when no page follows, or null. */
    private static String problemOf(int entries, boolean last, int end, Integer count, int leastCount) {
        if (count == null) {
            return last ? null : "it repeats the same " + entries + " entries on the next page";
        }
        // While others write, the entries may be fewer than the last count, but not fewer than each.
        return last && end <= count && entries >= leastCount
                ? null
                : "it says that the list has " + count + " entries and gives " + entries
                        + ", also when it is read again";
    }

    /**
     * Refuses a page that does not say what it lists. An empty first page needs a count that says
     * so. After a page with a count, one without is broken. The client also reads a count that is
     * not a number, or too large, as none.
     */
    private static void requireReadable(Page<?> page, Integer countBefore, int offset, boolean first) {
        boolean lostCount = page.count() == null && countBefore != null;
        boolean unexplained = page.count() == null && first && page.entries() != null && page.entries().isEmpty();
        if (page.entries() == null || lostCount || unexplained) {
            throw new ApicurioAnswerException(
                    "it gave no readable list (count " + page.count() + ", offset " + offset + ")");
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
