package ai.protomolt.proto.registry;

import java.util.Set;
import java.util.TreeSet;

/**
 * Reads and merges the artifact-level {@code maven-metadata.xml} that
 * {@link MavenDescriptorPublisher} maintains.
 *
 * <p>The merged file holds the group, the artifact, and a {@code versioning} block with
 * {@code latest} and {@code release} set to the version just published, the sorted version list,
 * and a fixed {@code lastUpdated} so identical publications produce identical bytes. Because
 * {@code lastUpdated} is fixed, Maven Resolver, which merges metadata from several repositories
 * by preferring the newest {@code lastUpdated}, prefers another repository's
 * {@code latest}/{@code release} over this one's; pin versions rather than rely on
 * {@code LATEST} or {@code RELEASE} across repositories.</p>
 *
 * <p>An existing file is read without regex. A {@code <version>} this class cannot read back
 * exactly (an attribute, an entity, or a character outside Maven's version alphabet) fails the
 * publication instead of being dropped from the rewritten file. {@code <versions>} and
 * {@code <versioning>} are different elements and are left alone.</p>
 */
final class MavenMetadataXml {

    private static final String DETERMINISTIC_LAST_UPDATED = "20200101000000";
    private static final String CLOSE_VERSION = "</version>";

    private MavenMetadataXml() {
    }

    /** Whether {@code existingXml} already lists {@code coordinate}'s version. */
    static boolean listsVersion(MavenCoordinate coordinate, String existingXml) {
        return existingVersions(coordinate, existingXml).contains(coordinate.version());
    }

    /** {@code existingXml}'s versions plus {@code coordinate}'s, with it as latest and release. */
    static String merge(MavenCoordinate coordinate, String existingXml) {
        Set<String> versions = existingVersions(coordinate, existingXml);
        versions.add(coordinate.version());
        // Like the Maven deploy plugin, latest/release track the version just published
        // rather than the lexicographic maximum (so publishing 1.10 after 1.9 records
        // 1.10 even though "1.9" sorts after "1.10" as plain text).
        String latest = coordinate.version();
        StringBuilder xml = new StringBuilder();
        xml.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        xml.append("<metadata>\n");
        xml.append("  <groupId>").append(MavenDescriptorArtifact.escapeXml(coordinate.groupId()))
                .append("</groupId>\n");
        xml.append("  <artifactId>")
                .append(MavenDescriptorArtifact.escapeXml(coordinate.artifactId()))
                .append("</artifactId>\n");
        xml.append("  <versioning>\n");
        xml.append("    <latest>").append(MavenDescriptorArtifact.escapeXml(latest))
                .append("</latest>\n");
        xml.append("    <release>").append(MavenDescriptorArtifact.escapeXml(latest))
                .append("</release>\n");
        xml.append("    <versions>\n");
        for (String v : versions) {
            xml.append("      <version>").append(MavenDescriptorArtifact.escapeXml(v))
                    .append("</version>\n");
        }
        xml.append("    </versions>\n");
        xml.append("    <lastUpdated>").append(DETERMINISTIC_LAST_UPDATED)
                .append("</lastUpdated>\n");
        xml.append("  </versioning>\n");
        xml.append("</metadata>\n");
        return xml.toString();
    }

    /**
     * Every {@code <version>} of {@code xml}, refusing one this class could not write back
     * unchanged, or a truncated element.
     */
    private static Set<String> existingVersions(MavenCoordinate coordinate, String xml) {
        Set<String> versions = new TreeSet<>();
        if (xml == null || xml.isEmpty()) {
            return versions;
        }
        int cursor = 0;
        while (true) {
            int open = xml.indexOf("<version", cursor);
            if (open < 0) {
                return versions;
            }
            int afterName = open + "<version".length();
            if (afterName >= xml.length()) {
                throw unreadable(coordinate, "an unterminated <version element");
            }
            char next = xml.charAt(afterName);
            if (next != '>') {
                // <versions> and <versioning> share the prefix. Any other continuation
                // is an attribute or an empty element, which this rewrite would drop.
                if (isAsciiLetter(next)) {
                    cursor = afterName;
                    continue;
                }
                throw unreadable(coordinate, "a <version element this reader does not recognize");
            }
            int contentStart = afterName + 1;
            int close = xml.indexOf(CLOSE_VERSION, contentStart);
            if (close < 0) {
                throw unreadable(coordinate, "an unterminated <version> element");
            }
            String candidate = xml.substring(contentStart, close).trim();
            if (!isSafeVersionToken(candidate)) {
                throw unreadable(coordinate, "the version '" + candidate + "'");
            }
            versions.add(candidate);
            cursor = close + CLOSE_VERSION.length();
        }
    }

    private static RegistryStoreException unreadable(MavenCoordinate coordinate, String what) {
        return new RegistryStoreException(
                "maven-metadata.xml for " + coordinate.groupId() + ":" + coordinate.artifactId()
                        + " holds " + what + ", which cannot be kept when the file is rewritten;"
                        + " fix the file before publishing " + coordinate.toCanonicalString());
    }

    private static boolean isAsciiLetter(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
    }

    private static boolean isSafeVersionToken(String candidate) {
        if (candidate.isEmpty() || candidate.contains("..")) {
            return false;
        }
        for (int i = 0; i < candidate.length(); i++) {
            char c = candidate.charAt(i);
            boolean ok = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '.'
                    || c == '_'
                    || c == '-'
                    || c == '+';
            if (!ok) {
                return false;
            }
        }
        return true;
    }
}
