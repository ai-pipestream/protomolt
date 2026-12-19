package ai.protomolt.proto.registry;

import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import javax.xml.XMLConstants;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;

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
 * <p>Only direct version elements in the artifact version list count as publications.
 * Reject malformed metadata before writing any files or contacting a remote writer.</p>
 */
final class MavenMetadataXml {

    private static final String DETERMINISTIC_LAST_UPDATED = "20200101000000";
    private static final List<String> VERSION_PATH =
            List.of("metadata", "versioning", "versions", "version");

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

    private static Set<String> existingVersions(MavenCoordinate coordinate, String xml) {
        Set<String> versions = new TreeSet<>();
        if (xml == null || xml.isEmpty()) {
            return versions;
        }
        var factory = XMLInputFactory.newDefaultFactory();
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        factory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setProperty("jdk.xml.maxElementDepth", "32");
        var path = new ArrayList<String>();
        try {
            var reader = factory.createXMLStreamReader(new StringReader(xml));
            try {
                while (reader.hasNext()) {
                    switch (reader.next()) {
                        case XMLStreamConstants.DTD -> throw unreadable(coordinate, "a document type declaration");
                        case XMLStreamConstants.START_ELEMENT -> {
                            String name = reader.getName().toString();
                            if (path.isEmpty() && !name.equals("metadata")) {
                                throw unreadable(coordinate, "an unexpected root element");
                            }
                            path.add(name);
                            if (path.equals(VERSION_PATH)) {
                                if (reader.getAttributeCount() != 0) {
                                    throw unreadable(coordinate, "an attributed version");
                                }
                                String version = reader.getElementText().trim();
                                if (!isSafeVersionToken(version)) {
                                    throw unreadable(coordinate, "an invalid version");
                                }
                                versions.add(version);
                                path.removeLast(); // getElementText consumes the closing element.
                            }
                        }
                        case XMLStreamConstants.END_ELEMENT -> path.removeLast();
                        default -> { }
                    }
                }
            } finally {
                reader.close();
            }
            return versions;
        } catch (XMLStreamException e) {
            throw new RegistryStoreException("Invalid maven-metadata.xml for " + coordinate.toCanonicalString(), e);
        }
    }

    private static RegistryStoreException unreadable(MavenCoordinate coordinate, String what) {
        return new RegistryStoreException(
                "maven-metadata.xml for " + coordinate.groupId() + ":" + coordinate.artifactId()
                        + " holds " + what + ", which cannot be kept when the file is rewritten;"
                        + " fix the file before publishing " + coordinate.toCanonicalString());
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
