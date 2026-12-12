package ai.protomolt.proto.registry;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Validated, immutable Maven artifact coordinate ({@code groupId:artifactId:version[:classifier]})
 * for reproducible descriptor publication.
 *
 * <p>All segments are validated without regular expressions against path-traversal sequences,
 * slashes, colons, whitespace, and {@code -SNAPSHOT} mutable suffixes so every published descriptor
 * coordinate maps deterministically to a confined repository path and an immutable version.</p>
 *
 * @param groupId    dot-separated Maven group identifier (for example {@code ai.protomolt.schemas})
 * @param artifactId Maven artifact identifier
 * @param version    immutable release version string (never ending in {@code -SNAPSHOT})
 * @param classifier optional classifier, normalized to {@code ""} when absent
 */
public record MavenCoordinate(
        String groupId,
        String artifactId,
        String version,
        String classifier) {

    /**
     * Validates and constructs a Maven coordinate.
     */
    public MavenCoordinate {
        validateGroupId(groupId);
        validateToken(artifactId, "artifactId", false);
        validateVersion(version);
        classifier = classifier == null ? "" : classifier;
        if (!classifier.isEmpty()) {
            validateToken(classifier, "classifier", false);
        }
    }

    /**
     * Creates an unclassified Maven coordinate ({@code groupId:artifactId:version}).
     *
     * @param groupId    Maven group identifier
     * @param artifactId Maven artifact identifier
     * @param version    immutable release version
     */
    public MavenCoordinate(String groupId, String artifactId, String version) {
        this(groupId, artifactId, version, "");
    }

    /**
     * Parses {@code groupId:artifactId:version} or {@code groupId:artifactId:version:classifier}
     * without regular expressions.
     *
     * @param coordinate raw colon-delimited coordinate string
     * @return validated {@link MavenCoordinate}
     * @throws IllegalArgumentException if the coordinate syntax or any segment is invalid
     */
    public static MavenCoordinate parse(String coordinate) {
        if (coordinate == null || coordinate.isBlank()) {
            throw new IllegalArgumentException("Maven coordinate must not be blank");
        }
        List<String> parts = splitExact(coordinate, ':');
        if (parts.size() != 3 && parts.size() != 4) {
            throw new IllegalArgumentException(
                    "Invalid Maven coordinate '" + coordinate
                            + "'; expected groupId:artifactId:version[:classifier]");
        }
        String parsedClassifier = parts.size() == 4 ? parts.get(3) : "";
        return new MavenCoordinate(parts.get(0), parts.get(1), parts.get(2), parsedClassifier);
    }

    /** Canonical {@code groupId:artifactId:version[:classifier]} coordinate text. */
    public String toCanonicalString() {
        String base = groupId + ":" + artifactId + ":" + version;
        return classifier.isEmpty() ? base : base + ":" + classifier;
    }

    /** Repository-relative artifact directory ({@code <group/path>/<artifactId>}). */
    public String artifactDirectoryRelativePath() {
        return groupId.replace('.', '/') + "/" + artifactId;
    }

    /** Repository-relative version directory ({@code <group/path>/<artifactId>/<version>}). */
    public String versionDirectoryRelativePath() {
        return artifactDirectoryRelativePath() + "/" + version;
    }

    /** Standard JAR file name ({@code <artifactId>-<version>[-<classifier>].jar}). */
    public String jarFileName() {
        String suffix = classifier.isEmpty() ? "" : "-" + classifier;
        return artifactId + "-" + version + suffix + ".jar";
    }

    /** Standard POM file name ({@code <artifactId>-<version>.pom}). */
    public String pomFileName() {
        return artifactId + "-" + version + ".pom";
    }

    /** Repository-relative JAR file path. */
    public String jarRelativePath() {
        return versionDirectoryRelativePath() + "/" + jarFileName();
    }

    /** Repository-relative POM file path. */
    public String pomRelativePath() {
        return versionDirectoryRelativePath() + "/" + pomFileName();
    }

    /** Repository-relative {@code maven-metadata.xml} file path. */
    public String metadataRelativePath() {
        return artifactDirectoryRelativePath() + "/maven-metadata.xml";
    }

    private static void validateGroupId(String groupId) {
        if (groupId == null || groupId.isEmpty()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        List<String> segments = splitExact(groupId, '.');
        for (String segment : segments) {
            if (segment.isEmpty()) {
                throw new IllegalArgumentException(
                        "groupId must not contain empty dot segments: '" + groupId + "'");
            }
            if (!isAsciiAlphaNumeric(segment.charAt(0))) {
                throw new IllegalArgumentException(
                        "groupId segments must start with an ASCII letter or digit: '"
                                + groupId + "'");
            }
            for (int i = 0; i < segment.length(); i++) {
                char c = segment.charAt(i);
                if (!isAsciiAlphaNumeric(c) && c != '_' && c != '-') {
                    throw new IllegalArgumentException(
                            "groupId segments use [A-Za-z0-9_-]: '" + groupId + "'");
                }
            }
        }
    }

    private static void validateVersion(String version) {
        validateToken(version, "version", true);
        if (isSnapshot(version)) {
            throw new IllegalArgumentException(
                    "Maven descriptor publication requires an immutable release version, not SNAPSHOT: '"
                            + version + "'");
        }
    }

    /**
     * Maven Resolver's snapshot rule: a version ending in {@code SNAPSHOT} in any case
     * ({@code 1.0-SNAPSHOT}, {@code 1.0.SNAPSHOT}, {@code 1.0SNAPSHOT}), or the timestamped form
     * {@code <base>-yyyyMMdd.HHmmss-<build>}, whose base version is {@code <base>-SNAPSHOT}.
     */
    static boolean isSnapshot(String version) {
        if (version.toLowerCase(Locale.ROOT).endsWith("snapshot")) {
            return true;
        }
        int buildDash = version.lastIndexOf('-');
        if (buildDash <= 0 || !allDigits(version, buildDash + 1, version.length())) {
            return false;
        }
        int stampDash = version.lastIndexOf('-', buildDash - 1);
        // yyyyMMdd.HHmmss is 15 characters, and the base before it must not be empty.
        return stampDash > 0
                && buildDash - stampDash - 1 == 15
                && allDigits(version, stampDash + 1, stampDash + 9)
                && version.charAt(stampDash + 9) == '.'
                && allDigits(version, stampDash + 10, buildDash);
    }

    private static boolean allDigits(String text, int from, int to) {
        if (from >= to) {
            return false;
        }
        for (int i = from; i < to; i++) {
            char c = text.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    private static void validateToken(String value, String field, boolean allowPlus) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        if (!isAsciiAlphaNumeric(value.charAt(0))) {
            throw new IllegalArgumentException(
                    field + " must start with an ASCII letter or digit: '" + value + "'");
        }
        if (value.charAt(value.length() - 1) == '.') {
            throw new IllegalArgumentException(
                    field + " must not end with '.': '" + value + "'");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean allowed = isAsciiAlphaNumeric(c)
                    || c == '.'
                    || c == '_'
                    || c == '-'
                    || (allowPlus && c == '+');
            if (!allowed) {
                throw new IllegalArgumentException(
                        "Invalid character in " + field + ": '" + value + "'");
            }
            if (c == '.' && i + 1 < value.length() && value.charAt(i + 1) == '.') {
                throw new IllegalArgumentException(
                        field + " must not contain '..': '" + value + "'");
            }
        }
    }

    private static List<String> splitExact(String text, char delimiter) {
        List<String> parts = new ArrayList<>();
        int start = 0;
        int idx;
        while ((idx = text.indexOf(delimiter, start)) >= 0) {
            parts.add(text.substring(start, idx));
            start = idx + 1;
        }
        parts.add(text.substring(start));
        return parts;
    }

    private static boolean isAsciiAlphaNumeric(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
    }
}
