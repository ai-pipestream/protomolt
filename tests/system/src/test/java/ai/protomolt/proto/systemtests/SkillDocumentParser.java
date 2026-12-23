package ai.protomolt.proto.systemtests;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Frontmatter and executable-example extraction for {@code SKILL.md} files, used by
 * {@link AgentSkillsAndLlmsTxtSystemTest}. Links are handled by {@link MarkdownLinkChecker}.
 */
final class SkillDocumentParser {

    static final String FRONTMATTER_DELIMITER = "---";
    static final String EXAMPLE_INFO = "json protomolt-mcp-example";

    private SkillDocumentParser() {
    }

    /** Parses the leading YAML frontmatter block of a {@code SKILL.md} document. */
    static Map<String, String> parseFrontmatter(String label, String content) {
        List<String> lines = content.lines().toList();
        assertThat(!lines.isEmpty() && lines.getFirst().trim().equals(FRONTMATTER_DELIMITER))
                .as(label + " must begin with YAML frontmatter delimiter '---'")
                .isTrue();

        Map<String, String> fields = new LinkedHashMap<>();
        int closingLine = -1;
        for (int i = 1; i < lines.size(); i++) {
            String line = lines.get(i);
            if (line.trim().equals(FRONTMATTER_DELIMITER)) {
                closingLine = i;
                break;
            }
            int colon = line.indexOf(':');
            assertThat(colon)
                    .as(label + " frontmatter line " + (i + 1) + " must be 'key: value'")
                    .isGreaterThan(0);
            String key = line.substring(0, colon).trim();
            String value = unquote(line.substring(colon + 1).trim());
            fields.put(key, value);
        }
        assertThat(closingLine)
                .as(label + " frontmatter closing '---' delimiter")
                .isGreaterThan(1);
        return fields;
    }

    /**
     * Extracts every {@code json protomolt-mcp-example} block verbatim from markdown. A JSON
     * block without the tag fails, because nothing would run it.
     */
    static List<SkillExample> extractSkillExamples(String fileLabel, String content) {
        List<String> lines = content.lines().toList();
        List<SkillExample> examples = new ArrayList<>();
        MarkdownFences fences = new MarkdownFences();
        int startLine = 0;
        StringBuilder block = null;

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            boolean wasOpen = fences.isOpen();
            fences.isCode(line);
            if (!wasOpen && fences.isOpen()) {
                boolean example = fences.info().equals(EXAMPLE_INFO);
                assertThat(example || !fences.info().toLowerCase(Locale.ROOT).startsWith("json"))
                        .as(fileLabel + ":" + (i + 1) + " has a JSON block that no test runs; tag it `"
                                + EXAMPLE_INFO + "`")
                        .isTrue();
                startLine = i + 1;
                block = example ? new StringBuilder() : null;
            } else if (block != null && !fences.isOpen()) {
                String raw = block.toString().trim();
                assertThat(raw)
                        .as(fileLabel + ":" + startLine + " empty example fence")
                        .isNotEmpty();
                examples.add(new SkillExample(fileLabel, startLine, raw));
                block = null;
            } else if (block != null) {
                block.append(line).append('\n');
            }
        }
        assertThat(fences.isOpen())
                .as(fileLabel + ":" + startLine + " has an unclosed fence")
                .isFalse();
        return examples;
    }

    static boolean isSemverTriplet(String version) {
        int firstDot = version.indexOf('.');
        int secondDot = firstDot < 0 ? -1 : version.indexOf('.', firstDot + 1);
        if (firstDot <= 0 || secondDot <= firstDot + 1 || secondDot >= version.length() - 1) {
            return false;
        }
        if (version.indexOf('.', secondDot + 1) >= 0) {
            return false;
        }
        return isDigits(version.substring(0, firstDot))
                && isDigits(version.substring(firstDot + 1, secondDot))
                && isDigits(version.substring(secondDot + 1));
    }

    private static boolean isDigits(String segment) {
        if (segment.isEmpty()) {
            return false;
        }
        for (int i = 0; i < segment.length(); i++) {
            char ch = segment.charAt(i);
            if (ch < '0' || ch > '9') {
                return false;
            }
        }
        return true;
    }

    private static String unquote(String value) {
        if (value.length() >= 2
                && ((value.startsWith("\"") && value.endsWith("\""))
                || (value.startsWith("'") && value.endsWith("'")))) {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }

    record SkillExample(String file, int startLine, String rawJson) {
        String location() {
            return file + ":" + startLine;
        }
    }
}
