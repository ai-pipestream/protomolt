package ai.protomolt.proto.systemtests;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Character-scanned parsers and structural validators for {@code SKILL.md} files and
 * {@code docs/llms.txt} used by {@link AgentSkillsAndLlmsTxtSystemTest}.
 */
final class SkillAndLlmsMarkdownParser {

    static final String FRONTMATTER_DELIMITER = "---";
    static final String EXAMPLE_FENCE_OPEN = "```json protomolt-mcp-example";
    static final String FENCE_PREFIX = "```";

    private static final List<String> NON_NORMATIVE_DOC_PREFIXES = List.of(
            "plans/",
            "reviews/",
            "evidence/",
            "design/pipestream-protobuf-mesh/",
            "design/repo-v2-contract-draft/");

    private SkillAndLlmsMarkdownParser() {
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

    /** Extracts every tagged {@code json protomolt-mcp-example} block verbatim from markdown. */
    static List<SkillExample> extractSkillExamples(String fileLabel, String content) {
        List<String> lines = content.lines().toList();
        List<SkillExample> examples = new ArrayList<>();
        boolean inExample = false;
        int startLine = 0;
        StringBuilder block = new StringBuilder();

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            String trimmed = line.trim();
            if (!inExample) {
                if (trimmed.equals(EXAMPLE_FENCE_OPEN)) {
                    inExample = true;
                    startLine = i + 1;
                    block.setLength(0);
                }
            } else if (trimmed.equals(FENCE_PREFIX)) {
                String raw = block.toString().trim();
                assertThat(raw)
                        .as(fileLabel + ":" + startLine + " empty example fence")
                        .isNotEmpty();
                examples.add(new SkillExample(fileLabel, startLine, raw));
                inExample = false;
            } else {
                block.append(line).append('\n');
            }
        }
        assertThat(inExample)
                .as(fileLabel + ":" + startLine + " has an unclosed example fence")
                .isFalse();
        return examples;
    }

    /** Extracts markdown links outside fenced code blocks, honoring inline code spans in labels. */
    static List<MarkdownLink> extractMarkdownLinks(String content) {
        List<String> lines = content.lines().toList();
        List<MarkdownLink> links = new ArrayList<>();
        boolean inFence = false;
        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            if (line.trim().startsWith(FENCE_PREFIX)) {
                inFence = !inFence;
                continue;
            }
            if (!inFence) {
                scanLineForLinks(line, i + 1, links);
            }
        }
        return links;
    }

    /** Extracts inline backtick spans starting with {@code docs/} outside fenced code blocks. */
    static List<String> extractInlineDocsPaths(String content) {
        List<String> paths = new ArrayList<>();
        List<String> lines = content.lines().toList();
        boolean inFence = false;
        for (String line : lines) {
            if (line.trim().startsWith(FENCE_PREFIX)) {
                inFence = !inFence;
                continue;
            }
            if (inFence) {
                continue;
            }
            int cursor = 0;
            while (cursor < line.length()) {
                int openTick = line.indexOf('`', cursor);
                if (openTick < 0) {
                    break;
                }
                int closeTick = line.indexOf('`', openTick + 1);
                if (closeTick < 0) {
                    break;
                }
                String span = line.substring(openTick + 1, closeTick).trim();
                if (span.startsWith("docs/") && !span.contains(" ") && !span.contains("*")) {
                    paths.add(span);
                }
                cursor = closeTick + 1;
            }
        }
        return paths;
    }

    /** Validates {@code docs/llms.txt} structure and returns all indexed relative paths. */
    static Set<String> validateLlmsTxt(Path docsRoot, String content) {
        List<String> lines = content.lines().toList();
        assertThat(lines).as("docs/llms.txt lines").isNotEmpty();
        assertThat(lines.getFirst().startsWith("# ") && lines.getFirst().length() > 2)
                .as("docs/llms.txt must start with an H1 title")
                .isTrue();

        boolean sawSummaryQuote = false;
        int sectionCount = 0;
        Set<String> seenTargets = new LinkedHashSet<>();

        for (int index = 1; index < lines.size(); index++) {
            String line = lines.get(index).trim();
            if (line.isEmpty()) {
                continue;
            }
            if (line.startsWith("> ")) {
                assertThat(sectionCount)
                        .as("blockquote summary must precede H2 sections in docs/llms.txt")
                        .isZero();
                assertThat(line.substring(2).trim()).isNotEmpty();
                sawSummaryQuote = true;
                continue;
            }
            if (line.startsWith("## ")) {
                assertThat(line.substring(3).trim())
                        .as("H2 section title at line " + (index + 1))
                        .isNotEmpty();
                sectionCount++;
                continue;
            }
            if (line.startsWith("- ")) {
                assertThat(sectionCount)
                        .as("bullet entry before first H2 section at line " + (index + 1))
                        .isGreaterThan(0);
                String target = validateLlmsBullet(docsRoot, line, index + 1);
                assertThat(seenTargets.add(target))
                        .as("duplicate docs/llms.txt entry at line " + (index + 1) + ": " + target)
                        .isTrue();
            }
        }

        assertThat(sawSummaryQuote).as("docs/llms.txt must carry a > summary blockquote").isTrue();
        assertThat(sectionCount).as("docs/llms.txt H2 sections").isGreaterThanOrEqualTo(5);
        assertThat(seenTargets).as("docs/llms.txt indexed targets").isNotEmpty();
        return seenTargets;
    }

    /** Collects every public markdown guide path relative to {@code docs/}. */
    static Set<String> collectPublicDocsMarkdown(Path docsRoot) throws IOException {
        Set<String> publicDocs = new TreeSet<>();
        try (Stream<Path> walk = Files.walk(docsRoot)) {
            walk.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".md"))
                    .forEach(path -> {
                        String rel = docsRoot.relativize(path).toString().replace('\\', '/');
                        if (!isNonNormativeArchive(rel)) {
                            publicDocs.add(rel);
                        }
                    });
        }
        return publicDocs;
    }

    static String stripAnchor(String target) {
        int hash = target.indexOf('#');
        return hash < 0 ? target : target.substring(0, hash);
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

    private static String validateLlmsBullet(Path docsRoot, String line, int lineNumber) {
        assertThat(line.startsWith("- ["))
                .as("docs/llms.txt line " + lineNumber + " must start with '- [Title](path): '")
                .isTrue();
        int closeBracket = line.indexOf("](", 3);
        assertThat(closeBracket)
                .as("docs/llms.txt line " + lineNumber + " missing ']('")
                .isGreaterThan(3);
        int closeParen = line.indexOf("): ", closeBracket + 2);
        assertThat(closeParen)
                .as("docs/llms.txt line " + lineNumber + " must follow link with '): description'")
                .isGreaterThan(closeBracket + 2);

        String title = line.substring(3, closeBracket).trim();
        String target = line.substring(closeBracket + 2, closeParen).trim();
        String description = line.substring(closeParen + 3).trim();

        assertThat(title).as("empty link title at line " + lineNumber).isNotEmpty();
        assertThat(description).as("empty description at line " + lineNumber).isNotEmpty();
        assertThat(target)
                .as("docs/llms.txt link at line " + lineNumber)
                .isNotEmpty()
                .doesNotStartWith("/")
                .doesNotStartWith("http://")
                .doesNotStartWith("https://")
                .doesNotContain("..");

        Path resolved = docsRoot.resolve(stripAnchor(target)).normalize();
        assertThat(resolved.startsWith(docsRoot))
                .as("docs/llms.txt link escapes docs/ at line " + lineNumber + ": " + target)
                .isTrue();
        assertThat(resolved)
                .as("docs/llms.txt broken link at line " + lineNumber + ": " + target)
                .isRegularFile();
        return stripAnchor(target);
    }

    private static void scanLineForLinks(String line, int lineNumber, List<MarkdownLink> out) {
        int cursor = 0;
        while (cursor < line.length()) {
            int openBracket = line.indexOf('[', cursor);
            if (openBracket < 0) {
                return;
            }
            int closeBracket = findClosingBracket(line, openBracket + 1);
            if (closeBracket < 0
                    || closeBracket + 1 >= line.length()
                    || line.charAt(closeBracket + 1) != '(') {
                cursor = openBracket + 1;
                continue;
            }
            int closeParen = line.indexOf(')', closeBracket + 2);
            if (closeParen < 0) {
                return;
            }
            String label = line.substring(openBracket + 1, closeBracket).trim();
            String target = line.substring(closeBracket + 2, closeParen).trim();
            out.add(new MarkdownLink(label, target, lineNumber));
            cursor = closeParen + 1;
        }
    }

    private static int findClosingBracket(String line, int from) {
        boolean inCode = false;
        for (int i = from; i < line.length(); i++) {
            char ch = line.charAt(i);
            if (ch == '`') {
                inCode = !inCode;
            } else if (!inCode && ch == ']') {
                return i;
            }
        }
        return -1;
    }

    private static boolean isNonNormativeArchive(String relPath) {
        for (String prefix : NON_NORMATIVE_DOC_PREFIXES) {
            if (relPath.startsWith(prefix)) {
                return true;
            }
        }
        return false;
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

    record MarkdownLink(String label, String target, int lineNumber) {
    }

    record SkillExample(String file, int startLine, String rawJson) {
        String location() {
            return file + ":" + startLine;
        }
    }
}
