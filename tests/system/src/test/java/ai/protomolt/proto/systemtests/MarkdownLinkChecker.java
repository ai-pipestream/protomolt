package ai.protomolt.proto.systemtests;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Character-scanned link extraction and link validation for {@code SKILL.md} files and
 * {@code docs/llms.txt}, used by {@link AgentSkillsAndLlmsTxtSystemTest}. Example blocks
 * are handled by {@link SkillDocumentParser}.
 */
final class MarkdownLinkChecker {

    /**
     * Where the skills point for repository documentation. An installed plugin runs from
     * its own cached copy, so a relative {@code ../../../../docs/} link would resolve to
     * nothing there; the skills link to the published tree instead.
     */
    static final String PUBLISHED_DOCS_BASE_URL =
            "https://github.com/ai-pipestream/protomolt/blob/main/docs/";

    private static final String FENCE_PREFIX = "```";
    private static final String INLINE_DOCS_PREFIX = "docs/";
    private static final int MAX_HEADING_LEVEL = 6;

    private static final List<String> NON_NORMATIVE_DOC_PREFIXES = List.of(
            "plans/",
            "reviews/",
            "evidence/",
            "design/pipestream-protobuf-mesh/",
            "design/repo-v2-contract-draft/");

    private MarkdownLinkChecker() {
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
        boolean inFence = false;
        for (String line : content.lines().toList()) {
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
                if (span.startsWith(INLINE_DOCS_PREFIX)
                        && !span.contains(" ")
                        && !span.contains("*")) {
                    paths.add(span);
                }
                cursor = closeTick + 1;
            }
        }
        return paths;
    }

    /**
     * Resolves a skill link to the documentation file it publishes. The link must use the
     * published base URL and name a file under {@code docs/} that exists in this checkout,
     * and an anchor must name one of that file's headings; the returned path is relative to
     * {@code docs/} with any anchor removed.
     */
    static String requirePublishedDocsLink(Path docsRoot, String label, MarkdownLink link) {
        String target = stripAnchor(link.target());
        String where = label + " line " + link.lineNumber();
        assertThat(target)
                .as(where + " must link to the published docs tree, not a relative path: "
                        + link.target())
                .startsWith(PUBLISHED_DOCS_BASE_URL);
        String rel = target.substring(PUBLISHED_DOCS_BASE_URL.length());
        assertThat(rel)
                .as(where + " must name a file under docs/: " + link.target())
                .isNotEmpty()
                .doesNotContain("..");
        Path resolved = docsRoot.resolve(rel).normalize();
        assertThat(resolved.startsWith(docsRoot))
                .as(where + " link escapes docs/: " + link.target())
                .isTrue();
        assertThat(resolved)
                .as(where + " links to a docs page that does not exist: " + link.target())
                .isRegularFile();
        requireAnchorNamesHeading(resolved, where, link.target());
        return rel;
    }

    /** Fails when {@code target} carries an anchor that no heading of {@code file} publishes. */
    static void requireAnchorNamesHeading(Path file, String where, String target) {
        int hash = target.indexOf('#');
        if (hash < 0) {
            return;
        }
        assertThat(headingAnchors(readUtf8(file)))
                .as(where + " links to an anchor that no heading of the target page has: " + target)
                .contains(target.substring(hash + 1));
    }

    /**
     * The anchors GitHub gives a page's ATX headings: the rendered heading text in lower case,
     * with spaces as hyphens, other punctuation dropped, and a counter on repeats.
     */
    static Set<String> headingAnchors(String markdown) {
        Set<String> anchors = new LinkedHashSet<>();
        Map<String, Integer> repeats = new HashMap<>();
        boolean inFence = false;
        for (String line : markdown.lines().toList()) {
            if (line.trim().startsWith(FENCE_PREFIX)) {
                inFence = !inFence;
                continue;
            }
            int level = 0;
            while (level < line.length() && line.charAt(level) == '#') {
                level++;
            }
            if (inFence || level == 0 || level > MAX_HEADING_LEVEL
                    || level == line.length() || line.charAt(level) != ' ') {
                continue;
            }
            String slug = slug(line.substring(level).trim());
            int seen = repeats.merge(slug, 1, Integer::sum) - 1;
            anchors.add(seen == 0 ? slug : slug + "-" + seen);
        }
        return anchors;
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

        for (MarkdownLink link : extractMarkdownLinks(content)) {
            requireRelativeDocsLink(docsRoot, link.target(), link.lineNumber());
        }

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
        return requireRelativeDocsLink(docsRoot, target, lineNumber);
    }

    /** Resolves one {@code docs/llms.txt} link, wherever on the page it stands. */
    private static String requireRelativeDocsLink(Path docsRoot, String target, int lineNumber) {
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
        requireAnchorNamesHeading(resolved, "docs/llms.txt line " + lineNumber, target);
        return stripAnchor(target);
    }

    private static String slug(String heading) {
        List<MarkdownLink> links = new ArrayList<>();
        scanLineForLinks(heading, 1, links);
        String text = heading;
        for (MarkdownLink link : links) {
            text = text.replace("](" + link.target() + ")", "]");
        }
        StringBuilder slug = new StringBuilder(text.length());
        text.toLowerCase(Locale.ROOT).codePoints().forEach(ch -> {
            if (Character.isLetterOrDigit(ch) || ch == '-' || ch == '_') {
                slug.appendCodePoint(ch);
            } else if (ch == ' ') {
                slug.append('-');
            }
        });
        return slug.toString();
    }

    private static String readUtf8(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("could not read " + file, e);
        }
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

    record MarkdownLink(String label, String target, int lineNumber) {
    }
}
