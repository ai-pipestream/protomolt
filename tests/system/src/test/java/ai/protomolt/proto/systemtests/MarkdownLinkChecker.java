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

    /**
     * Extracts every inline link outside code. A link written any other way (reference, bare
     * URL, HTML, a label over two lines, a title after the target) fails here instead of going
     * unchecked, so the pages this reads keep to {@code [label](target)}.
     */
    static List<MarkdownLink> extractMarkdownLinks(String content) {
        List<String> lines = content.lines().toList();
        List<MarkdownLink> links = new ArrayList<>();
        MarkdownFences fences = new MarkdownFences();
        for (int i = 0; i < lines.size(); i++) {
            if (!fences.isCode(lines.get(i))) {
                scanLineForLinks(lines.get(i), i + 1, links);
            }
        }
        return links;
    }

    /** Extracts inline backtick spans starting with {@code docs/} outside fenced code blocks. */
    static List<String> extractInlineDocsPaths(String content) {
        List<String> paths = new ArrayList<>();
        MarkdownFences fences = new MarkdownFences();
        for (String line : content.lines().toList()) {
            if (fences.isCode(line)) {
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
        MarkdownFences fences = new MarkdownFences();
        for (String line : markdown.lines().toList()) {
            if (fences.isCode(line)) {
                continue;
            }
            int start = 0;
            while (start < line.length() && line.charAt(start) == ' ') {
                start++;
            }
            int end = start;
            while (end < line.length() && line.charAt(end) == '#') {
                end++;
            }
            int level = end - start;
            if (start > MarkdownFences.maxIndent() || level == 0 || level > MAX_HEADING_LEVEL
                    || end == line.length() || line.charAt(end) != ' ' && line.charAt(end) != '\t') {
                continue;
            }
            String slug = slug(withoutClosingHashes(line.substring(end).trim()));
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

    /** Drops the optional closing run of hashes, which is not part of the heading's text. */
    private static String withoutClosingHashes(String heading) {
        int end = heading.length();
        while (end > 0 && heading.charAt(end - 1) == '#') {
            end--;
        }
        boolean closing = end < heading.length()
                && (end == 0 || Character.isWhitespace(heading.charAt(end - 1)));
        return closing ? heading.substring(0, end).trim() : heading;
    }

    private static String slug(String heading) {
        StringBuilder slug = new StringBuilder(heading.length());
        boolean code = false;
        int i = 0;
        while (i < heading.length()) {
            int ch = heading.codePointAt(i);
            int next = i + Character.charCount(ch);
            if (ch == '`') {
                code = !code;
            } else if (!code && ch == ']' && next < heading.length() && heading.charAt(next) == '(') {
                // A link shows its label only.
                int close = heading.indexOf(')', next);
                next = close < 0 ? next : close + 1;
            } else if (ch == '_' && !code) {
                // A run of underscores inside a word is text; at a word's edge it is emphasis.
                while (next < heading.length() && heading.charAt(next) == '_') {
                    next++;
                }
                if (isWordAt(heading, i - 1) && isWordAt(heading, next)) {
                    slug.append(heading, i, next);
                }
            } else if (Character.isLetterOrDigit(ch) || ch == '-' || ch == '_') {
                slug.appendCodePoint(Character.toLowerCase(ch));
            } else if (ch == ' ') {
                slug.append('-');
            }
            i = next;
        }
        return slug.toString();
    }

    private static boolean isWordAt(String text, int index) {
        return index >= 0 && index < text.length() && Character.isLetterOrDigit(text.charAt(index));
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
            char ch = line.charAt(cursor);
            if (ch == '`') {
                int run = cursor;
                while (run < line.length() && line.charAt(run) == '`') {
                    run++;
                }
                String ticks = line.substring(cursor, run);
                int close = line.indexOf(ticks, run);
                assertThat(close)
                        .as("line " + lineNumber + " has an unclosed code span: " + line)
                        .isGreaterThanOrEqualTo(0);
                cursor = close + ticks.length();
            } else if (ch == '[') {
                int closeBracket = findClosingBracket(line, cursor + 1);
                int closeParen = closeBracket < 0 || !line.startsWith("(", closeBracket + 1)
                        ? -1 : line.indexOf(')', closeBracket + 2);
                assertThat(closeParen)
                        .as("line " + lineNumber + " has a bracket that is not a [label](target) link: " + line)
                        .isGreaterThan(0);
                String target = line.substring(closeBracket + 2, closeParen).trim();
                assertThat(target.chars().noneMatch(Character::isWhitespace) && !target.startsWith("<"))
                        .as("line " + lineNumber + " link target must be a bare path or URL: " + target)
                        .isTrue();
                out.add(new MarkdownLink(line.substring(cursor + 1, closeBracket).trim(), target, lineNumber));
                cursor = closeParen + 1;
            } else {
                boolean stray = ch == ']' && line.startsWith("(", cursor + 1);
                boolean html = ch == '<' && cursor + 1 < line.length()
                        && (Character.isLetter(line.charAt(cursor + 1)) || line.charAt(cursor + 1) == '/'
                        || line.charAt(cursor + 1) == '!');
                boolean bareUrl = line.startsWith("http://", cursor) || line.startsWith("https://", cursor);
                assertThat(stray || html || bareUrl)
                        .as("line " + lineNumber + " has a link or HTML that is not checked; write [label](target): "
                                + line)
                        .isFalse();
                cursor++;
            }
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
