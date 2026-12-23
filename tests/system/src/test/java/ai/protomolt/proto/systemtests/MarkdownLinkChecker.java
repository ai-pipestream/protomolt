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

    private static final String INLINE_DOCS_PREFIX = "docs/";
    private static final int MAX_HEADING_LEVEL = 6;
    /** What GitHub turns into a link without any markup. */
    private static final List<String> AUTOLINKED_PREFIXES = List.of("http://", "https://", "ftp://", "www.");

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

    /**
     * Extracts every path outside fenced code that goes through {@code docs/}, in a code span of
     * any length or in plain text, exactly as written.
     */
    static List<String> extractInlineDocsPaths(String content) {
        List<String> paths = new ArrayList<>();
        MarkdownFences fences = new MarkdownFences();
        for (String line : content.lines().toList()) {
            if (fences.isCode(line)) {
                continue;
            }
            int start = 0;
            while (start < line.length()) {
                int end = start;
                while (end < line.length() && isPathChar(line.charAt(end))) {
                    end++;
                }
                int next = end + 1;
                while (end > start && line.charAt(end - 1) == '.') {
                    end--; // the full stop of a sentence
                }
                String path = line.substring(start, end);
                if (path.startsWith(INLINE_DOCS_PREFIX) || path.contains("/" + INLINE_DOCS_PREFIX)) {
                    paths.add(path);
                }
                start = next;
            }
        }
        return paths;
    }

    private static boolean isPathChar(char ch) {
        return Character.isLetterOrDigit(ch) || "/._-#*~%@+".indexOf(ch) >= 0;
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
     * with spaces as hyphens, other punctuation dropped, and a counter that skips anchors already
     * taken. A heading underlined with {@code =} or {@code -}, or one that holds HTML or an
     * entity, fails here instead of getting a wrong anchor.
     */
    static Set<String> headingAnchors(String markdown) {
        Set<String> anchors = new LinkedHashSet<>();
        Map<String, Integer> repeats = new HashMap<>();
        MarkdownFences fences = new MarkdownFences();
        String previous = "";
        for (String line : markdown.lines().toList()) {
            if (fences.isCode(line)) {
                previous = "";
                continue;
            }
            assertThat(isParagraph(previous) && isUnderline(line))
                    .as("heading '" + previous + "' is underlined; write it with leading hashes")
                    .isFalse();
            previous = line;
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
            String anchor = slug;
            while (!anchors.add(anchor)) {
                anchor = slug + "-" + repeats.merge(slug, 1, Integer::sum);
            }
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
        return docsRoot.relativize(resolved).toString().replace('\\', '/');
    }

    /** Text that an underline would turn into a heading, unlike a list, quote, table or heading. */
    private static boolean isParagraph(String line) {
        String text = line.trim();
        return !text.isEmpty() && "#>-*+|".indexOf(text.charAt(0)) < 0;
    }

    private static boolean isUnderline(String line) {
        String text = line.trim();
        return !text.isEmpty() && (text.charAt(0) == '=' || text.charAt(0) == '-')
                && text.chars().allMatch(ch -> ch == text.charAt(0));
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
            assertThat(!code && (startsHtml(heading, i) || startsEntity(heading, i)))
                    .as("heading '" + heading + "' holds HTML or an entity; write it as plain text")
                    .isFalse();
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

    private static boolean startsHtml(String text, int index) {
        if (text.charAt(index) != '<' || index + 1 == text.length()) {
            return false;
        }
        char next = text.charAt(index + 1);
        return Character.isLetter(next) || next == '/' || next == '!';
    }

    /** A named or numeric character entity such as {@code &amp;} or {@code &#233;}. */
    private static boolean startsEntity(String text, int index) {
        if (text.charAt(index) != '&') {
            return false;
        }
        int end = index + 1;
        if (end < text.length() && text.charAt(end) == '#') {
            end++;
        }
        int name = end;
        while (end < text.length() && Character.isLetterOrDigit(text.charAt(end))) {
            end++;
        }
        return end > name && end < text.length() && text.charAt(end) == ';';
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
                boolean bareUrl = false;
                for (String autolinked : AUTOLINKED_PREFIXES) {
                    bareUrl |= !isWordAt(line, cursor - 1)
                            && line.regionMatches(true, cursor, autolinked, 0, autolinked.length());
                }
                assertThat(stray || startsHtml(line, cursor) || bareUrl)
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
