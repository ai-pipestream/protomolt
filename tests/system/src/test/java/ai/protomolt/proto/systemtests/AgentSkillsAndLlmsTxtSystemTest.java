package ai.protomolt.proto.systemtests;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.serve.ProtoMoltServe;
import ai.protomolt.proto.systemtests.MarkdownLinkChecker.MarkdownLink;
import ai.protomolt.proto.systemtests.SkillDocumentParser.SkillExample;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end verification for the {@code plugins/protomolt/} agent skill bundle and
 * {@code docs/llms.txt}: validates the marketplace and plugin manifests, skill frontmatter,
 * published documentation links, {@code llms.txt} public-tree coverage, and verbatim JSON-RPC
 * execution of every tagged example block against a live single-process {@link ProtoMoltServe}
 * instance.
 */
class AgentSkillsAndLlmsTxtSystemTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String MARKETPLACE_MANIFEST_REL = ".claude-plugin/marketplace.json";
    private static final String PLUGIN_ROOT_REL = "plugins/protomolt";
    private static final String PLUGIN_MANIFEST_REL = "plugins/protomolt/.claude-plugin/plugin.json";
    private static final String SKILLS_DIR_REL = "plugins/protomolt/skills";
    private static final String DOCS_DIR_REL = "docs";
    private static final String LLMS_TXT_REL = "docs/llms.txt";
    private static final String SKILL_FILENAME = "SKILL.md";
    private static final String EXPECTED_MARKETPLACE_NAME = "protomolt-plugins";
    private static final String EXPECTED_PLUGIN_NAME = "protomolt";
    private static final String EXPECTED_PLUGIN_SOURCE = "./" + PLUGIN_ROOT_REL;
    /**
     * The plugin loads every directory under {@code skills/} on its own; a {@code skills} key
     * in plugin.json would name the same directories a second time.
     */
    private static final String PLUGIN_SKILLS_KEY = "skills";

    private static final String LOOPBACK_HOST = "127.0.0.1";
    private static final String LOOPBACK_IPV4_CIDR = "127.0.0.0/8";
    private static final String LOOPBACK_IPV6_CIDR = "::1/128";
    private static final String MCP_PROTOCOL_VERSION = "2025-06-18";
    private static final String HEADER_CONTENT_TYPE = "content-type";
    private static final String HEADER_ACCEPT = "accept";
    private static final String HEADER_MCP_SESSION_ID = "Mcp-Session-Id";
    private static final String HEADER_MCP_PROTOCOL_VERSION = "MCP-Protocol-Version";
    private static final String CONTENT_TYPE_JSON = "application/json";
    private static final String ACCEPT_MCP_STREAMABLE = "application/json, text/event-stream";

    private static final int MIN_DESCRIPTION_LENGTH = 40;
    private static final int MIN_DOCS_LINKS_PER_SKILL = 4;
    private static final int MIN_EXAMPLES_PER_SKILL = 2;
    private static final int MIN_TOTAL_EXAMPLES = 6;
    private static final int MIN_SERVE_TOOLS = 45;

    @Test
    void marketplaceAndPluginManifestsPublishTheSkillsWithPublishedDocLinks() throws Exception {
        Path root = repositoryRoot();
        Path docsRoot = root.resolve(DOCS_DIR_REL);

        JsonNode manifest = readJson(root.resolve(PLUGIN_MANIFEST_REL));
        assertThat(manifest.path("name").asText().trim()).isEqualTo(EXPECTED_PLUGIN_NAME);
        String version = manifest.path("version").asText().trim();
        assertThat(SkillDocumentParser.isSemverTriplet(version))
                .as("plugin.json version must be MAJOR.MINOR.PATCH")
                .isTrue();
        assertThat(manifest.path("description").asText().trim())
                .hasSizeGreaterThanOrEqualTo(MIN_DESCRIPTION_LENGTH);
        assertThat(manifest.has(PLUGIN_SKILLS_KEY))
                .as("plugin.json must not repeat the default skills/ scan in a skills key")
                .isFalse();

        validateMarketplace(readJson(root.resolve(MARKETPLACE_MANIFEST_REL)), version);

        List<Path> skillFiles = listSkillFiles(root.resolve(SKILLS_DIR_REL));
        assertThat(skillFiles).as("skill directories under " + SKILLS_DIR_REL).isNotEmpty();
        for (Path skillFile : skillFiles) {
            assertThat(skillFile).isRegularFile();
            validateSkillDocument(root, docsRoot, skillFile);
        }
    }

    @Test
    void skillDocumentationAndMarketplaceAvoidForgeSpecificUrls() throws Exception {
        Path root = repositoryRoot();
        List<Path> documents = new ArrayList<>(listSkillFiles(root.resolve(SKILLS_DIR_REL)));
        documents.add(root.resolve("README.md"));
        documents.add(root.resolve("docs/surface/mcp.md"));
        documents.add(root.resolve(MARKETPLACE_MANIFEST_REL));

        for (Path document : documents) {
            String content = Files.readString(document, StandardCharsets.UTF_8);
            assertThat(content)
                    .as(root.relativize(document) + " must use repository-relative documentation"
                            + " references and marketplace shorthand")
                    .doesNotContain("github.com", "git.rokkon.com");
        }
    }

    @Test
    void llmsTxtIndexesPublicDocsWithZeroBrokenOrDuplicateLinks() throws Exception {
        Path root = repositoryRoot();
        Path docsRoot = root.resolve(DOCS_DIR_REL);
        Path llmsFile = root.resolve(LLMS_TXT_REL);
        assertThat(llmsFile).isRegularFile();

        String content = Files.readString(llmsFile, StandardCharsets.UTF_8);
        Set<String> indexedPaths = MarkdownLinkChecker.validateLlmsTxt(docsRoot, content);

        Set<String> publicMarkdownDocs =
                MarkdownLinkChecker.collectPublicDocsMarkdown(docsRoot);
        Set<String> unindexed = new TreeSet<>(publicMarkdownDocs);
        unindexed.removeAll(indexedPaths);
        assertThat(unindexed)
                .as("every public markdown guide under docs/ must appear in docs/llms.txt")
                .isEmpty();
    }

    @Test
    void everySkillExampleExecutesVerbatimAgainstLiveInProcessProtoMoltServe(
            @TempDir Path tempDir) throws Exception {
        Path root = repositoryRoot();
        List<Path> skillFiles = listSkillFiles(root.resolve(SKILLS_DIR_REL));
        List<SkillExample> examples = new ArrayList<>();
        for (Path skillFile : skillFiles) {
            List<SkillExample> parsed = SkillDocumentParser.extractSkillExamples(
                    root.relativize(skillFile).toString(),
                    Files.readString(skillFile, StandardCharsets.UTF_8));
            assertThat(parsed)
                    .as("executable examples in " + root.relativize(skillFile))
                    .hasSizeGreaterThanOrEqualTo(MIN_EXAMPLES_PER_SKILL);
            examples.addAll(parsed);
        }
        assertThat(examples)
                .as("total parsed skill examples across plugins/protomolt/skills")
                .hasSizeGreaterThanOrEqualTo(MIN_TOTAL_EXAMPLES);

        OutboundChannelPolicy loopbackPolicy = OutboundChannelPolicy.builder()
                .allowCidr(LOOPBACK_IPV4_CIDR)
                .allowCidr(LOOPBACK_IPV6_CIDR)
                .build();
        ProtoMoltServe.Options options = new ProtoMoltServe.Options(
                LOOPBACK_HOST,
                0,
                0,
                tempDir.resolve("registry.git"),
                0,
                null,
                false,
                null,
                null,
                List.of(),
                tempDir.resolve("service-workspace"),
                loopbackPolicy,
                tempDir.resolve("workflow-workspace"));

        int executed = 0;
        try (ProtoMoltServe serve = ProtoMoltServe.start(options);
             HttpClient http = HttpClient.newHttpClient()) {
            URI endpoint = URI.create("http://" + LOOPBACK_HOST + ":" + serve.httpPort() + "/mcp");
            McpHttpSession session = openMcpSession(http, endpoint);

            for (SkillExample example : examples) {
                JsonNode request = MAPPER.readTree(example.rawJson());
                assertThat(request.path("jsonrpc").asText())
                        .as(example.location())
                        .isEqualTo("2.0");
                assertThat(request.hasNonNull("id"))
                        .as(example.location() + " must carry a JSON-RPC id")
                        .isTrue();

                HttpResponse<String> httpResponse = sendVerbatim(
                        http, endpoint, session, example.rawJson());
                assertThat(httpResponse.statusCode())
                        .as("HTTP status for " + example.location())
                        .isEqualTo(200);

                JsonNode response = MAPPER.readTree(httpResponse.body());
                assertJsonRpcSuccess(example, request, response);
                executed++;
            }
        }
        assertThat(executed).isEqualTo(examples.size());
    }

    @Test
    void validatorsRejectBrokenLinksMissingFrontmatterAndUnclosedExampleFences(
            @TempDir Path tempDir) throws Exception {
        Path docsRoot = tempDir.resolve("docs");
        Files.createDirectories(docsRoot.resolve("surface"));
        Files.writeString(docsRoot.resolve("README.md"), "# Docs\n", StandardCharsets.UTF_8);

        Path brokenSkill = tempDir.resolve("broken/SKILL.md");
        Files.createDirectories(brokenSkill.getParent());
        Files.writeString(brokenSkill, """
                ---
                name: broken
                description: Valid description text that exceeds forty characters easily.
                ---

                `docs/surface/missing.md`
                """, StandardCharsets.UTF_8);
        assertThatThrownBy(() -> validateSkillDocument(tempDir, docsRoot, brokenSkill))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("surface/missing.md");

        Files.writeString(brokenSkill, Files.readString(brokenSkill, StandardCharsets.UTF_8)
                .replace("`docs/surface/missing.md`", "[Docs](../../docs/README.md)"), StandardCharsets.UTF_8);
        assertThatThrownBy(() -> validateSkillDocument(tempDir, docsRoot, brokenSkill))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("../../docs/README.md");

        Files.writeString(brokenSkill, Files.readString(brokenSkill, StandardCharsets.UTF_8)
                .replace("[Docs](../../docs/README.md)", "`docs/README.md#top`"), StandardCharsets.UTF_8);
        assertThatThrownBy(() -> validateSkillDocument(tempDir, docsRoot, brokenSkill))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("README.md#top");

        String missingTargetLlms = """
                # ProtoMolt

                > Summary line.

                ## Overview

                - [Docs](README.md): Existing file.
                - [Broken](surface/missing.md): Does not exist.
                """;
        assertThatThrownBy(() ->
                MarkdownLinkChecker.validateLlmsTxt(docsRoot, missingTargetLlms))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("surface/missing.md");

        String escapingTargetLlms = """
                # ProtoMolt

                > Summary line.

                ## Overview

                - [Escape](../settings.gradle): Must not escape docs/.
                """;
        assertThatThrownBy(() ->
                MarkdownLinkChecker.validateLlmsTxt(docsRoot, escapingTargetLlms))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("../settings.gradle");

        assertThatThrownBy(() ->
                SkillDocumentParser.parseFrontmatter(
                        "test/SKILL.md", "# Missing frontmatter\n"))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("frontmatter");

        String unclosedFence = """
                ---
                name: broken-skill
                description: Valid description text that exceeds forty characters easily.
                ---

                ```json protomolt-mcp-example
                {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
                """;
        assertThatThrownBy(() ->
                SkillDocumentParser.extractSkillExamples("broken/SKILL.md", unclosedFence))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("unclosed");
    }

    @Test
    void llmsTxtValidatorChecksProseLinksAndAnchors(@TempDir Path docsRoot) throws Exception {
        Files.writeString(docsRoot.resolve("README.md"), "# Docs\n", StandardCharsets.UTF_8);
        String page = """
                # ProtoMolt

                > Summary line.

                Start at [%s](%s).

                ## One

                - [Docs](%s): Existing file.

                ## Two

                ## Three

                ## Four

                ## Five
                """;

        assertThat(MarkdownLinkChecker.validateLlmsTxt(docsRoot,
                page.formatted("Docs", "README.md#docs", "README.md#docs")))
                .containsExactly("README.md");
        for (String dead : List.of("missing.md", "README.md#no-such-heading")) {
            assertThatThrownBy(() -> MarkdownLinkChecker.validateLlmsTxt(docsRoot,
                    page.formatted("Docs", dead, "README.md")))
                    .as("prose link to " + dead)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("line 5")
                    .hasMessageContaining(dead);
        }
        for (String spelling : List.of("README.md", "./README.md", ".//README.md#docs")) {
            assertThatThrownBy(() -> MarkdownLinkChecker.validateLlmsTxt(docsRoot,
                    page.formatted("Docs", "README.md", "README.md)" + ": One.\n- [Again](" + spelling)))
                    .as("second entry as " + spelling)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("duplicate");
        }
        assertThatThrownBy(() -> MarkdownLinkChecker.validateLlmsTxt(docsRoot,
                page.formatted("Docs", "README.md", "README.md#no-such-heading")))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("line 9")
                .hasMessageContaining("README.md#no-such-heading");
    }

    @Test
    void headingAnchorsFollowTheRenderedHeadingText() {
        assertThat(MarkdownLinkChecker.headingAnchors("""
                # The `call_action` verb, step 1.2
                ## See [the guide](guide.md#part)
                ## Notes
                ## Notes
                #not-a-heading
                ```sh
                # a shell comment
                ```
                """))
                .containsExactly("the-call_action-verb-step-12", "see-the-guide",
                        "notes", "notes-1");
        assertThat(MarkdownLinkChecker.headingAnchors("""
                ## Install the agent skills ##
                ## Run _only_ __this__ snake_case
                   ## Indented
                ## C#
                ~~~sh
                # in a tilde fence
                ~~~
                ````md
                ```
                # in a longer fence
                ```
                ````
                ## After
                """))
                .containsExactly("install-the-agent-skills", "run-only-this-snake_case",
                        "indented", "c", "after");
        assertThat(MarkdownLinkChecker.headingAnchors("# Notes\n# Notes-1\n# Notes\n# Notes\n"))
                .containsExactly("notes", "notes-1", "notes-2", "notes-3");
        assertThat(MarkdownLinkChecker.headingAnchors("- item\n---\n| a |\n---\n\n---\n# End\n"))
                .containsExactly("end");
        for (String underlined : List.of("Title\n=====\n", "Title\n---\n")) {
            assertThatThrownBy(() -> MarkdownLinkChecker.headingAnchors(underlined))
                    .as(underlined)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("'Title' is underlined");
        }
        assertThat(MarkdownLinkChecker.headingAnchors("# Fish & Chips; 1 < 2\n# `<code>` &c.\n"))
                .containsExactly("fish--chips-1--2", "code-c");
        for (String markup : List.of("Run <code>serve</code>", "Fish &amp; Chips", "Caf&#233; menu", "Caf&#xe9;")) {
            assertThatThrownBy(() -> MarkdownLinkChecker.headingAnchors("## " + markup))
                    .as(markup)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("holds HTML or an entity");
        }
    }

    @Test
    void everyDocsPathOutsideAFenceIsExtractedHoweverItIsWritten() {
        assertThat(MarkdownLinkChecker.extractInlineDocsPaths("""
                Read `docs/a.md`, ``docs/b.md`` and docs/c.md.
                See "docs/d.md#part" (or ./docs/e.md); run `cat docs/f.md` and `docs/*.md`.
                ```shell
                ls docs/fenced.md
                ```
                Not a path: docs, mydocs/g.md.
                """))
                .containsExactly("docs/a.md", "docs/b.md", "docs/c.md", "docs/d.md#part",
                        "./docs/e.md", "docs/f.md", "docs/*.md");
    }

    @Test
    void linksWrittenInAFormNobodyChecksAreRefused() {
        assertThat(MarkdownLinkChecker.extractMarkdownLinks("""
                A [guide](README.md) and `[code](gone.md)`, then [`a`](b.md).
                ~~~
                [fenced](gone.md)
                ~~~
                """))
                .extracting(MarkdownLink::target)
                .containsExactly("README.md", "b.md");
        for (String line : List.of(
                "See [the guide][g].",
                "[g]: gone.md",
                "See [guide].",
                "See [the",
                "old guide](gone.md)",
                "See [the [old] guide](gone.md)",
                "[![badge](a.svg)](gone.md)",
                "[guide](gone.md \"A title\")",
                "[guide](<gone.md>)",
                "<https://example.com/gone>",
                "https://example.com/gone",
                "See ftp://example.com/gone.",
                "See www.example.com/gone.",
                "<a href=\"gone.md\">guide</a>",
                "An unclosed ` tick [guide](gone.md)")) {
            assertThatThrownBy(() -> MarkdownLinkChecker.extractMarkdownLinks("Text.\n" + line))
                    .as(line)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("line 2");
        }
    }

    @Test
    void aJsonBlockThatNoTestRunsIsRefused() {
        for (String open : List.of("```json", "~~~json", "````JSON example")) {
            String fence = open.substring(0, open.toLowerCase(java.util.Locale.ROOT).indexOf("json"));
            assertThatThrownBy(() -> SkillDocumentParser.extractSkillExamples(
                    "test/SKILL.md", open + "\n{}\n" + fence + "\n"))
                    .as(open)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("test/SKILL.md:1");
        }
        String call = "{\"jsonrpc\": \"2.0\", \"id\": 1, \"method\": \"tools/list\"}";
        for (String hidden : List.of(
                "```\n" + call + "\n```",
                "```text\n\n  " + call + "\n```",
                "```\n[1]\n```",
                "```shell\ncurl -d '" + call + "' http://host/mcp\n```",
                "    " + call,
                "Send `" + call + "`.")) {
            assertThatThrownBy(() -> SkillDocumentParser.extractSkillExamples("test/SKILL.md", hidden))
                    .as(hidden)
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("has JSON that no test runs");
        }
        assertThat(SkillDocumentParser.extractSkillExamples("test/SKILL.md", """
                ```shell
                echo '{}'
                ```
                ```json protomolt-mcp-example
                {"id": 1}
                ```
                """))
                .extracting(SkillExample::rawJson)
                .containsExactly("{\"id\": 1}");
    }

    private static void validateSkillDocument(Path root, Path docsRoot, Path skillFile)
            throws IOException {
        String label = root.relativize(skillFile).toString();
        String expectedName = skillFile.getParent().getFileName().toString();
        String content = Files.readString(skillFile, StandardCharsets.UTF_8);

        Map<String, String> frontmatter =
                SkillDocumentParser.parseFrontmatter(label, content);
        assertThat(frontmatter.get("name"))
                .as(label + " frontmatter name")
                .isEqualTo(expectedName);
        assertThat(frontmatter.get("description"))
                .as(label + " frontmatter description")
                .isNotNull()
                .hasSizeGreaterThanOrEqualTo(MIN_DESCRIPTION_LENGTH);

        assertThat(content)
                .as(label + " must not use forge-specific documentation URLs")
                .doesNotContain("github.com", "git.rokkon.com");

        assertThat(MarkdownLinkChecker.extractMarkdownLinks(content))
                .as(label + " names its guides as `docs/...` paths; an installed skill has no page to link to")
                .isEmpty();

        Set<String> linkedDocs = new LinkedHashSet<>();
        for (String inlineDocPath : MarkdownLinkChecker.extractInlineDocsPaths(content)) {
            linkedDocs.add(inlineDocPath);
            Path resolved = root.resolve(
                    MarkdownLinkChecker.stripAnchor(inlineDocPath)).normalize();
            assertThat(resolved.startsWith(docsRoot))
                    .as(label + " inline docs reference escapes docs/: " + inlineDocPath)
                    .isTrue();
            assertThat(resolved)
                    .as(label + " broken inline docs path: " + inlineDocPath)
                    .isRegularFile();
            MarkdownLinkChecker.requireAnchorNamesHeading(resolved, label, inlineDocPath);
        }
        assertThat(linkedDocs)
                .as(label + " must reference distinct docs/ guides")
                .hasSizeGreaterThanOrEqualTo(MIN_DOCS_LINKS_PER_SKILL);
    }

    private static void validateMarketplace(JsonNode marketplace, String pluginVersion) {
        assertThat(marketplace.path("name").asText().trim())
                .as("marketplace.json name")
                .isEqualTo(EXPECTED_MARKETPLACE_NAME);
        assertThat(marketplace.path("owner").path("name").asText().trim())
                .as("marketplace.json owner.name")
                .isNotEmpty();
        assertThat(marketplace.path("owner").has("url"))
                .as("marketplace.json owner must not name a forge-specific URL")
                .isFalse();
        JsonNode plugins = marketplace.path("plugins");
        assertThat(plugins.isArray() && plugins.size() == 1)
                .as("marketplace.json must list exactly the protomolt plugin")
                .isTrue();
        JsonNode entry = plugins.get(0);
        assertThat(entry.path("name").asText().trim()).isEqualTo(EXPECTED_PLUGIN_NAME);
        assertThat(entry.path("source").asText().trim())
                .as("marketplace.json plugin source must be the in-repository plugin directory")
                .isEqualTo(EXPECTED_PLUGIN_SOURCE);
        assertThat(entry.path("version").asText().trim())
                .as("marketplace.json plugin version must match plugin.json")
                .isEqualTo(pluginVersion);
        assertThat(entry.path("description").asText().trim())
                .hasSizeGreaterThanOrEqualTo(MIN_DESCRIPTION_LENGTH);
    }

    private static JsonNode readJson(Path file) throws IOException {
        assertThat(file).isRegularFile();
        return MAPPER.readTree(Files.readString(file, StandardCharsets.UTF_8));
    }

    private static void assertJsonRpcSuccess(SkillExample example, JsonNode request,
                                             JsonNode response) {
        String label = example.location();
        assertThat(response.path("jsonrpc").asText()).as(label).isEqualTo("2.0");
        assertThat(response.get("id")).as(label + " id").isEqualTo(request.get("id"));
        assertThat(response.has("error"))
                .as(() -> label + " returned JSON-RPC error: " + response.get("error"))
                .isFalse();
        assertThat(response.has("result")).as(label + " missing result").isTrue();

        JsonNode result = response.path("result");
        String method = request.path("method").asText();
        switch (method) {
            case "tools/call" -> assertToolCallResult(label, request, result);
            case "tools/list" -> assertThat(result.path("tools").size())
                    .as(label + " tools/list count")
                    .isGreaterThanOrEqualTo(MIN_SERVE_TOOLS);
            case "resources/list" -> assertThat(result.path("resources").findValuesAsText("uri"))
                    .as(label + " resources/list")
                    .contains("protomolt://workspace");
            case "resources/templates/list" -> assertThat(
                    result.path("resourceTemplates").isEmpty())
                    .as(label + " resources/templates/list must be non-empty")
                    .isFalse();
            case "resources/read" -> {
                JsonNode contents = result.path("contents");
                assertThat(contents.isArray() && !contents.isEmpty())
                        .as(label + " resources/read contents")
                        .isTrue();
                assertThat(contents.get(0).path("text").asText().trim())
                        .as(label + " resources/read text")
                        .isNotEmpty();
            }
            default -> throw new AssertionError(
                    label + " uses unsupported MCP method in skill example: " + method);
        }
    }

    private static void assertToolCallResult(String label, JsonNode request, JsonNode result) {
        String toolName = request.path("params").path("name").asText();
        assertThat(toolName).as(label + " tool name").isNotBlank();
        assertThat(result.path("isError").asBoolean(false))
                .as(() -> label + " (" + toolName + ") returned tool error: " + result)
                .isFalse();
        assertThat(result.path("content").isArray() && !result.path("content").isEmpty())
                .as(label + " (" + toolName + ") content blocks")
                .isTrue();
        assertThat(result.has("structuredContent") && result.get("structuredContent").isObject())
                .as(label + " (" + toolName + ") structuredContent")
                .isTrue();

        JsonNode structured = result.get("structuredContent");
        if (structured.has("ok") && structured.get("ok").isBoolean()) {
            assertThat(structured.get("ok").asBoolean())
                    .as(() -> label + " (" + toolName + ") reported ok=false: " + structured)
                    .isTrue();
        }
        if (structured.has("valid") && structured.get("valid").isBoolean()) {
            assertThat(structured.get("valid").asBoolean())
                    .as(() -> label + " (" + toolName + ") reported valid=false: " + structured)
                    .isTrue();
        }
        if (structured.has("compatible") && structured.get("compatible").isBoolean()) {
            assertThat(structured.get("compatible").asBoolean())
                    .as(() -> label + " (" + toolName + ") reported incompatible: " + structured)
                    .isTrue();
        }
    }

    private static McpHttpSession openMcpSession(HttpClient http, URI endpoint) throws Exception {
        String initPayload = """
                {
                  "jsonrpc": "2.0",
                  "id": 0,
                  "method": "initialize",
                  "params": {
                    "protocolVersion": "%s",
                    "capabilities": {},
                    "clientInfo": {"name": "protomolt-skill-verifier", "version": "0.1.0"}
                  }
                }
                """.formatted(MCP_PROTOCOL_VERSION);
        HttpRequest initRequest = HttpRequest.newBuilder(endpoint)
                .header(HEADER_CONTENT_TYPE, CONTENT_TYPE_JSON)
                .header(HEADER_ACCEPT, ACCEPT_MCP_STREAMABLE)
                .POST(HttpRequest.BodyPublishers.ofString(initPayload))
                .build();
        HttpResponse<String> initResponse = http.send(
                initRequest, HttpResponse.BodyHandlers.ofString());
        assertThat(initResponse.statusCode()).isEqualTo(200);
        String sessionId = initResponse.headers().firstValue(HEADER_MCP_SESSION_ID).orElseThrow();
        String negotiatedVersion = MAPPER.readTree(initResponse.body())
                .path("result").path("protocolVersion").asText();
        assertThat(negotiatedVersion).isNotBlank();

        McpHttpSession session = new McpHttpSession(sessionId, negotiatedVersion);
        HttpResponse<String> ready = sendVerbatim(
                http,
                endpoint,
                session,
                "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
        assertThat(ready.statusCode()).isEqualTo(202);
        return session;
    }

    private static HttpResponse<String> sendVerbatim(HttpClient http, URI endpoint,
                                                     McpHttpSession session, String rawJson)
            throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(endpoint)
                .header(HEADER_CONTENT_TYPE, CONTENT_TYPE_JSON)
                .header(HEADER_ACCEPT, ACCEPT_MCP_STREAMABLE)
                .header(HEADER_MCP_SESSION_ID, session.sessionId())
                .header(HEADER_MCP_PROTOCOL_VERSION, session.protocolVersion())
                .POST(HttpRequest.BodyPublishers.ofString(rawJson))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static Set<String> listDirectoryNames(Path parent) throws IOException {
        Set<String> names = new LinkedHashSet<>();
        try (Stream<Path> children = Files.list(parent)) {
            children.filter(Files::isDirectory)
                    .map(path -> path.getFileName().toString())
                    .sorted()
                    .forEach(names::add);
        }
        return names;
    }

    private static List<Path> listSkillFiles(Path skillsRoot) throws IOException {
        List<Path> files = new ArrayList<>();
        for (String dir : listDirectoryNames(skillsRoot)) {
            files.add(skillsRoot.resolve(dir).resolve(SKILL_FILENAME));
        }
        return files;
    }

    private static Path repositoryRoot() throws IOException {
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null && !Files.exists(current.resolve("settings.gradle"))) {
            current = current.getParent();
        }
        if (current == null) {
            throw new IOException("could not locate repository root from "
                    + Path.of("").toAbsolutePath());
        }
        return current;
    }

    private record McpHttpSession(String sessionId, String protocolVersion) {
    }
}
